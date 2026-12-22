package replica

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

// Writer is anything a Router can run SQL against: *cqlite.DB satisfies it
// directly for a member in this process; a thin client over a network
// protocol (see server/binaryproto) can satisfy it for a remote one.
type Writer interface {
	Query(ctx context.Context, sql string, args ...any) (*cqlite.Rows, error)
	Exec(ctx context.Context, sql string, args ...any) (cqlite.Result, error)
}

// Policy selects among the replicas a Router considers fresh enough.
type Policy int

const (
	RoundRobin Policy = iota
	LeastLag
	Nearest
)

// Topology gives the one-way latency between regions, for the Nearest
// policy. It deliberately has the same shape as region.Topology (see
// region.Matrix), so a single latency table can drive both a Router and a
// region.Group in the same process; Router does not import package region
// itself, since the two concepts are otherwise unrelated.
type Topology struct {
	OneWay func(a, b string) time.Duration
}

// Matrix builds a symmetric Topology from pairs of regions.
func Matrix(oneWay map[[2]string]time.Duration) Topology {
	return Topology{OneWay: func(a, b string) time.Duration {
		if a == b {
			return 0
		}
		if d, ok := oneWay[[2]string{a, b}]; ok {
			return d
		}
		return oneWay[[2]string{b, a}]
	}}
}

// RouterConfig configures a Router.
type RouterConfig struct {
	// Set reports the primary and lets Router ask every member its status.
	Set *Set
	// Members maps every ID in Set's Config.Members to something this
	// process can run SQL against directly: *cqlite.DB for a member whose
	// data lives in this process, or a thin client for a remote one.
	Members map[string]Writer

	// MaxLag bounds how many log entries behind the primary a replica may
	// be before Router stops routing reads to it (0: no bound).
	MaxLag int64
	// Policy picks among the replicas within MaxLag. Default RoundRobin.
	Policy Policy
	// Region is this Router's own region, and Regions maps member ID to
	// region; both are required for Policy Nearest.
	Region   string
	Regions  map[string]string
	Topology Topology

	// RefreshInterval is how often Router re-polls every member's status
	// in the background. Default 200ms.
	RefreshInterval time.Duration
	Logf            func(format string, args ...any)
}

// Router splits reads across replicas within MaxLag and sends writes to
// the primary, refreshing its view of lag and reachability in the
// background so Query and Exec never block on an extra round trip.
type Router struct {
	cfg  RouterConfig
	logf func(string, ...any)
	rr   atomic.Uint64

	mu      sync.RWMutex
	primary string
	status  map[string]StatusResponse // last successful MemberStatus per ID

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewRouter builds a Router. Call Start to begin the background refresh,
// or Refresh to poll once synchronously (useful in tests).
func NewRouter(cfg RouterConfig) (*Router, error) {
	if cfg.Set == nil {
		return nil, errors.New("replica: RouterConfig.Set is required")
	}
	if len(cfg.Members) == 0 {
		return nil, errors.New("replica: RouterConfig.Members is empty")
	}
	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = 200 * time.Millisecond
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	return &Router{cfg: cfg, logf: cfg.Logf, status: make(map[string]StatusResponse), stopCh: make(chan struct{})}, nil
}

// Start begins refreshing in the background.
func (r *Router) Start() {
	r.Refresh(context.Background())
	r.wg.Add(1)
	go r.run()
}

// Close stops the background refresh.
func (r *Router) Close() {
	close(r.stopCh)
	r.wg.Wait()
}

func (r *Router) run() {
	defer r.wg.Done()
	t := time.NewTicker(r.cfg.RefreshInterval)
	defer t.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(context.Background(), r.cfg.RefreshInterval*4)
			r.Refresh(ctx)
			cancel()
		}
	}
}

// Refresh polls every member's status once, synchronously. Start calls it
// on every tick; call it directly in a test instead of waiting on a timer.
func (r *Router) Refresh(ctx context.Context) {
	primary := r.cfg.Set.Primary()
	status := make(map[string]StatusResponse, len(r.cfg.Members))
	for id := range r.cfg.Members {
		st, err := r.cfg.Set.MemberStatus(ctx, id)
		if err != nil {
			r.logf("replica: router: %s unreachable: %v", id, err)
			continue
		}
		status[id] = st
		if st.Role == "primary" {
			primary = id
		}
	}
	r.mu.Lock()
	r.primary, r.status = primary, status
	r.mu.Unlock()
}

// candidates returns replica IDs within MaxLag of the primary, excluding
// the primary itself and any member Router couldn't reach on the last
// Refresh.
func (r *Router) candidates() (primary string, ids []string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	primary = r.primary
	primaryCursor := r.status[primary].Cursor
	for id, st := range r.status {
		if id == primary || st.Role == "primary" {
			continue
		}
		if r.cfg.MaxLag > 0 && primaryCursor-st.Cursor > r.cfg.MaxLag {
			continue
		}
		ids = append(ids, id)
	}
	return primary, ids
}

func (r *Router) lag(id string) int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.status[r.primary].Cursor - r.status[id].Cursor
}

func (r *Router) rtt(id string) time.Duration {
	if r.cfg.Topology.OneWay == nil {
		return 0
	}
	return r.cfg.Topology.OneWay(r.cfg.Region, r.cfg.Regions[id])
}

// pick chooses a replica ID by Policy, or "" if none qualifies (the
// caller falls back to the primary).
func (r *Router) pick() string {
	primary, ids := r.candidates()
	_ = primary
	if len(ids) == 0 {
		return ""
	}
	sort.Strings(ids) // deterministic starting order before a policy-specific sort
	switch r.cfg.Policy {
	case LeastLag:
		sort.SliceStable(ids, func(i, j int) bool { return r.lag(ids[i]) < r.lag(ids[j]) })
		return ids[0]
	case Nearest:
		sort.SliceStable(ids, func(i, j int) bool { return r.rtt(ids[i]) < r.rtt(ids[j]) })
		return ids[0]
	default: // RoundRobin
		i := r.rr.Add(1) - 1
		return ids[i%uint64(len(ids))]
	}
}

func (r *Router) primaryWriter() (Writer, error) {
	r.mu.RLock()
	primary := r.primary
	r.mu.RUnlock()
	if primary == "" {
		primary = r.cfg.Set.Primary()
	}
	w, ok := r.cfg.Members[primary]
	if !ok {
		return nil, fmt.Errorf("replica: router has no member registered for primary %q", primary)
	}
	return w, nil
}

// Exec always runs on the primary.
func (r *Router) Exec(ctx context.Context, sql string, args ...any) (cqlite.Result, error) {
	w, err := r.primaryWriter()
	if err != nil {
		return cqlite.Result{}, err
	}
	return w.Exec(ctx, sql, args...)
}

// Query runs on a replica chosen by Policy among those within MaxLag,
// falling back to the primary when none qualifies.
func (r *Router) Query(ctx context.Context, sql string, args ...any) (*cqlite.Rows, error) {
	if id := r.pick(); id != "" {
		if w, ok := r.cfg.Members[id]; ok {
			return w.Query(ctx, sql, args...)
		}
	}
	w, err := r.primaryWriter()
	if err != nil {
		return nil, err
	}
	return w.Query(ctx, sql, args...)
}
