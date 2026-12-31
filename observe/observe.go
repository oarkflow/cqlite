// Package observe gives HTTP services metrics in the Prometheus text format,
// per-client rate limiting, health endpoints and W3C trace context.
package observe

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// buckets are the latency histogram bounds, in seconds.
var buckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type histogram struct {
	counts []uint64
	sum    float64
	n      uint64
}

// Registry holds counters, gauges and histograms. Series are named as
// Prometheus writes them: name or name{label="value"}; use Series to build one.
type Registry struct {
	mu     sync.Mutex
	counts map[string]float64
	gauges map[string]func() float64
	hists  map[string]*histogram
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{counts: map[string]float64{}, gauges: map[string]func() float64{}, hists: map[string]*histogram{}}
}

var labelEscape = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// Series formats a metric name with label pairs.
func Series(name string, labels ...string) string {
	if len(labels) < 2 {
		return name
	}
	var b strings.Builder
	b.WriteString(name)
	sep := byte('{')
	for i := 0; i+1 < len(labels); i += 2 {
		b.WriteByte(sep)
		sep = ','
		fmt.Fprintf(&b, `%s="%s"`, labels[i], labelEscape.Replace(labels[i+1]))
	}
	b.WriteByte('}')
	return b.String()
}

// Add increases a counter.
func (r *Registry) Add(series string, v float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counts[series] += v
}

// Gauge registers a value read when metrics are collected.
func (r *Registry) Gauge(series string, read func() float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[series] = read
}

// Observe records a duration in a histogram.
func (r *Registry) Observe(series string, d time.Duration) {
	s := d.Seconds()
	r.mu.Lock()
	defer r.mu.Unlock()
	h := r.hists[series]
	if h == nil {
		h = &histogram{counts: make([]uint64, len(buckets))}
		r.hists[series] = h
	}
	h.sum += s
	h.n++
	for i, le := range buckets {
		if s <= le {
			h.counts[i]++
		}
	}
}

// withLabel adds a label to a series name, after suffixing the metric name.
func withLabel(series, suffix, label string) string {
	name, labels, _ := strings.Cut(series, "{")
	labels = strings.TrimSuffix(labels, "}")
	if label != "" {
		if labels != "" {
			labels += ","
		}
		labels += label
	}
	if labels == "" {
		return name + suffix
	}
	return name + suffix + "{" + labels + "}"
}

// Write emits every metric in the Prometheus text format.
func (r *Registry) Write(w io.Writer) error {
	var b strings.Builder
	r.mu.Lock()
	gauges := maps.Clone(r.gauges)
	for _, s := range slices.Sorted(maps.Keys(r.counts)) {
		fmt.Fprintf(&b, "%s %g\n", s, r.counts[s])
	}
	for _, s := range slices.Sorted(maps.Keys(r.hists)) {
		h := r.hists[s]
		for i, le := range buckets {
			fmt.Fprintf(&b, "%s %d\n", withLabel(s, "_bucket", `le="`+strconv.FormatFloat(le, 'g', -1, 64)+`"`), h.counts[i])
		}
		fmt.Fprintf(&b, "%s %d\n", withLabel(s, "_bucket", `le="+Inf"`), h.n)
		fmt.Fprintf(&b, "%s %g\n%s %d\n", withLabel(s, "_sum", ""), h.sum, withLabel(s, "_count", ""), h.n)
	}
	r.mu.Unlock()
	// Gauges are read unlocked: they may call back into the registry.
	for _, s := range slices.Sorted(maps.Keys(gauges)) {
		fmt.Fprintf(&b, "%s %g\n", s, gauges[s]())
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// Handler serves the metrics.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_ = r.Write(w)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (s *statusWriter) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Write(p []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	n, err := s.ResponseWriter.Write(p)
	s.bytes += int64(n)
	return n, err
}

// Unwrap lets http.ResponseController reach flushing and deadlines.
func (s *statusWriter) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// Request is what Middleware saw of one finished request.
type Request struct {
	*http.Request
	Status  int
	Bytes   int64
	Elapsed time.Duration
	Trace   Trace
}

// Middleware counts and times requests, keeps a trace context on each and
// reports every finished request to done, which may be nil.
func (r *Registry) Middleware(next http.Handler, done func(Request)) http.Handler {
	var inflight atomic.Int64
	r.Gauge("http_requests_in_flight", func() float64 { return float64(inflight.Load()) })
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		start := time.Now()
		inflight.Add(1)
		defer inflight.Add(-1)
		trace := Continue(req.Header.Get("traceparent"))
		w.Header().Set("traceparent", trace.String())
		req = req.WithContext(context.WithValue(req.Context(), traceKey{}, trace))
		sw := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(sw, req)
		if sw.status == 0 {
			sw.status = http.StatusOK
		}
		elapsed := time.Since(start)
		// Methods are free text from the client; keep the label set small.
		method := req.Method
		switch method {
		case "GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS", "PATCH":
		default:
			method = "OTHER"
		}
		r.Add(Series("http_requests_total", "method", method, "code", strconv.Itoa(sw.status)), 1)
		r.Observe(Series("http_request_duration_seconds", "method", method), elapsed)
		if done != nil {
			done(Request{Request: req, Status: sw.status, Bytes: sw.bytes, Elapsed: elapsed, Trace: trace})
		}
	})
}

// ---- tracing ----

// Trace is a W3C trace context: the trace a request belongs to and this hop's
// span.
type Trace struct {
	TraceID, SpanID, ParentID string
}

type traceKey struct{}

// TraceFrom returns the trace of a request that passed Middleware.
func TraceFrom(ctx context.Context) (Trace, bool) {
	t, ok := ctx.Value(traceKey{}).(Trace)
	return t, ok
}

// String is the traceparent header to send onwards.
func (t Trace) String() string { return "00-" + t.TraceID + "-" + t.SpanID + "-01" }

func randomHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func isHex(s string, n int) bool {
	return len(s) == n && strings.Trim(s, "0123456789abcdef") == "" && strings.Trim(s, "0") != ""
}

// Continue joins the trace of a traceparent header, or starts one.
func Continue(header string) Trace {
	t := Trace{SpanID: randomHex(8)}
	if p := strings.Split(header, "-"); len(p) == 4 && p[0] == "00" && isHex(p[1], 32) && isHex(p[2], 16) {
		t.TraceID, t.ParentID = p[1], p[2]
	} else {
		t.TraceID = randomHex(16)
	}
	return t
}

// ---- rate limiting ----

// Limiter is a token bucket per client.
type Limiter struct {
	rate, burst float64
	max         int

	mu      sync.Mutex
	clients map[string]*bucket
	now     func() time.Time
}

type bucket struct {
	tokens float64
	at     time.Time
}

// NewLimiter allows each client rate requests a second with bursts of burst,
// tracking at most maxClients at once (default 10000).
func NewLimiter(rate float64, burst, maxClients int) *Limiter {
	if burst < 1 {
		burst = 1
	}
	if maxClients <= 0 {
		maxClients = 10_000
	}
	return &Limiter{rate: rate, burst: float64(burst), max: maxClients, clients: map[string]*bucket{}, now: time.Now}
}

// Allow takes a token from a client's bucket, or says how long to wait.
func (l *Limiter) Allow(client string) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	b := l.clients[client]
	if b == nil {
		if len(l.clients) >= l.max {
			// Forget the clients whose buckets have refilled; if all are
			// active, any one of them.
			for k, v := range l.clients {
				if v.tokens+now.Sub(v.at).Seconds()*l.rate >= l.burst {
					delete(l.clients, k)
				}
			}
			for k := range l.clients {
				if len(l.clients) < l.max {
					break
				}
				delete(l.clients, k)
			}
		}
		b = &bucket{tokens: l.burst, at: now}
		l.clients[client] = b
	}
	b.tokens = min(l.burst, b.tokens+now.Sub(b.at).Seconds()*l.rate)
	b.at = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	return false, time.Duration((1 - b.tokens) / l.rate * float64(time.Second))
}

// ClientIP keys a request by its peer address. Behind a proxy, key on what the
// proxy vouches for instead; forwarding headers from clients are not trusted.
func ClientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// Middleware answers 429 when key's bucket is empty; key nil means ClientIP.
func (l *Limiter) Middleware(next http.Handler, key func(*http.Request) string) http.Handler {
	if key == nil {
		key = ClientIP
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ok, wait := l.Allow(key(r)); !ok {
			w.Header().Set("Retry-After", strconv.Itoa(int(wait/time.Second)+1))
			http.Error(w, "too many requests", http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ---- health ----

// Health reports readiness from named component checks.
type Health struct {
	mu     sync.Mutex
	checks map[string]func(context.Context) error
}

// Check registers a component.
func (h *Health) Check(name string, check func(context.Context) error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.checks == nil {
		h.checks = map[string]func(context.Context) error{}
	}
	h.checks[name] = check
}

// ServeHTTP runs the checks: 200 when all pass, else 503, with each result.
// A check's error text is not sent to the caller.
func (h *Health) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	h.mu.Lock()
	checks := maps.Clone(h.checks)
	h.mu.Unlock()
	status, components := http.StatusOK, map[string]string{}
	for name, check := range checks {
		components[name] = "ok"
		if err := check(ctx); err != nil {
			status, components[name] = http.StatusServiceUnavailable, "failing"
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"ready": status == http.StatusOK, "components": components})
}
