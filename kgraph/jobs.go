package kgraph

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/oarkflow/cqlite/extract"
)

// Source lists and reads documents to import.
type Source interface {
	List(ctx context.Context) ([]string, error)
	Read(ctx context.Context, name string) ([]byte, error)
}

// Dir imports the files below a directory; links are not followed.
type Dir string

func (d Dir) List(ctx context.Context) ([]string, error) {
	var out []string
	err := filepath.WalkDir(string(d), func(path string, e fs.DirEntry, err error) error {
		if err == nil && e.Type().IsRegular() {
			rel, rerr := filepath.Rel(string(d), path)
			out, err = append(out, filepath.ToSlash(rel)), rerr
		}
		return errors.Join(err, ctx.Err())
	})
	return out, err
}

func (d Dir) Read(_ context.Context, name string) ([]byte, error) {
	root, err := os.OpenRoot(string(d))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.Size() > 64<<20 {
		return nil, errors.Join(err, extract.ErrTooLarge)
	}
	b := make([]byte, info.Size())
	_, err = f.Read(b)
	return b, err
}

// Job is one import and its progress.
type Job struct {
	cancel context.CancelFunc
	done   chan struct{}

	mu     sync.Mutex
	status Status
}

// Status is a job's progress.
type Status struct {
	State                      string // running, done, cancelled, failed
	Total, Imported, Unchanged int
	Failed                     map[string]string // name -> why
}

// Status returns a copy of the progress.
func (j *Job) Status() Status {
	j.mu.Lock()
	defer j.mu.Unlock()
	s := j.status
	s.Failed = map[string]string{}
	for k, v := range j.status.Failed {
		s.Failed[k] = v
	}
	return s
}

// Cancel stops the job after the document in hand.
func (j *Job) Cancel() { j.cancel() }

// Wait blocks until the job ends and returns its status.
func (j *Job) Wait() Status {
	<-j.done
	return j.Status()
}

// Import extracts and ingests every document of a source in the background. A
// document that fails is reported and the rest go on. To retry, run it again
// with the names that failed: unchanged documents are skipped.
func (g *Graph) Import(ctx context.Context, src Source, only ...string) *Job {
	ctx, cancel := context.WithCancel(ctx)
	j := &Job{cancel: cancel, done: make(chan struct{}), status: Status{State: "running", Failed: map[string]string{}}}
	set := func(fn func(*Status)) {
		j.mu.Lock()
		defer j.mu.Unlock()
		fn(&j.status)
	}
	go func() {
		defer close(j.done)
		defer cancel()
		names, err := src.List(ctx)
		if err != nil {
			set(func(s *Status) { s.State, s.Failed["source"] = "failed", err.Error() })
			return
		}
		if len(only) > 0 {
			names = slices.DeleteFunc(names, func(n string) bool { return !slices.Contains(only, n) })
		}
		set(func(s *Status) { s.Total = len(names) })
		for _, name := range names {
			if ctx.Err() != nil {
				set(func(s *Status) { s.State = "cancelled" })
				return
			}
			added := false
			data, err := src.Read(ctx, name)
			var text string
			if err == nil {
				text, err = extract.Text(name, data, extract.Limits{})
			}
			if err == nil {
				added, err = g.Ingest(ctx, name, text)
			}
			set(func(s *Status) {
				switch {
				case err != nil:
					s.Failed[name] = err.Error()
				case added:
					s.Imported++
				default:
					s.Unchanged++
				}
			})
		}
		set(func(s *Status) { s.State = "done" })
	}()
	return j
}
