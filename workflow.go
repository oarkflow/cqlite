package cqlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Durable workflows.
//
// A workflow is an ordered list of steps with retries, timeouts and
// compensation. Its progress (current step, accumulated state, attempts) is
// stored after every step, so a crashed process resumes it from the step that
// was in flight; steps therefore run at-least-once and should be idempotent
// (use WorkflowContext.IdempotencyKey for external calls). When a step
// exhausts its retries, the completed steps are compensated in reverse order.

const workflowsDDL = `CREATE TABLE IF NOT EXISTS _cq_workflows (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, input TEXT, state TEXT, next_step INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, error TEXT, created INTEGER, updated INTEGER, run_after INTEGER NOT NULL DEFAULT 0)`

// Workflow statuses.
const (
	WorkflowRunning     = "running"
	WorkflowCompleted   = "completed"
	WorkflowCompensated = "compensated" // a step failed and earlier steps were undone
	WorkflowFailed      = "failed"      // a step failed and compensation also failed
)

// WorkflowContext is what a step sees.
type WorkflowContext struct {
	ID    int64
	Name  string
	Input map[string]any
	// State is shared by the steps; it is saved after each successful step.
	State   map[string]any
	DB      *DB
	Attempt int
}

// IdempotencyKey identifies one step of one workflow instance, stable across
// retries and restarts; pass it to external systems.
func (w *WorkflowContext) IdempotencyKey(step string) string {
	return fmt.Sprintf("wf-%d-%s", w.ID, step)
}

// WorkflowStep is one unit of a workflow.
type WorkflowStep struct {
	Name       string
	Run        func(context.Context, *WorkflowContext) error
	Compensate func(context.Context, *WorkflowContext) error
	Retries    int           // extra attempts after the first failure
	Backoff    time.Duration // base delay between attempts (default 50ms), doubled each time
	Timeout    time.Duration // per attempt; 0 = none
}

var (
	workflowMu  sync.Mutex
	workflowReg = map[*DB]map[string][]WorkflowStep{}
)

// RegisterWorkflow defines a workflow. Definitions are code, so register them
// in every process that calls RunWorkflows.
func (d *DB) RegisterWorkflow(name string, steps ...WorkflowStep) {
	workflowMu.Lock()
	defer workflowMu.Unlock()
	if workflowReg[d] == nil {
		workflowReg[d] = map[string][]WorkflowStep{}
	}
	workflowReg[d][name] = steps
}

func (d *DB) workflowSteps(name string) ([]WorkflowStep, bool) {
	workflowMu.Lock()
	defer workflowMu.Unlock()
	s, ok := workflowReg[d][name]
	return s, ok
}

// StartWorkflow queues a new instance and returns its id.
func (d *DB) StartWorkflow(ctx context.Context, name string, input any) (int64, error) {
	if _, ok := d.workflowSteps(name); !ok {
		return 0, fmt.Errorf("unknown workflow %q", name)
	}
	if err := d.ensureSys(ctx, "workflows", workflowsDDL); err != nil {
		return 0, err
	}
	in, err := jsonText(input)
	if err != nil {
		return 0, err
	}
	now := nowMicros()
	res, err := d.Exec(ctx, `INSERT INTO _cq_workflows(name, input, state, status, created, updated) VALUES (?, ?, '{}', 'running', ?, ?)`, name, in, now, now)
	return res.LastInsertID, err
}

// WorkflowInfo is the observable state of an instance.
type WorkflowInfo struct {
	ID       int64
	Name     string
	Status   string
	NextStep int
	State    map[string]any
	Error    string
}

// WorkflowStatus reads an instance.
func (d *DB) WorkflowStatus(ctx context.Context, id int64) (WorkflowInfo, error) {
	if err := d.ensureSys(ctx, "workflows", workflowsDDL); err != nil {
		return WorkflowInfo{}, err
	}
	rows, err := d.queryMaps(ctx, `SELECT id, name, status, next_step, state, error FROM _cq_workflows WHERE id = ?`, id)
	if err != nil {
		return WorkflowInfo{}, err
	}
	if len(rows) == 0 {
		return WorkflowInfo{}, fmt.Errorf("no workflow %d", id)
	}
	r := rows[0]
	info := WorkflowInfo{ID: id, Name: fmt.Sprint(r["name"]), Status: fmt.Sprint(r["status"]), NextStep: int(toInt64(r["next_step"])), State: decodeJSONMap(r["state"])}
	if r["error"] != nil {
		info.Error = fmt.Sprint(r["error"])
	}
	return info, nil
}

// RunWorkflows advances queued and interrupted instances until ctx is
// cancelled. Run it in every process that should execute workflows.
func (d *DB) RunWorkflows(ctx context.Context, poll time.Duration) error {
	if poll <= 0 {
		poll = 20 * time.Millisecond
	}
	if err := d.ensureSys(ctx, "workflows", workflowsDDL); err != nil {
		return err
	}
	for {
		n, err := d.stepWorkflows(ctx)
		if err != nil && ctx.Err() == nil {
			return err
		}
		if n == 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(poll):
			}
		} else if ctx.Err() != nil {
			return nil
		}
	}
}

// stepWorkflows advances every runnable instance by one step.
func (d *DB) stepWorkflows(ctx context.Context) (int, error) {
	rows, err := d.queryMaps(ctx, `SELECT id FROM _cq_workflows WHERE status = 'running' AND run_after <= ? ORDER BY id`, nowMicros())
	if err != nil {
		return 0, err
	}
	for _, r := range rows {
		if err := d.advanceWorkflow(ctx, toInt64(r["id"])); err != nil {
			return 0, err
		}
	}
	return len(rows), nil
}

func (d *DB) advanceWorkflow(ctx context.Context, id int64) error {
	rows, err := d.queryMaps(ctx, `SELECT name, input, state, next_step, attempts FROM _cq_workflows WHERE id = ?`, id)
	if err != nil || len(rows) == 0 {
		return err
	}
	r := rows[0]
	name := fmt.Sprint(r["name"])
	steps, ok := d.workflowSteps(name)
	if !ok {
		return nil // defined in another process
	}
	wc := &WorkflowContext{ID: id, Name: name, Input: decodeJSONMap(r["input"]), State: decodeJSONMap(r["state"]), DB: d, Attempt: int(toInt64(r["attempts"])) + 1}
	if wc.State == nil {
		wc.State = map[string]any{}
	}
	idx := int(toInt64(r["next_step"]))
	if idx >= len(steps) {
		return d.finishWorkflow(ctx, id, WorkflowCompleted, "", wc.State)
	}
	step := steps[idx]
	runCtx := ctx
	cancel := func() {}
	if step.Timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, step.Timeout)
	}
	err = safeRun(func() error { return step.Run(runCtx, wc) })
	cancel()
	if ctx.Err() != nil {
		return nil // interrupted: the step runs again on restart
	}
	if err == nil {
		st, _ := jsonText(wc.State)
		_, err := d.Exec(ctx, `UPDATE _cq_workflows SET next_step = ?, state = ?, attempts = 0, updated = ?, error = NULL WHERE id = ?`, idx+1, st, nowMicros(), id)
		return err
	}
	if wc.Attempt <= step.Retries {
		backoff := step.Backoff
		if backoff <= 0 {
			backoff = 50 * time.Millisecond
		}
		_, err2 := d.Exec(ctx, `UPDATE _cq_workflows SET attempts = ?, error = ?, run_after = ?, updated = ? WHERE id = ?`,
			wc.Attempt, err.Error(), nowMicros()+(backoff<<min(wc.Attempt-1, 16)).Microseconds(), nowMicros(), id)
		return err2
	}
	// Out of retries: undo the completed steps, newest first.
	status, msg := WorkflowCompensated, fmt.Sprintf("step %q failed: %v", step.Name, err)
	for i := idx - 1; i >= 0; i-- {
		if comp := steps[i].Compensate; comp != nil {
			if cerr := safeRun(func() error { return comp(ctx, wc) }); cerr != nil {
				status = WorkflowFailed
				msg += fmt.Sprintf("; compensating %q failed: %v", steps[i].Name, cerr)
				break
			}
		}
	}
	return d.finishWorkflow(ctx, id, status, msg, wc.State)
}

func (d *DB) finishWorkflow(ctx context.Context, id int64, status, msg string, state map[string]any) error {
	st, _ := jsonText(state)
	_, err := d.Exec(ctx, `UPDATE _cq_workflows SET status = ?, error = ?, state = ?, updated = ? WHERE id = ?`, status, nullIfEmpty(msg), st, nowMicros(), id)
	return err
}

func safeRun(fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return fn()
}

// StartWorkflowOnEvent starts the named workflow for every event of topic
// (as consumer group "wf:<workflow>"), passing the event payload as input.
// It blocks until ctx is cancelled.
func (d *DB) StartWorkflowOnEvent(ctx context.Context, topic, workflow string) error {
	return d.Consume(ctx, topic, "wf:"+workflow, ConsumeOptions{}, func(ctx context.Context, m Message) error {
		var in any
		if err := json.Unmarshal(m.Payload, &in); err != nil {
			return err
		}
		_, err := d.StartWorkflow(ctx, workflow, in)
		return err
	})
}

var errWorkflowNone = errors.New("no such workflow")
