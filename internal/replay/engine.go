package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/CaliLuke/selvedge/backend"
	"github.com/CaliLuke/selvedge/hooks"
)

// ErrDeterminismViolation indicates a changed command at a recorded key.
var ErrDeterminismViolation = errors.New("determinism violation during replay")

// ErrorCodec encodes workflow failures without depending on public error types.
type ErrorCodec interface{ Encode(error) []byte }

// Engine handles workflow execution with deterministic replay.
type Engine struct {
	storage  backend.Store
	hooks    hooks.WorkflowHooks
	workerID string
	codec    ErrorCodec
	lease    LeaseConfig
	clock    func() Clock
}

// NewEngine creates a new replay engine.
func NewEngine(s backend.Store, h hooks.WorkflowHooks, workerID string, codec ErrorCodec) *Engine {
	return &Engine{
		storage:  s,
		hooks:    h,
		workerID: workerID,
		codec:    codec,
		lease:    DefaultLeaseConfig(),
	}
}

// WorkflowRunner is a function that executes the workflow logic.
// It receives the context and returns the result or an error.
type WorkflowRunner func(ctx *ExecutionContext) (any, error)

// ExecutionContext provides context for workflow execution.
type ExecutionContext struct {
	ctx                         context.Context
	instanceID                  string
	engine                      *Engine
	fence                       backend.Fence
	execution                   *Execution
	coroutine                   *coroutine
	running, closing, inCommand atomic.Bool
	inPredicate                 atomic.Bool
	inQueryHandler              atomic.Bool
	queryMode                   bool
	queries                     map[string]func() (any, error)

	mu                       sync.Mutex
	stream                   *historyStream
	readErr                  error
	seq                      int64
	replaying                bool
	fatal                    error
	overlay                  *backend.DeliveryBatch
	cacheHits, newActivities int
}

// NewExecutionContext creates standalone execution tracking without storage.
func NewExecutionContext(ctx context.Context, instanceID string) *ExecutionContext {
	return &ExecutionContext{ctx: ctx, instanceID: instanceID}
}

// Command identifies one position in the workflow's command history.
type Command struct {
	Seq       int64
	Key       string
	Recorded  *backend.HistoryEvent
	name      string
	execution *ExecutionContext
}

// End releases the command scope after all hooks, user code, and writes.
func (c *Command) End() { c.execution.inCommand.Store(false) }

// Issue validates issue order and identity before hooks, user code, or writes.
func (ec *ExecutionContext) Issue(cmd, explicitKey string) (*Command, error) {
	if ec.closing.Load() {
		return nil, errExecutionClosed
	}
	if ec.inQueryHandler.Load() {
		ec.Fail(ErrQueryCommand)
		return nil, ErrQueryCommand
	}
	if !ec.running.Load() || !ec.inCommand.CompareAndSwap(false, true) {
		err := &NondeterminismError{Seq: ec.Position() + 1, Key: explicitKey, Issued: cmd, Reason: "command issued off the workflow coroutine"}
		ec.Fail(err)
		return nil, err
	}
	issued := false
	defer func() {
		if !issued {
			ec.inCommand.Store(false)
		}
	}()
	if err := ec.Check(); err != nil {
		return nil, err
	}
	command, err := ec.issue(cmd, explicitKey)
	if err != nil {
		return nil, err
	}
	if ec.queryMode && command.Recorded == nil {
		ec.mu.Lock()
		ec.seq--
		ec.mu.Unlock()
		return nil, ec.stopQuery()
	}
	issued = true
	return command, nil
}

// Only the issuing coroutine advances the stream. Never hold ec.mu over I/O.
func (ec *ExecutionContext) issue(cmd, explicit string) (*Command, error) {
	ec.mu.Lock()
	if ec.fatal != nil {
		err := ec.fatal
		ec.mu.Unlock()
		return nil, err
	}
	ec.seq++
	seq := ec.seq
	ec.replaying = false
	ec.mu.Unlock()
	key := explicit
	if key == "" {
		key = fmt.Sprintf("#%d", seq)
	}
	c := &Command{Seq: seq, Key: key, name: cmd, execution: ec}
	if ec.stream == nil {
		return c, nil
	}
	h, err := ec.stream.peek(ec.ctx)
	if err != nil {
		return nil, ec.failRead(err)
	}
	if h == nil || h.Seq != seq || h.Command != cmd || h.ActivityID != key {
		if err := ec.validateMissing(c, h, explicit != ""); err != nil {
			ec.Fail(err)
			return nil, err
		}
		return c, nil
	}
	c.Recorded, err = ec.stream.take(ec.ctx)
	if err != nil {
		return nil, ec.failRead(err)
	}
	ec.mu.Lock()
	ec.replaying = h.HasData || h.EventType == backend.HistorySignalNone
	if ec.replaying {
		ec.cacheHits++
	}
	ec.mu.Unlock()
	return c, nil
}

// Matching rows already have unique keys. At a gap or mismatch, consult
// the durable unique index. Live explicit keys can also collide with a
// reservation made earlier in this attempt. Generated keys are positional.
func (ec *ExecutionContext) validateMissing(c *Command, h *backend.HistoryEntry, explicit bool) error {
	if h == nil && !explicit {
		return nil
	}
	s := ec.stream.s
	point := s.point()
	if explicit && !ec.queryMode {
		point.Revision = backend.CurrentRevision
	}
	other, err := s.reader.ReplayKey(ec.ctx, point, c.Key)
	if err != nil {
		return ec.failRead(err)
	}
	if other != nil && other.Seq > 0 && other.Seq < c.Seq {
		return backend.ErrHistoryKeyConflict
	}
	if h != nil && h.Seq == c.Seq {
		return &NondeterminismError{Seq: c.Seq, Key: c.Key, Recorded: h.Command, Issued: c.name, Reason: "command or key changed at recorded position"}
	}
	if other != nil && other.Seq > 0 {
		return &NondeterminismError{Seq: c.Seq, Key: c.Key, Recorded: other.Command, Issued: c.name, Reason: "key moved from recorded position"}
	}
	return nil
}

// Position is the most recently issued command position.
func (ec *ExecutionContext) Position() int64 { ec.mu.Lock(); defer ec.mu.Unlock(); return ec.seq }

// Replaying reports whether the current command has a recorded observation.
func (ec *ExecutionContext) Replaying() bool { ec.mu.Lock(); defer ec.mu.Unlock(); return ec.replaying }

func (ec *ExecutionContext) checkLeftover() error {
	if err := ec.Fatal(); err != nil || ec.stream == nil {
		return err
	}
	row, err := ec.stream.peek(ec.ctx)
	if err != nil {
		return ec.failRead(err)
	}
	if row != nil {
		return &NondeterminismError{Seq: row.Seq, Key: row.ActivityID, Recorded: row.Command, Reason: "execution stopped before recorded command"}
	}
	return ec.Fatal()
}

// ReserveActivity atomically reserves the command and durable activity input.
func (c *Command) ReserveActivity(ctx context.Context, task *backend.ActivityTask) error {
	ec := c.execution
	if err := ec.Check(); err != nil {
		return err
	}
	_, err := ec.Storage().ReserveActivity(ctx, ec.Fence(), c.Seq, c.Key, c.name, task)
	if err != nil {
		ec.Fail(err)
	}
	return err
}

// Enter guards a command-free observation without consuming a position.
func (ec *ExecutionContext) Enter() (func(), error) {
	if err := ec.Check(); err != nil {
		return nil, err
	}
	if !ec.running.Load() || !ec.inCommand.CompareAndSwap(false, true) {
		err := &NondeterminismError{Seq: ec.Position(), Reason: "command issued off the workflow coroutine"}
		ec.Fail(err)
		return nil, err
	}
	return func() { ec.inCommand.Store(false) }, nil
}

// CheckLease checks the attempt's parent lease without treating workflow failures as claim loss.
func (ec *ExecutionContext) CheckLease() error {
	if ec.execution != nil {
		if err := ec.execution.Check(); err != nil {
			return err
		}
	}
	if ec.ctx.Err() != nil {
		return ErrLeaseLost
	}
	return nil
}

// Context returns the underlying context.Context.
func (ec *ExecutionContext) Context() context.Context {
	return ec.ctx
}

// InstanceID returns the workflow instance ID.
func (ec *ExecutionContext) InstanceID() string {
	return ec.instanceID
}

// A storage failure is sticky even when user code ignores a diagnostic
// read error. It is never evidence of a changed workflow.
func (ec *ExecutionContext) failRead(err error) error {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	if ec.readErr == nil {
		ec.readErr = fmt.Errorf("failed to load history: %w", err)
	}
	if ec.fatal == nil {
		ec.fatal = ec.readErr
	}
	return ec.readErr
}

func (ec *ExecutionContext) readFailure() error {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	return ec.readErr
}

// Fail marks an execution as failed even if workflow code catches the error.
func (ec *ExecutionContext) Fail(err error) {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	if ec.fatal == nil && !ec.closing.Load() {
		ec.fatal = err
	}
}

// Fatal returns the first failure that must terminate this execution.
func (ec *ExecutionContext) Fatal() error {
	ec.mu.Lock()
	defer ec.mu.Unlock()
	return ec.fatal
}

// Storage returns the storage interface for advanced use cases.
func (ec *ExecutionContext) Storage() backend.Store {
	if ec.engine == nil {
		return nil
	}
	return ec.engine.storage
}

// Hooks returns the workflow hooks for observability.
func (ec *ExecutionContext) Hooks() hooks.WorkflowHooks {
	if ec.engine == nil {
		return nil
	}
	return ec.engine.hooks
}

// Run acquires a fresh execution token and replays one dispatch.
func (e *Engine) Run(ctx context.Context, instanceID string, runner WorkflowRunner) error {
	clk := Clock(monotonicClock{})
	if e.clock != nil {
		clk = e.clock()
	}
	t0 := clk.Now()
	f, ok, err := e.storage.AcquireLease(ctx, instanceID, e.workerID+"/"+uuid.NewString(), e.lease.TTL)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	x := &Execution{fence: f, clk: clk, grantedAt: t0, ttl: e.lease.TTL, margin: e.lease.Margin}
	ctx = backend.ContextWithFence(ctx, f)
	ctx = backend.ContextWithCommitCheck(ctx, x.Check)
	ctx = backend.ContextWithFenceRejection(ctx, x.reject)
	renewCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go x.keepAlive(renewCtx, e.storage, e.lease.RenewInterval, done)
	err = x.Check()
	if err == nil {
		err = e.executeWorkflow(ctx, instanceID, runner, f, x)
	}
	cancel()
	<-done
	if ctx.Err() != nil {
		err = errors.Join(err, ErrLeaseLost)
	}
	if !x.closed && !errors.Is(err, backend.ErrFenced) {
		releaseCtx, cancelRelease := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		releaseErr := e.storage.ReleaseLease(releaseCtx, f, err != nil)
		cancelRelease()
		if releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
	}
	return err
}

// executeWorkflow executes or replays a workflow.
func (e *Engine) executeWorkflow(ctx context.Context, instanceID string, runner WorkflowRunner, f backend.Fence, x *Execution) error {
	snapshot, err := OpenSnapshot(ctx, e.storage, instanceID)
	if err != nil {
		return fmt.Errorf("failed to load workflow metadata: %w", err)
	}
	if snapshot == nil {
		return backend.ErrInstanceNotFound
	}
	instance := snapshot.Instance
	execCtx := NewExecutionContext(ctx, instanceID)
	execCtx.engine, execCtx.fence, execCtx.execution = e, f, x
	execCtx.stream = snapshot.stream(backend.Commands)
	historyCount := int(snapshot.Commands)
	isReplaying := historyCount > 0

	startTime := time.Now()
	workflowStartTime := instance.StartedAt
	if workflowStartTime.IsZero() {
		workflowStartTime = startTime
	}

	// Call OnReplayStart hook if replaying
	if isReplaying {
		e.hooks.OnReplayStart(ctx, hooks.ReplayStartInfo{
			InstanceID:     instanceID,
			WorkflowName:   instance.WorkflowName,
			HistoryEvents:  historyCount,
			ResumeActivity: "", // Not tracked in current implementation
		})
	}

	// Call the workflow start hook
	e.hooks.OnWorkflowStart(ctx, hooks.WorkflowStartInfo{
		InstanceID:   instanceID,
		WorkflowName: instance.WorkflowName,
		StartTime:    workflowStartTime,
	})

	// Run user code on its coroutine and reclaim it before any lease release.
	co := startCoroutine(execCtx, runner)
	outcome := <-co.outcomes
	if outcome.wait != nil {
		if observe, ok := ctx.Value(testYieldObserverKey{}).(func(Wait)); ok {
			observe(*outcome.wait)
		}
		co.closeBlocked(execCtx)
		outcome.err = co.closeErr
	} else {
		<-co.exited
	}
	// A failed batch read is a storage failure. Release the lease for retry
	// even if the workflow caught the error.
	result, err := outcome.result, outcome.err
	if fatal := execCtx.checkLeftover(); fatal != nil {
		err = fatal
	}
	if readErr := execCtx.readFailure(); readErr != nil {
		return readErr
	}

	duration := time.Since(startTime)
	if checkErr := x.Check(); checkErr != nil {
		err = checkErr
	}
	if errors.Is(err, backend.ErrFenced) || errors.Is(err, ErrLeaseLost) || ctx.Err() != nil {
		return errors.Join(err, ctx.Err())
	}

	if outcome.wait != nil && err == nil {
		return nil
	}
	var resultData []byte
	if err == nil {
		resultData, err = json.Marshal(result)
		if err != nil {
			err = fmt.Errorf("failed to serialize result: %w", err)
		}
	}
	status := backend.StatusCompleted
	var closeEvent *backend.HistoryEvent
	var cancelledInstance *backend.WorkflowInstance
	if err != nil {
		status = backend.StatusFailed
		if errors.Is(err, context.Canceled) {
			requested, readErr := e.storage.IsCancelRequested(ctx, instanceID)
			if readErr != nil {
				return errors.Join(err, readErr)
			}
			if requested {
				status = backend.StatusCancelled
				cancelledInstance, readErr = e.storage.GetInstance(ctx, instanceID)
				if readErr != nil {
					return errors.Join(err, readErr)
				}
				if cancelledInstance == nil {
					return errors.Join(err, backend.ErrInstanceNotFound)
				}
			}
		}
		eventType := backend.HistoryWorkflowFailed
		if status == backend.StatusCancelled {
			eventType = backend.HistoryWorkflowCancelled
		}
		closeEvent = &backend.HistoryEvent{InstanceID: instanceID, EventType: eventType, ActivityID: "$workflow_failed", Command: "close", EventData: e.codec.Encode(err), DataType: "json"}
	}
	if closeErr := e.storage.CloseInstance(ctx, f, status, resultData, closeEvent); closeErr != nil {
		return errors.Join(err, closeErr)
	}
	x.closed = true
	if status == backend.StatusCancelled {
		e.hooks.OnWorkflowCancelled(ctx, hooks.WorkflowCancelledInfo{InstanceID: instanceID, WorkflowName: cancelledInstance.WorkflowName, Reason: cancelledInstance.CancelReason, Duration: time.Since(cancelledInstance.StartedAt)})
		return err
	}
	if err != nil {
		e.hooks.OnWorkflowFailed(ctx, hooks.WorkflowFailedInfo{InstanceID: instanceID, WorkflowName: instance.WorkflowName, Error: err, Duration: time.Since(workflowStartTime)})
		return err
	}

	// Call OnReplayComplete hook if we were replaying
	if isReplaying {
		e.hooks.OnReplayComplete(ctx, hooks.ReplayCompleteInfo{
			InstanceID:    instanceID,
			WorkflowName:  instance.WorkflowName,
			CacheHits:     execCtx.cacheHits,
			NewActivities: execCtx.newActivities,
			Duration:      duration,
		})
	}

	e.hooks.OnWorkflowComplete(ctx, hooks.WorkflowCompleteInfo{
		InstanceID:   instanceID,
		WorkflowName: instance.WorkflowName,
		OutputData:   result,
		Duration:     time.Since(workflowStartTime),
	})

	return nil
}

// Fence returns the token for this execution's guarded writes.
func (ec *ExecutionContext) Fence() *backend.Fence {
	if ec.queryMode {
		return nil
	}
	return &ec.fence
}
