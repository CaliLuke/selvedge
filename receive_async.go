package selvedge

import "github.com/CaliLuke/selvedge/backend"

// Pending counts delivered, unconsumed signals at the current command position.
// It reads indexed delivery positions and is safe in Await predicates. It must
// run serially on the workflow coroutine; off-coroutine use is not detected.
func Pending(ctx *WorkflowContext, channel string) int {
	if channel == "" || len(channel) > 255 {
		ctx.execCtx.Fail(ErrInvalidSignalChannel)
		return 0
	}
	return ctx.execCtx.PendingSignals(channel)
}

// ReceiveAsync records the next delivered signal, or records that none was
// available. It never yields, delivers new events, or observes cancellation.
func ReceiveAsync[T any](ctx *WorkflowContext, channel string) (value T, received bool, err error) {
	var zero T
	if err := ctx.execCtx.Check(); err != nil {
		return zero, false, err
	}
	if channel == "" || len(channel) > 255 {
		ctx.execCtx.Fail(ErrInvalidSignalChannel)
		return zero, false, ErrInvalidSignalChannel
	}
	cmd, err := ctx.execCtx.Issue("receive_async:"+channel, "")
	if err != nil {
		return zero, false, err
	}
	defer cmd.End()
	if cmd.Recorded != nil {
		return asyncSignalOutcome[T](ctx, cmd.Recorded)
	}
	obs := &backend.HistoryEvent{InstanceID: ctx.InstanceID(), Seq: cmd.Seq, ActivityID: cmd.Key, Command: "receive_async:" + channel, EventType: backend.HistorySignalNone, DataType: "json"}
	c := &backend.ObservationCommit{Seq: cmd.Seq, Record: obs}
	id, err := ctx.execCtx.NextDeliveredSignal(channel)
	if err != nil {
		return zero, false, err
	}
	if id != 0 {
		obs.EventType = backend.HistorySignalReceived
		c.Consume = &backend.SignalConsume{ID: id, Channel: channel, RequireDeliveredBefore: cmd.Seq}
	}
	row, err := commitObservation(ctx, c)
	if err != nil {
		return zero, false, err
	}
	return asyncSignalOutcome[T](ctx, row)
}
func asyncSignalOutcome[T any](ctx *WorkflowContext, row *backend.HistoryEvent) (value T, received bool, err error) {
	var zero T
	if row.EventType == backend.HistorySignalNone {
		return zero, false, nil
	}
	v, err := signalOutcome[T](ctx, row)
	return v, err == nil, err
}
