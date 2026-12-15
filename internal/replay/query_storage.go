package replay

import (
	"context"
	"slices"

	"github.com/CaliLuke/selvedge/backend"
)

// There is deliberately no embedded live Storage. Unlisted methods stop the replay.
// Implementing Storage explicitly makes newly added methods a compile-time error.
type queryStorage struct {
	snapshot  *Snapshot
	execution *ExecutionContext
}

var _ backend.Store = (*queryStorage)(nil)

func (s *queryStorage) stop() error { return s.execution.stopQuery() }
func (s *queryStorage) check(ctx context.Context, id string) error {
	if id != s.snapshot.Instance.InstanceID {
		return s.stop()
	}
	if err := ctx.Err(); err != nil {
		return s.execution.failRead(err)
	}
	return nil
}
func (s *queryStorage) GetInstance(ctx context.Context, id string) (*backend.WorkflowInstance, error) {
	if err := s.check(ctx, id); err != nil {
		return nil, err
	}
	inst := *s.snapshot.Instance
	inst.InputData = slices.Clone(inst.InputData)
	inst.OutputData = slices.Clone(inst.OutputData)
	if inst.LeaseExpiresMS != nil {
		expiry := *inst.LeaseExpiresMS
		inst.LeaseExpiresMS = &expiry
	}
	return &inst, nil
}
func (s *queryStorage) IsCancelRequested(ctx context.Context, id string) (bool, error) {
	if err := s.check(ctx, id); err != nil {
		return false, err
	}
	return s.snapshot.CancelRequested, nil
}
func (s *queryStorage) GetHistoryEvent(ctx context.Context, id, key string) (*backend.HistoryEvent, error) {
	if err := s.check(ctx, id); err != nil {
		return nil, err
	}
	h, err := s.snapshot.reader.ReplayKey(ctx, s.snapshot.point(), key)
	if err != nil {
		return nil, s.execution.failRead(err)
	}
	if h == nil || h.Seq == 0 {
		return nil, nil
	}
	row, err := s.snapshot.event(ctx, h)
	if err != nil {
		return nil, s.execution.failRead(err)
	}
	return row, nil
}
func (s *queryStorage) GetHistoryPaginated(ctx context.Context, id string, afterID int64, limit int) (page []*backend.HistoryEvent, moreAvailable bool, readErr error) {
	if err := s.check(ctx, id); err != nil {
		return nil, false, err
	}
	if limit <= 0 {
		limit = 1000
	}
	page, moreAvailable, readErr = s.snapshot.diagnostic(ctx, afterID, limit)
	if readErr != nil {
		return nil, false, s.execution.failRead(readErr)
	}
	return page, moreAvailable, nil
}
func (s *queryStorage) DeliveredSignals(ctx context.Context, id string) ([]backend.SignalPosition, error) {
	if err := s.check(ctx, id); err != nil {
		return nil, err
	}
	var positions []backend.SignalPosition
	err := s.snapshot.WalkSignals(ctx, func(p backend.SignalPosition) error { positions = append(positions, p); return nil })
	if err != nil {
		return nil, s.execution.failRead(err)
	}
	return positions, nil
}
func (s *queryStorage) ReserveHistory(ctx context.Context, _ *backend.Fence, id, key, command string, seq int64) (*backend.HistoryEvent, error) {
	row, err := s.GetHistoryEvent(ctx, id, key)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, s.stop()
	}
	if row.Command != command || row.Seq != seq {
		s.execution.Fail(backend.ErrHistoryKeyConflict)
		return nil, backend.ErrHistoryKeyConflict
	}
	return row, nil
}
func (s *queryStorage) ReserveTimer(ctx context.Context, f *backend.Fence, seq int64, timer *backend.TimerSubscription) (*backend.HistoryEvent, error) {
	return s.ReserveHistory(ctx, f, timer.InstanceID, timer.TimerID, "sleep", seq)
}
func (s *queryStorage) ReserveActivity(ctx context.Context, f *backend.Fence, seq int64, key, command string, task *backend.ActivityTask) (*backend.HistoryEvent, error) {
	return s.ReserveHistory(ctx, f, task.InstanceID, key, command, seq)
}
