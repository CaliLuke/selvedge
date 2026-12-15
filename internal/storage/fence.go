package storage

import (
	"context"
	"errors"

	"github.com/CaliLuke/selvedge/backend"
)

var (
	ContextWithFence          = backend.ContextWithFence
	ContextWithCommitCheck    = backend.ContextWithCommitCheck
	ContextWithFenceRejection = backend.ContextWithFenceRejection
	contextFence              = backend.ContextFence
	rejectFence               = backend.RejectFence
)

type fenceStore struct{ TransactionManager }

// withFence holds the guard row lock until the guarded write commits.
// A nil fence is used only by explicitly classified worker/poller writes.
func (s fenceStore) withFence(ctx context.Context, f *Fence, fn func(Executor) error, preLock ...string) (err error) {
	defer func() {
		if errors.Is(err, ErrFenced) {
			_ = backend.RejectFence(ctx)
		}
	}()
	if f != nil {
		if err := backend.CheckCommit(ctx); err != nil {
			return err
		}
	}
	own := !s.InTransaction(ctx)
	if own {
		var err error
		ctx, err = s.BeginTransaction(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = s.RollbackTransaction(ctx) }()
	}
	conn := s.Conn(ctx)
	for _, id := range preLock {
		if id != "" {
			if _, err := conn.ExecContext(ctx, `UPDATE workflow_instances SET lease_epoch=lease_epoch WHERE instance_id=$1`, id); err != nil {
				return err
			}
		}
	}
	if f != nil {
		result, err := conn.ExecContext(ctx, `UPDATE workflow_instances SET lease_epoch=lease_epoch WHERE instance_id=$1 AND lease_owner=$2 AND lease_epoch=$3`, f.InstanceID, f.Owner, f.Epoch)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return ErrFenced
		}
	}
	if err := fn(conn); err != nil {
		return err
	}
	if own {
		return s.CommitTransaction(ctx)
	}
	return nil
}
