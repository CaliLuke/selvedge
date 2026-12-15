package storage

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/CaliLuke/selvedge/backend"
)

// ReadSnapshot uses a deferred transaction, bypassing the pool's immediate write transactions.
// In-memory SQLite databases (":memory:" with shared cache) cannot use WAL.
// Their snapshots block writers until the read transaction ends.
func (s *SQLiteStorage) ReadSnapshot(ctx context.Context, id string) (*InstanceSnapshot, error) {
	return readSnapshot(ctx, s.db, s.driver, id, "BEGIN", fullSnapshot)
}

// ReadSnapshot fixes all replay inputs to the same PostgreSQL MVCC snapshot.
func (s *PostgresStorage) ReadSnapshot(ctx context.Context, id string) (*InstanceSnapshot, error) {
	return readSnapshot(ctx, s.db, s.driver, id, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", fullSnapshot)
}

func (s *SQLiteStorage) ReadSnapshotIndex(ctx context.Context, id string) (*backend.SnapshotIndex, error) {
	return readSnapshot(ctx, s.db, s.driver, id, "BEGIN", indexedSnapshot)
}

func (s *PostgresStorage) ReadSnapshotIndex(ctx context.Context, id string) (*backend.SnapshotIndex, error) {
	return readSnapshot(ctx, s.db, s.driver, id, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY", indexedSnapshot)
}

func readSnapshot[T any](ctx context.Context, db *sql.DB, driver Driver, id, begin string, load func(context.Context, Executor, string, *InstanceSnapshot) (*T, error)) (result *T, err error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	observed := observeExecutor(driver, conn)
	if _, err = observed.ExecContext(ctx, begin); err != nil {
		// An error can mean the server began the transaction but its acknowledgement
		// was lost. database/sql cannot detect a manual transaction in that state.
		_ = conn.Raw(func(any) error { return sqldriver.ErrBadConn })
		return nil, err
	}
	// Always release the transaction, including on caller cancellation. No callbacks or notifications.
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, rollbackErr := observed.ExecContext(cleanup, "ROLLBACK"); rollbackErr != nil {
			// A manually started transaction is invisible to database/sql. Discard its
			// connection if rollback failed, so a later caller cannot inherit it.
			_ = conn.Raw(func(any) error { return sqldriver.ErrBadConn })
			result = nil
			err = errors.Join(err, fmt.Errorf("rollback snapshot: %w", rollbackErr))
		}
	}()
	head, err := readReplayHead(ctx, observed, id)
	if err != nil || head == nil {
		return nil, err
	}
	return load(ctx, observed, id, &InstanceSnapshot{Instance: head.Instance, CancelRequested: head.CancelRequested})
}

func indexedSnapshot(ctx context.Context, conn Executor, id string, s *InstanceSnapshot) (*backend.SnapshotIndex, error) {
	history, err := historyIndex(ctx, conn, id, true)
	if err != nil {
		return nil, err
	}
	signals, err := deliveredSignals(ctx, conn, id)
	if err != nil {
		return nil, err
	}
	return &backend.SnapshotIndex{Instance: s.Instance, CancelRequested: s.CancelRequested, History: history, Signals: signals}, nil
}

func fullSnapshot(ctx context.Context, observed Executor, id string, snapshot *InstanceSnapshot) (*InstanceSnapshot, error) {
	var err error
	snapshot.History, err = readSnapshotHistory(ctx, observed, id)
	if err != nil {
		return nil, err
	}
	snapshot.Signals, err = deliveredSignals(ctx, observed, id)
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}

func readReplayHead(ctx context.Context, conn Executor, id string) (*backend.ReplayHead, error) {
	snapshot := &backend.ReplayHead{Instance: new(WorkflowInstance)}
	inst := snapshot.Instance
	var input, output sql.NullString
	var expiry sql.NullInt64
	var started, updated any
	err := conn.QueryRowContext(ctx, `SELECT instance_id, workflow_name, COALESCE(framework,''), status, input_data, output_data,
 COALESCE(current_activity_id,''), COALESCE(source_hash,''), COALESCE(owner_service,''),
 COALESCE(lease_owner,''), lease_epoch, lease_expires_ms, runnable, started_at, updated_at,
 COALESCE(cancel_reason,''), COALESCE(parent_instance_id,''), COALESCE(parent_key,''), cancel_requested_at IS NOT NULL, replay_revision, history_count, command_count
 FROM workflow_instances WHERE instance_id=$1`, id).Scan(&inst.InstanceID, &inst.WorkflowName, &inst.Framework, &inst.Status, &input, &output,
		&inst.CurrentActivityID, &inst.SourceHash, &inst.OwnerService, &inst.LeaseOwner, &inst.LeaseEpoch, &expiry, &inst.Runnable,
		&started, &updated, &inst.CancelReason, &inst.ParentInstanceID, &inst.ParentKey, &snapshot.CancelRequested, &snapshot.Revision, &snapshot.Events, &snapshot.Commands)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if input.Valid {
		inst.InputData = []byte(input.String)
	}
	if output.Valid {
		inst.OutputData = []byte(output.String)
	}
	if expiry.Valid {
		inst.LeaseExpiresMS = &expiry.Int64
	}
	inst.StartedAt, err = snapshotTime(started)
	if err != nil {
		return nil, err
	}
	inst.UpdatedAt, err = snapshotTime(updated)
	return snapshot, err
}

func readSnapshotHistory(ctx context.Context, conn Executor, id string) ([]*HistoryEvent, error) {
	return queryHistory(ctx, conn, false, " ORDER BY id", id)
}

func queryHistory(ctx context.Context, conn Executor, reservations bool, suffix string, args ...any) ([]*HistoryEvent, error) {
	values := "event_data, event_data_binary"
	if reservations {
		values = "NULL, NULL"
	}
	rows, err := conn.QueryContext(ctx, `SELECT id, instance_id, activity_id, COALESCE(seq,0), COALESCE(delivered_seq,0), command,
 event_type, `+values+`, data_type, reservation_data, created_at
 FROM workflow_history WHERE instance_id=$1`+suffix, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var history []*HistoryEvent
	for rows.Next() {
		event := new(HistoryEvent)
		var data, reservation sql.NullString
		var created any
		if err := rows.Scan(&event.ID, &event.InstanceID, &event.ActivityID, &event.Seq, &event.DeliveredSeq, &event.Command, &event.EventType, &data, &event.EventDataBinary, &event.DataType, &reservation, &created); err != nil {
			return nil, err
		}
		if data.Valid {
			event.EventData = []byte(data.String)
		}
		if reservation.Valid {
			event.ReservationData = []byte(reservation.String)
		}
		event.CreatedAt, err = snapshotTime(created)
		if err != nil {
			return nil, err
		}
		history = append(history, event)
	}
	return history, rows.Err()
}

func snapshotTime(value any) (time.Time, error) {
	switch v := value.(type) {
	case time.Time:
		return v, nil
	case string:
		return parseSQLiteTime(v)
	default:
		return time.Time{}, fmt.Errorf("unexpected snapshot timestamp type %T", value)
	}
}
