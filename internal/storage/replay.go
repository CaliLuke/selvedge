package storage

import (
	"context"
	"errors"

	"github.com/CaliLuke/selvedge/backend"
)

// Replay reads deliberately bypass ambient transactions. Each statement
// may run on a different connection and projects back to the captured revision.
func replayPage(ctx context.Context, c Executor, p backend.ReplayPoint, cur backend.HistoryCursor, postgres bool) ([]backend.HistoryEntry, error) {
	var suffix string
	var arg any = cur.After
	switch cur.Order {
	case backend.Commands:
		suffix = "seq>$3 ORDER BY seq"
	case backend.Insertion:
		suffix = "id>$3 ORDER BY id"
	case backend.Lifecycle:
		key := "activity_id"
		if postgres {
			key += ` COLLATE "C"`
		}
		suffix = "COALESCE(seq,0)=0 AND " + key + ">$3 ORDER BY " + key
		arg = cur.Key
	default:
		return nil, errors.New("unknown replay order")
	}
	return replayEntries(ctx, c, p, suffix+" LIMIT 32", arg)
}

func replayKey(ctx context.Context, c Executor, p backend.ReplayPoint, key string) (*backend.HistoryEntry, error) {
	rows, err := replayEntries(ctx, c, p, "activity_id=$3", key)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return &rows[0], nil
}

func replayEntries(ctx context.Context, c Executor, p backend.ReplayPoint, suffix string, arg any) ([]backend.HistoryEntry, error) {
	rows, err := c.QueryContext(ctx, `SELECT id, COALESCE(seq,0),
 CASE WHEN delivered_rev<=$2 THEN COALESCE(delivered_seq,0) ELSE 0 END,
 activity_id, command,
 CASE WHEN filled_rev<=$2 THEN event_type ELSE pending_type END,
 CASE WHEN filled_rev<=$2 THEN data_type ELSE pending_encoding END, created_at,
 filled_rev<=$2 AND event_data IS NOT NULL, filled_rev<=$2 AND event_data_binary IS NOT NULL,
 COALESCE(octet_length(reservation_data),0) + CASE WHEN filled_rev<=$2 THEN
 COALESCE(octet_length(event_data),0)+COALESCE(octet_length(event_data_binary),0) ELSE 0 END
 FROM workflow_history WHERE instance_id=$1 AND issued_rev<=$2 AND `+suffix, p.InstanceID, p.Revision, arg)
	if err != nil {
		return nil, err
	}
	return scanHeaders(rows)
}

func replaySignals(ctx context.Context, c Executor, p backend.ReplayPoint, after int64) ([]backend.SignalPosition, error) {
	rows, err := c.QueryContext(ctx, `SELECT id,channel,delivered_seq,CASE WHEN consumed_rev<=$2 THEN COALESCE(consumed_seq,0) ELSE 0 END
 FROM workflow_signals WHERE instance_id=$1 AND delivered_rev<=$2 AND delivered_seq>0 AND id>$3 ORDER BY id LIMIT 32`, p.InstanceID, p.Revision, after)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []backend.SignalPosition
	for rows.Next() {
		var v backend.SignalPosition
		if err := rows.Scan(&v.ID, &v.Channel, &v.DeliveredSeq, &v.ConsumedSeq); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func replayStats(ctx context.Context, c Executor, p backend.ReplayPoint, channel string, seq int64) (backend.SignalStats, error) {
	var v backend.SignalStats
	err := c.QueryRowContext(ctx, `SELECT count(*),COALESCE(min(id),0) FROM workflow_signals WHERE instance_id=$1 AND delivered_rev<=$2 AND channel=$3 AND delivered_seq>0 AND delivered_seq<=$4 AND (consumed_seq IS NULL OR consumed_seq>$4 OR consumed_rev>$2)`, p.InstanceID, p.Revision, channel, seq).Scan(&v.Count, &v.FirstID)
	return v, err
}

func (s *SQLiteStorage) OpenReplay(ctx context.Context, id string) (*backend.ReplayHead, error) {
	return readReplayHead(ctx, observeExecutor(s.driver, s.db), id)
}

func (s *SQLiteStorage) ReplayPage(ctx context.Context, p backend.ReplayPoint, cur backend.HistoryCursor) ([]backend.HistoryEntry, error) {
	return replayPage(ctx, observeExecutor(s.driver, s.db), p, cur, false)
}

func (s *SQLiteStorage) ReplayKey(ctx context.Context, p backend.ReplayPoint, key string) (*backend.HistoryEntry, error) {
	return replayKey(ctx, observeExecutor(s.driver, s.db), p, key)
}

func (s *SQLiteStorage) ReplaySignals(ctx context.Context, p backend.ReplayPoint, after int64) ([]backend.SignalPosition, error) {
	return replaySignals(ctx, observeExecutor(s.driver, s.db), p, after)
}

func (s *SQLiteStorage) ReplaySignalStats(ctx context.Context, p backend.ReplayPoint, channel string, seq int64) (backend.SignalStats, error) {
	return replayStats(ctx, observeExecutor(s.driver, s.db), p, channel, seq)
}

func (s *PostgresStorage) OpenReplay(ctx context.Context, id string) (*backend.ReplayHead, error) {
	return readReplayHead(ctx, observeExecutor(s.driver, s.db), id)
}

func (s *PostgresStorage) ReplayPage(ctx context.Context, p backend.ReplayPoint, cur backend.HistoryCursor) ([]backend.HistoryEntry, error) {
	return replayPage(ctx, observeExecutor(s.driver, s.db), p, cur, true)
}

func (s *PostgresStorage) ReplayKey(ctx context.Context, p backend.ReplayPoint, key string) (*backend.HistoryEntry, error) {
	return replayKey(ctx, observeExecutor(s.driver, s.db), p, key)
}

func (s *PostgresStorage) ReplaySignals(ctx context.Context, p backend.ReplayPoint, after int64) ([]backend.SignalPosition, error) {
	return replaySignals(ctx, observeExecutor(s.driver, s.db), p, after)
}

func (s *PostgresStorage) ReplaySignalStats(ctx context.Context, p backend.ReplayPoint, channel string, seq int64) (backend.SignalStats, error) {
	return replayStats(ctx, observeExecutor(s.driver, s.db), p, channel, seq)
}
