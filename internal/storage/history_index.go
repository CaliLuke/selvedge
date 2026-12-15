package storage

import (
	"context"
	"database/sql"
	"strconv"
	"strings"

	"github.com/CaliLuke/selvedge/backend"
)

func (s *SQLiteStorage) HistoryIndex(ctx context.Context, id string) ([]backend.HistoryEntry, error) {
	return historyIndex(ctx, s.Conn(ctx), id, false)
}
func (s *PostgresStorage) HistoryIndex(ctx context.Context, id string) ([]backend.HistoryEntry, error) {
	return historyIndex(ctx, s.Conn(ctx), id, false)
}

func historyIndex(ctx context.Context, conn Executor, id string, includeLifecycle bool) ([]backend.HistoryEntry, error) {
	suffix := " AND seq > 0 ORDER BY seq"
	if includeLifecycle {
		suffix = " ORDER BY id"
	}
	rows, err := conn.QueryContext(ctx, `SELECT id, COALESCE(seq,0), COALESCE(delivered_seq,0), activity_id, command, event_type, data_type, created_at,
 event_data IS NOT NULL, event_data_binary IS NOT NULL,
 COALESCE(octet_length(event_data),0) + COALESCE(octet_length(event_data_binary),0) + COALESCE(octet_length(reservation_data),0)
 FROM workflow_history WHERE instance_id=$1`+suffix, id)
	if err != nil {
		return nil, err
	}
	return scanHeaders(rows)
}

func scanHeaders(rows *sql.Rows) ([]backend.HistoryEntry, error) {
	defer func() { _ = rows.Close() }()
	var out []backend.HistoryEntry
	for rows.Next() {
		var h backend.HistoryEntry
		var created any
		if err := rows.Scan(&h.ID, &h.Seq, &h.DeliveredSeq, &h.ActivityID, &h.Command, &h.EventType, &h.DataType, &created, &h.HasData, &h.HasBinary, &h.PayloadBytes); err != nil {
			return nil, err
		}
		at, err := snapshotTime(created)
		if err != nil {
			return nil, err
		}
		h.CreatedAt = at.UTC()
		out = append(out, h)
	}
	return out, rows.Err()
}

func (s *SQLiteStorage) HistoryBatch(ctx context.Context, id string, keys []string) ([]*HistoryEvent, error) {
	return historyBatch(ctx, observeExecutor(s.driver, s.db), id, keys, false)
}
func (s *PostgresStorage) HistoryBatch(ctx context.Context, id string, keys []string) ([]*HistoryEvent, error) {
	return historyBatch(ctx, observeExecutor(s.driver, s.db), id, keys, false)
}

func (s *SQLiteStorage) HistoryReservations(ctx context.Context, id string, keys []string) ([]*HistoryEvent, error) {
	return historyBatch(ctx, observeExecutor(s.driver, s.db), id, keys, true)
}
func (s *PostgresStorage) HistoryReservations(ctx context.Context, id string, keys []string) ([]*HistoryEvent, error) {
	return historyBatch(ctx, observeExecutor(s.driver, s.db), id, keys, true)
}

func historyBatch(ctx context.Context, conn Executor, id string, keys []string, reservations bool) ([]*HistoryEvent, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	args := make([]any, len(keys)+1)
	args[0] = id
	params := make([]string, len(keys))
	for i, key := range keys {
		args[i+1] = key
		params[i] = "$" + strconv.Itoa(i+2)
	}
	return queryHistory(ctx, conn, reservations, " AND activity_id IN ("+strings.Join(params, ",")+")", args...)
}
