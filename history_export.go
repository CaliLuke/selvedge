package selvedge

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/CaliLuke/selvedge/backend"
	"github.com/CaliLuke/selvedge/internal/replay"
)

func openSnapshot(ctx context.Context, app *App, id string) (*replay.Snapshot, error) {
	store := app.Backend()
	if app.closed.Load() || store == nil {
		return nil, ErrAppNotStarted
	}
	index, err := replay.OpenSnapshot(ctx, store, id)
	if err != nil {
		return nil, err
	}
	if index == nil {
		return nil, &WorkflowNotFoundError{InstanceID: id}
	}
	return index, nil
}

func recordedInstance(s *replay.Snapshot) RecordedInstance {
	i := s.Instance
	return RecordedInstance{
		InstanceID: i.InstanceID, WorkflowName: i.WorkflowName, Status: i.Status,
		Input: i.InputData, Output: i.OutputData, CancelRequested: s.CancelRequested,
		CancelReason: i.CancelReason, ParentInstanceID: i.ParentInstanceID, ParentKey: i.ParentKey,
	}
}

func recordedEvent(row *backend.HistoryEvent) RecordedEvent {
	return RecordedEvent{Seq: row.Seq, Key: row.ActivityID, Command: row.Command, EventType: string(row.EventType),
		Data: row.EventData, DataType: row.DataType, Binary: row.EventDataBinary, Reservation: row.ReservationData, DeliveredSeq: row.DeliveredSeq}
}

// ExportHistory returns a materialized portable history. Use ExportHistoryTo
// to write the same JSON without retaining previously written payloads.
func ExportHistory(ctx context.Context, app *App, id string) (*RecordedHistory, error) {
	s, err := openSnapshot(ctx, app, id)
	if err != nil {
		return nil, err
	}
	history := &RecordedHistory{Format: historyFormat, Instance: recordedInstance(s), Events: make([]RecordedEvent, 0, s.Events), Signals: make([]RecordedSignal, 0)}
	err = s.Walk(ctx, func(row *backend.HistoryEvent) error {
		history.Events = append(history.Events, recordedEvent(row))
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := s.WalkSignals(ctx, func(p backend.SignalPosition) error {
		history.Signals = append(history.Signals, RecordedSignal(p))
		return nil
	}); err != nil {
		return nil, err
	}
	return history, nil
}

// ExportHistoryTo writes a consistent selvedge.history/v1 document in bounded
// batches. It never holds a storage transaction while calling dst.Write.
// On error the caller should discard any partial output. The caller owns dst.
func ExportHistoryTo(ctx context.Context, app *App, id string, dst io.Writer) error {
	if dst == nil {
		return errors.New("nil history writer")
	}
	s, err := openSnapshot(ctx, app, id)
	if err != nil {
		return err
	}
	out := historyWriter{ctx: ctx, dst: dst}
	if err := out.value(`{"format":"`+historyFormat+`","instance":`, recordedInstance(s)); err != nil {
		return err
	}
	if err := out.write([]byte(`,"events":[`)); err != nil {
		return err
	}
	prefix := ""
	err = s.Walk(ctx, func(row *backend.HistoryEvent) error {
		err := out.value(prefix, recordedEvent(row))
		prefix = ","
		return err
	})
	if err != nil {
		return err
	}
	if err := out.write([]byte(`],"signals":[`)); err != nil {
		return err
	}
	prefix = ""
	if err := s.WalkSignals(ctx, func(p backend.SignalPosition) error {
		if err := out.value(prefix, RecordedSignal(p)); err != nil {
			return err
		}
		prefix = ","
		return nil
	}); err != nil {
		return err
	}
	return out.write([]byte(`]}`))
}

type historyWriter struct {
	ctx context.Context
	dst io.Writer
}

func (w historyWriter) value(prefix string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if prefix != "" {
		if err := w.write([]byte(prefix)); err != nil {
			return err
		}
	}
	return w.write(data)
}
func (w historyWriter) write(data []byte) error {
	if err := w.ctx.Err(); err != nil {
		return err
	}
	n, err := w.dst.Write(data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return w.ctx.Err()
}
