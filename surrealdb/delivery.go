package surrealdb

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"

	b "github.com/CaliLuke/selvedge/backend"
)

func (s *store) AppendSignal(ctx context.Context, id, channel string, payload []byte) (seq int64, err error) {
	if channel == "" || len(channel) > 255 {
		return 0, b.ErrInvalidSignalChannel
	}
	err = s.run(ctx, func(t *transaction) error {
		d := t.edit(id)
		if d == nil {
			return b.ErrInstanceNotFound
		}
		if d.Instance.Status != b.StatusRunning {
			return &b.InstanceClosedError{InstanceID: id, Status: d.Instance.Status}
		}
		seq = t.next()
		t.insertSignal(&b.Signal{ID: seq, InstanceID: id, Channel: channel, Payload: payload, SentAt: t.now})
		d.Instance.Runnable = true
		return nil
	})
	return
}

func (s *store) NextSignal(ctx context.Context, id, channel string) (*b.Signal, error) {
	return read(ctx, s, func(t *transaction) *b.Signal {
		rows := selectRows[*b.Signal](t, "SELECT VALUE payload FROM (SELECT payload,eid FROM sv_signal WHERE iid=$args[0] AND channel=$args[1] AND consumed=false ORDER BY eid LIMIT 1)", id, channel)
		if len(rows) == 0 {
			return nil
		}
		rows[0].Payload = t.signalPayload(rows[0].ID)
		return rows[0]
	})
}

func (t *transaction) positions(id string) []b.SignalPosition {
	return selectRows[b.SignalPosition](t, "SELECT VALUE position FROM (SELECT position,eid FROM sv_signal WHERE iid=$args[0] AND delivered>0 ORDER BY eid)", id)
}

func (s *store) DeliveredSignals(ctx context.Context, id string) ([]b.SignalPosition, error) {
	return read(ctx, s, func(t *transaction) []b.SignalPosition { return t.positions(id) })
}

// Overlay edits made earlier in the same observation. Delivery selection
// only needs positions, never the bodies of previously recorded results.
func (d *document) delivery(seq int64) b.DeliveryBatch {
	var out b.DeliveryBatch
	if d == nil {
		return out
	}
	id := d.Instance.InstanceID
	events := selectRows[b.HistoryEntry](d.tx, "SELECT VALUE payload FROM sv_history WHERE iid=$args[0] AND delivered=$args[1] AND filled=true AND seq>0", id, seq)
	events = slices.DeleteFunc(events, func(h b.HistoryEntry) bool { return d.historyRows[h.ActivityID] != nil || d.tags[h.ActivityID] != nil })
	for _, h := range d.historyRows {
		if h != nil && h.Seq > 0 && h.EventData != nil && h.DeliveredSeq == seq {
			events = append(events, h.Entry())
		}
	}
	for _, h := range d.tags {
		if h.DeliveredSeq == seq {
			events = append(events, h.HistoryEntry)
		}
	}
	slices.SortFunc(events, func(a, c b.HistoryEntry) int { return cmp.Compare(a.Seq, c.Seq) })
	for i := range events {
		out.HistoryKeys = append(out.HistoryKeys, events[i].ActivityID)
	}
	for _, pos := range selectRows[b.SignalPosition](d.tx, "SELECT VALUE position FROM sv_signal WHERE iid=$args[0] AND delivered=$args[1]", id, seq) {
		if d.signals[pos.ID] == nil {
			out.Signals = append(out.Signals, b.SignalRef{ID: pos.ID, Channel: pos.Channel})
		}
	}
	for _, v := range d.signals {
		if v.DeliveredSeq == seq {
			out.Signals = append(out.Signals, b.SignalRef{ID: v.ID, Channel: v.Channel})
		}
	}
	slices.SortFunc(out.Signals, func(a, c b.SignalRef) int { return cmp.Compare(a.ID, c.ID) })
	return out
}

func (s *store) ArrivedUndelivered(ctx context.Context, id string) (*b.DeliveryBatch, error) {
	return read(ctx, s, func(t *transaction) *b.DeliveryBatch { v := t.get(id).delivery(0); return &v })
}

func (d *document) signal(id int64, channel string) *b.Signal {
	v := d.signals[id]
	if v == nil {
		v = lookup[b.Signal](d.tx, "sv_signal", strconv.FormatInt(id, 10))
	}
	if v == nil || v.Channel != channel || v.InstanceID != d.Instance.InstanceID {
		return nil
	}
	d.signals[id] = v
	return v
}

func (d *document) tag(seq int64, batch *b.DeliveryBatch) error {
	for _, key := range batch.HistoryKeys {
		if h := d.historyRows[key]; h != nil {
			if h.DeliveredSeq != 0 || h.EventData == nil || h.Seq > seq {
				return b.ErrDeliveryConflict
			}
			h.DeliveredSeq = seq
			continue
		}
		// Already committed values are immutable. Tag the header alone.
		h := lookup[versionedHeader](d.tx, "sv_history", pair(d.Instance.InstanceID, key))
		if h == nil || d.tags[key] != nil || h.DeliveredSeq != 0 || !h.HasData || h.Seq > seq {
			return b.ErrDeliveryConflict
		}
		if d.tags == nil {
			d.tags = make(map[string]*versionedHeader)
		}
		h.DeliveredSeq = seq
		d.tags[key] = h
	}
	for _, ref := range batch.Signals {
		v := d.signal(ref.ID, ref.Channel)
		if v == nil || v.DeliveredSeq != 0 {
			return b.ErrDeliveryConflict
		}
		v.DeliveredSeq = seq
	}
	return nil
}

func (d *document) consume(c *b.SignalConsume, h *b.HistoryEvent) error {
	v := d.signal(c.ID, c.Channel)
	if v == nil || v.ConsumedKey != "" || v.DeliveredSeq > h.Seq {
		return b.ErrSignalNotAvailable
	}
	if c.RequireDeliveredBefore != 0 && (v.DeliveredSeq == 0 || v.DeliveredSeq > c.RequireDeliveredBefore) {
		return b.ErrSignalNotAvailable
	}
	payload := d.tx.signalPayload(v.ID)
	if h.EventData != nil && !bytes.Equal(h.EventData, payload) {
		return errors.New("signal payload mismatch")
	}
	if v.DeliveredSeq == 0 {
		v.DeliveredSeq = h.Seq
	}
	v.ConsumedSeq = h.Seq
	v.ConsumedKey = h.ActivityID
	h.EventData = payload
	return nil
}

func observationKey(f *b.Fence, c *b.ObservationCommit) (key, command string, err error) {
	if c == nil || c.Seq <= 0 || (c.Record == nil) == (c.Fill == nil) || c.DeliverAll && c.Batch != nil {
		return "", "", b.ErrHistoryKeyConflict
	}
	if c.Fill != nil {
		if c.Consume != nil {
			return "", "", b.ErrSignalNotAvailable
		}
		return c.Fill.Key, c.Fill.Command, nil
	}
	r := c.Record
	if r.InstanceID != f.InstanceID {
		return "", "", b.ErrFenced
	}
	if r.Seq != c.Seq || r.ActivityID == "" || r.Command == "" {
		return "", "", b.ErrHistoryKeyConflict
	}
	if v := c.Consume; v != nil {
		if r.EventType != b.HistorySignalReceived || r.Command != "receive:"+v.Channel && r.Command != "receive_async:"+v.Channel && r.Command != "receive_timeout:"+v.Channel {
			return "", "", b.ErrSignalNotAvailable
		}
	}
	return r.ActivityID, r.Command, nil
}

func (s *store) CommitObservation(ctx context.Context, f *b.Fence, c *b.ObservationCommit) (*b.ObservationResult, error) {
	if f == nil {
		return nil, b.RejectFence(ctx)
	}
	key, cmd, err := observationKey(f, c)
	if errors.Is(err, b.ErrFenced) {
		return nil, b.RejectFence(ctx)
	}
	if err != nil {
		return nil, err
	}
	var result b.ObservationResult
	err = s.guarded(ctx, f, f.InstanceID, func(t *transaction, d *document) error {
		h := d.history(key)
		if h != nil && (h.Command != cmd || h.Seq != c.Seq) {
			return b.ErrHistoryKeyConflict
		}
		repeat := h != nil && ((c.Record != nil && (h.EventData != nil || h.EventType == b.HistorySignalNone)) || (c.Fill != nil && h.DeliveredSeq == c.Seq))
		if !repeat {
			if c.Record != nil && h != nil {
				return b.ErrHistoryKeyConflict
			}
			if e := t.observe(d, c); e != nil {
				return e
			}
		} else if x := c.Consume; x != nil {
			if v := d.signal(x.ID, x.Channel); v == nil || v.ConsumedKey != key {
				return b.ErrSignalNotAvailable
			}
		}
		result.Stored = d.history(key)
		result.Delivered = d.delivery(c.Seq)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (t *transaction) observe(d *document, c *b.ObservationCommit) error {
	if v := c.Fill; v != nil {
		if _, err := d.fill(v.Key, v.Command, v.EventType, v.EventData, 0); err != nil {
			return err
		}
	}
	if c.Cancel != nil {
		for _, target := range c.Cancel.Targets {
			if err := t.cancelTarget(d, target, c.Seq); err != nil {
				return err
			}
		}
	}
	if v := c.Retire; v != nil {
		if _, err := d.fill(v.Key, "sleep", b.HistoryTimerSuperseded, []byte("true"), 0); err != nil {
			return err
		}
		t.remove("sv_timer", pair(d.Instance.InstanceID, v.Key))
	}
	batch := c.Batch
	if c.DeliverAll {
		all := d.delivery(0)
		batch = &all
	}
	if batch != nil {
		if err := d.tag(c.Seq, batch); err != nil {
			return err
		}
	}
	if c.Record != nil {
		r := *c.Record
		if c.Consume != nil {
			if err := d.consume(c.Consume, &r); err != nil {
				return err
			}
		}
		_, err := d.record(t.now, r)
		return err
	}
	return nil
}
