package surrealdb

import (
	"context"
	"encoding/json"

	b "github.com/CaliLuke/selvedge/backend"
)

func (s *store) StartChild(ctx context.Context, f *b.Fence, seq int64, key, cmd string, child *b.WorkflowInstance) (out *b.HistoryEvent, err error) {
	if f == nil {
		return nil, b.RejectFence(ctx)
	}
	if child == nil || cmd != "child:"+child.WorkflowName {
		return nil, b.ErrHistoryKeyConflict
	}
	err = s.guarded(ctx, f, f.InstanceID, func(t *transaction, d *document) error {
		r := b.ChildReservation{ChildID: child.InstanceID, Workflow: child.WorkflowName}
		data, e := json.Marshal(r)
		if e != nil {
			return e
		}
		existing := d.history(key)
		out, e = d.reserve(t.now, key, cmd, seq, data)
		if e != nil {
			return e
		}
		if existing != nil {
			var stored b.ChildReservation
			if json.Unmarshal(existing.ReservationData, &stored) != nil || stored != r {
				return b.ErrHistoryKeyConflict
			}
			return nil
		}
		if t.get(child.InstanceID) != nil {
			out.EventType = b.HistoryChildStartFailed
			out.DeliveredSeq = seq
			out.EventData = []byte(`{"v":1,"kind":"workflow_already_started","message":"workflow already started"}`)
			return nil
		}
		i := *child
		i.Status = b.StatusRunning
		i.ParentInstanceID = f.InstanceID
		i.ParentKey = key
		return t.create(i)
	})
	return
}

func (t *transaction) cancelChild(id, parent, key string) {
	if d := t.get(id); d != nil && d.Instance.ParentInstanceID == parent && d.Instance.ParentKey == key {
		t.edit(id).cancel("parent cancelled child")
	}
}

func (s *store) CancelChild(ctx context.Context, f *b.Fence, c *b.ChildCancel) (out *b.HistoryEvent, err error) {
	if f == nil {
		return nil, b.RejectFence(ctx)
	}
	if c == nil || c.Seq < 0 || c.EventData == nil {
		return nil, b.ErrHistoryKeyConflict
	}
	err = s.guarded(ctx, f, f.InstanceID, func(t *transaction, d *document) error {
		out = d.history(c.ChildKey)
		var r b.ChildReservation
		if out == nil || out.Command != c.ChildCommand || json.Unmarshal(out.ReservationData, &r) != nil || r.ChildID != c.ChildID {
			return b.ErrHistoryKeyConflict
		}
		if c.Seq > 0 {
			if c.Record == nil || c.Record.Seq != c.Seq || c.Record.Command != "child_cancel" || c.Record.EventData == nil {
				return b.ErrHistoryKeyConflict
			}
			if _, e := d.record(t.now, *c.Record); e != nil {
				return e
			}
		} else if out.EventData != nil {
			return nil
		}
		if out.EventType != b.HistoryChildStartFailed {
			t.cancelChild(c.ChildID, f.InstanceID, c.ChildKey)
		}
		_, e := d.fill(c.ChildKey, c.ChildCommand, b.HistoryChildCancelled, c.EventData, c.Seq)
		return e
	})
	return
}

func (t *transaction) cancelTarget(d *document, v b.ScopeTarget, seq int64) error {
	h := d.history(v.Key)
	if h == nil || h.Command != v.Command || h.Seq >= seq {
		return b.ErrHistoryKeyConflict
	}
	var kind b.HistoryEventType
	switch v.Kind {
	case "activity":
		kind = b.HistoryActivityCancelled
		cancelTask(d.task(v.Key))
	case "timer":
		kind = b.HistoryTimerCancelled
		t.remove("sv_timer", pair(d.Instance.InstanceID, v.Key))
	case "child":
		kind = b.HistoryChildCancelled
		if len(h.ReservationData) > 0 {
			var r b.ChildReservation
			if err := json.Unmarshal(h.ReservationData, &r); err != nil {
				return err
			}
			t.cancelChild(r.ChildID, d.Instance.InstanceID, v.Key)
		}
	default:
		return b.ErrHistoryKeyConflict
	}
	_, err := d.fill(v.Key, v.Command, kind, []byte(`{"v":1,"kind":"canceled","message":"context canceled"}`), seq)
	return err
}

func (s *store) CloseInstance(ctx context.Context, f b.Fence, status b.WorkflowStatus, output []byte, event *b.HistoryEvent) error {
	if status != b.StatusCompleted && status != b.StatusCancelled && status != b.StatusFailed {
		return b.ErrHistoryKeyConflict
	}
	return s.guarded(ctx, &f, f.InstanceID, func(t *transaction, d *document) error {
		if event != nil {
			if event.Command != "close" {
				return b.ErrHistoryKeyConflict
			}
			if _, e := d.record(t.now, *event); e != nil {
				return e
			}
		}
		i := &d.Instance
		i.Status = status
		i.OutputData = output
		i.UpdatedAt = t.now
		i.Runnable = false
		i.LeaseOwner = ""
		i.LeaseExpiresMS = nil
		for _, v := range selectRows[b.TimerSubscription](t, "SELECT VALUE payload FROM sv_timer WHERE iid=$args[0]", f.InstanceID) {
			t.remove("sv_timer", pair(f.InstanceID, v.TimerID))
		}
		for _, v := range selectRows[*b.ActivityTask](t, "SELECT VALUE payload FROM sv_task WHERE iid=$args[0] AND state IN ['queued','running']", f.InstanceID) {
			cancelTask(v)
			t.putTask(v)
		}
		for _, id := range t.query("SELECT VALUE iid FROM sv_instance WHERE parent_id=$args[0] AND state='running'", f.InstanceID) {
			if child := t.edit(id); child != nil {
				child.cancel("parent closed")
			}
		}
		if i.ParentInstanceID != "" {
			return t.finishChild(i, event)
		}
		return nil
	})
}

func (t *transaction) finishChild(i *b.WorkflowInstance, event *b.HistoryEvent) error {
	p := t.edit(i.ParentInstanceID)
	if p == nil || p.Instance.Status != b.StatusRunning {
		return nil
	}
	h := p.history(i.ParentKey)
	if h == nil {
		return b.ErrHistoryKeyConflict
	}
	if h.EventData != nil {
		return nil
	}
	kind, data := b.HistoryChildCompleted, i.OutputData
	if i.Status != b.StatusCompleted {
		if event == nil {
			return b.ErrHistoryKeyConflict
		}
		data = event.EventData
		kind = b.HistoryChildFailed
		if i.Status == b.StatusCancelled {
			kind = b.HistoryChildCancelled
		}
	}
	if data == nil {
		data = []byte("null")
	}
	p.Instance.Runnable = true
	_, err := p.fill(i.ParentKey, h.Command, kind, data, 0)
	return err
}
