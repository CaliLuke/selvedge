package surrealdb

import (
	"cmp"
	"context"
	"errors"
	"time"

	b "github.com/CaliLuke/selvedge/backend"
)

func schedule(v *b.ActivityTask, at int64) {
	v.Status = "queued"
	v.ClaimOwner = ""
	v.ClaimExpiresMS = nil
	v.NotBeforeMS = at
	v.AttemptDeadlineMS = nil
	if v.ScheduleToStartMS > 0 {
		v.ScheduleDeadlineMS = new(at + v.ScheduleToStartMS)
	}
}

func cancelTask(v *b.ActivityTask) {
	if v != nil && (v.Status == "queued" || v.Status == "running") {
		v.Status = "cancelled"
	}
}

func (s *store) ReserveActivity(ctx context.Context, f *b.Fence, seq int64, key, cmd string, task *b.ActivityTask) (out *b.HistoryEvent, err error) {
	if cmd != "activity:"+task.ActivityName {
		return nil, b.ErrHistoryKeyConflict
	}
	err = s.guarded(ctx, f, task.InstanceID, func(t *transaction, d *document) error {
		var e error
		out, e = d.reserve(t.now, key, cmd, seq, nil)
		if e != nil || out.EventData != nil || d.task(key) != nil {
			return e
		}
		v := b.ActivityTask{
			ID: t.next(), ActivityID: key, InstanceID: task.InstanceID, Seq: seq,
			ActivityName: task.ActivityName, Queue: task.Queue, InputData: task.InputData,
			Options: task.Options, MaxAttempts: task.MaxAttempts,
			ScheduleToStartMS: task.ScheduleToStartMS, StartToCloseMS: task.StartToCloseMS,
			HeartbeatTimeoutMS: task.HeartbeatTimeoutMS,
		}
		if len(v.Options) == 0 {
			v.Options = []byte("{}")
		}
		if v.MaxAttempts < 0 || v.ScheduleToStartMS < 0 || v.StartToCloseMS < 0 || v.HeartbeatTimeoutMS < 0 || v.StartToCloseMS > 0 && v.HeartbeatTimeoutMS > v.StartToCloseMS {
			return errors.New("invalid activity limits")
		}
		schedule(&v, t.now.UnixMilli())
		d.tasks[key] = &v
		return nil
	})
	return
}

func (s *store) CancelActivityAtYield(ctx context.Context, f *b.Fence, id, key, cmd string, data []byte) (out *b.HistoryEvent, err error) {
	err = s.guarded(ctx, f, id, func(_ *transaction, d *document) error {
		var e error
		out, e = d.fill(key, cmd, b.HistoryActivityCancelled, data, 0)
		if e == nil && out.EventType == b.HistoryActivityCancelled {
			cancelTask(d.task(key))
		}
		return e
	})
	return
}

func timeout(v *b.ActivityTask, now int64) *b.ActivityTimeout {
	if v.Status == "queued" && v.ScheduleDeadlineMS != nil && *v.ScheduleDeadlineMS < now {
		return &b.ActivityTimeout{Task: v, Kind: "schedule_to_start"}
	}
	if v.Status != "running" || *v.ClaimExpiresMS >= now {
		return nil
	}
	if v.MaxAttempts > 0 && v.Failures+1 >= v.MaxAttempts {
		kind := "heartbeat"
		if v.AttemptDeadlineMS != nil && *v.AttemptDeadlineMS == *v.ClaimExpiresMS {
			kind = "start_to_close"
		}
		return &b.ActivityTimeout{Task: v, Kind: kind, Exhausted: true}
	}
	if v.ScheduleToStartMS > 0 && *v.ClaimExpiresMS+v.ScheduleToStartMS < now {
		return &b.ActivityTimeout{Task: v, Kind: "schedule_to_start"}
	}
	return nil
}

func extendClaim(v *b.ActivityTask, now int64, ttl time.Duration) {
	end := now + cmp.Or(v.HeartbeatTimeoutMS, millis(ttl))
	if v.AttemptDeadlineMS != nil {
		end = min(end, *v.AttemptDeadlineMS)
	}
	v.ClaimExpiresMS = &end
}

func (d *document) task(key string) *b.ActivityTask {
	if v, ok := d.tasks[key]; ok {
		return v
	}
	v := lookup[b.ActivityTask](d.tx, "sv_task", pair(d.Instance.InstanceID, key))
	d.tasks[key] = v
	return v
}

const eligibleTasks = `SELECT VALUE payload FROM (SELECT payload,eid FROM sv_task
 WHERE state IN ['queued','running'] AND due<=$args[0] AND (expiry=NULL OR expiry>=$args[0])
 AND ($args[1]=NULL OR job IN $args[1]) AND ($args[2]=NULL OR lane IN $args[2])
 AND ($args[3]=NULL OR id=type::record('sv_task',$args[3]))
 ORDER BY eid LIMIT $args[4])`

func (s *store) claim(ctx context.Context, owner string, ttl time.Duration, n int, filter b.TaskFilter, target *string) ([]*b.ActivityTask, error) {
	if owner == "" || ttl <= 0 {
		return nil, errors.New("activity claim requires owner and positive TTL")
	}
	var out []*b.ActivityTask
	err := s.run(ctx, func(t *transaction) error {
		now := t.now.UnixMilli()
		started := time.Now()
		if target == nil && len(filter.Names) == 0 {
			return nil
		}
		candidates := selectRows[*b.ActivityTask](t, eligibleTasks, now, filter.Names, filter.Queues, target, limit(n))
		for _, v := range candidates {
			if v.Status == "running" {
				v.Failures++
			}
			v.Status = "running"
			v.ClaimOwner = owner
			v.ClaimEpoch++
			v.Attempts++
			if v.StartToCloseMS > 0 {
				v.AttemptDeadlineMS = new(now + v.StartToCloseMS)
			}
			extendClaim(v, now, ttl)
			t.putTask(v)
			claimed := *v
			claimed.ClaimStarted = started
			out = append(out, &claimed)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *store) ClaimActivityTasks(ctx context.Context, owner string, ttl time.Duration, n int, filter b.TaskFilter) ([]*b.ActivityTask, error) {
	return s.claim(ctx, owner, ttl, n, filter, nil)
}

func (s *store) ClaimActivityTask(ctx context.Context, id, key, owner string, ttl time.Duration, queues []string) (*b.ActivityTask, error) {
	tasks, err := s.claim(ctx, owner, ttl, 1, b.TaskFilter{Queues: queues}, new(pair(id, key)))
	if len(tasks) == 0 {
		return nil, err
	}
	return tasks[0], nil
}

func (s *store) claimed(ctx context.Context, c b.TaskClaim, fn func(*document, *b.ActivityTask, int64) error) error {
	return s.run(ctx, func(t *transaction) error {
		d := t.edit(c.InstanceID)
		if d == nil {
			return b.ErrFenced
		}
		v := d.task(c.ActivityID)
		now := t.now.UnixMilli()
		if v == nil || v.Status != "running" || v.Claim() != c || *v.ClaimExpiresMS < now {
			return b.ErrFenced
		}
		return fn(d, v, now)
	})
}

func (s *store) RenewActivityTask(ctx context.Context, c b.TaskClaim, ttl time.Duration, extend bool) error {
	if ttl <= 0 {
		return errors.New("activity TTL must be positive")
	}
	return s.claimed(ctx, c, func(_ *document, v *b.ActivityTask, now int64) error {
		if extend {
			extendClaim(v, now, ttl)
		}
		return nil
	})
}

func (s *store) ReleaseActivityTask(ctx context.Context, c b.TaskClaim) error {
	return s.claimed(ctx, c, func(_ *document, v *b.ActivityTask, now int64) error { schedule(v, now); return nil })
}

func (s *store) RetryActivityTask(ctx context.Context, c b.TaskClaim, data []byte, delay time.Duration) error {
	if delay < 0 {
		return errors.New("negative retry delay")
	}
	return s.claimed(ctx, c, func(_ *document, v *b.ActivityTask, now int64) error {
		v.Failures++
		v.LastError = data
		schedule(v, now+millis(delay))
		return nil
	})
}

func finish(d *document, v *b.ActivityTask, kind b.HistoryEventType, data []byte) error {
	v.Status = "completed"
	d.Instance.Runnable = true
	_, err := d.fill(v.ActivityID, "activity:"+v.ActivityName, kind, data, 0)
	return err
}

func (s *store) CompleteActivityTask(ctx context.Context, c b.TaskClaim, kind b.HistoryEventType, data []byte) error {
	if kind != b.HistoryActivityCompleted && kind != b.HistoryActivityFailed {
		return b.ErrHistoryKeyConflict
	}
	return s.claimed(ctx, c, func(d *document, v *b.ActivityTask, _ int64) error { return finish(d, v, kind, data) })
}

func (s *store) NextActivityDue(ctx context.Context, filter b.TaskFilter) (delay time.Duration, found bool, err error) {
	err = s.run(ctx, func(t *transaction) error {
		now := t.now.UnixMilli()
		if len(filter.Names) == 0 {
			return nil
		}
		rows := selectRows[b.ActivityTask](t, `SELECT VALUE payload FROM (SELECT payload,due FROM sv_task
 WHERE state='queued' AND (expiry=NULL OR expiry>=$args[0]) AND job IN $args[1] AND ($args[2]=NULL OR lane IN $args[2])
 ORDER BY due LIMIT 1)`, now, filter.Names, filter.Queues)
		if len(rows) > 0 {
			found = true
			delay = time.Duration(max(0, rows[0].NotBeforeMS-now)) * time.Millisecond
		}
		return nil
	})
	return
}

func (s *store) ListActivityTasks(ctx context.Context, id string) ([]*b.ActivityTask, error) {
	return read(ctx, s, func(t *transaction) []*b.ActivityTask {
		return selectRows[*b.ActivityTask](t, "SELECT VALUE payload FROM (SELECT payload,seq FROM sv_task WHERE iid=$args[0] ORDER BY seq)", id)
	})
}

func (s *store) FindActivityTimeouts(ctx context.Context, n int) ([]*b.ActivityTimeout, error) {
	return read(ctx, s, func(t *transaction) []*b.ActivityTimeout {
		now := t.now.UnixMilli()
		candidates := selectRows[*b.ActivityTask](t, `SELECT VALUE payload FROM (SELECT payload,eid FROM sv_task
 WHERE state IN ['queued','running'] AND expiry!=NULL AND expiry<$args[0] ORDER BY eid LIMIT $args[1])`, now, limit(n))
		out := make([]*b.ActivityTimeout, 0, len(candidates))
		for _, v := range candidates {
			if reason := timeout(v, now); reason != nil {
				out = append(out, reason)
			}
		}
		return out
	})
}

func (s *store) TimeoutActivityTask(ctx context.Context, c *b.ActivityTimeout, data []byte) error {
	if c == nil || c.Task == nil {
		return b.ErrFenced
	}
	return s.run(ctx, func(t *transaction) error {
		old := c.Task
		d := t.edit(old.InstanceID)
		if d == nil || d.Instance.Status != b.StatusRunning {
			return b.ErrFenced
		}
		v := d.task(old.ActivityID)
		if v == nil || v.ID != old.ID || v.ClaimEpoch != old.ClaimEpoch || v.Status != old.Status {
			return b.ErrFenced
		}
		actual := timeout(v, t.now.UnixMilli())
		if actual == nil || actual.Kind != c.Kind || actual.Exhausted != c.Exhausted {
			return b.ErrFenced
		}
		if c.Exhausted {
			v.Failures++
		}
		return finish(d, v, b.HistoryActivityFailed, data)
	})
}
