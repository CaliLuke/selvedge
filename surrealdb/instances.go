package surrealdb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"

	b "github.com/CaliLuke/selvedge/backend"
)

func (t *transaction) create(i b.WorkflowInstance) error {
	if t.get(i.InstanceID) != nil {
		return b.ErrWorkflowAlreadyStarted
	}
	if i.Framework == "" {
		i.Framework = "go"
	}
	if i.StartedAt.IsZero() {
		i.StartedAt = t.now
	}
	if i.UpdatedAt.IsZero() {
		i.UpdatedAt = t.now
	}
	i.Runnable = true
	i.LeaseEpoch = 0
	i.LeaseOwner = ""
	i.LeaseExpiresMS = nil
	t.attach(&document{Instance: i, dirty: true})
	return nil
}

func (s *store) CreateInstance(ctx context.Context, i *b.WorkflowInstance) error {
	return s.run(ctx, func(t *transaction) error {
		v := *i
		v.ParentInstanceID = ""
		v.ParentKey = ""
		return t.create(v)
	})
}

func (s *store) GetInstance(ctx context.Context, id string) (*b.WorkflowInstance, error) {
	return read(ctx, s, func(t *transaction) *b.WorkflowInstance {
		if d := t.get(id); d != nil {
			return new(d.Instance)
		}
		return nil
	})
}

func (d *document) cancel(reason string) {
	if d.Instance.Status != b.StatusRunning {
		return
	}
	if !d.Cancel {
		d.Instance.CancelReason = reason
	}
	d.Cancel = true
	d.Instance.Runnable = true
}

func (s *store) RequestCancel(ctx context.Context, id, reason string) (status b.WorkflowStatus, err error) {
	err = s.run(ctx, func(t *transaction) error {
		d := t.edit(id)
		if d == nil {
			return b.ErrInstanceNotFound
		}
		status = d.Instance.Status
		d.cancel(reason)
		return nil
	})
	return
}

func (s *store) IsCancelRequested(ctx context.Context, id string) (ok bool, err error) {
	err = s.run(ctx, func(t *transaction) error {
		d := t.get(id)
		if d == nil {
			return b.ErrInstanceNotFound
		}
		ok = d.Cancel
		return nil
	})
	return
}

func (s *store) UpdateInstanceActivity(ctx context.Context, id, key string) error {
	return s.guarded(ctx, b.ContextFence(ctx, id), id, func(t *transaction, d *document) error {
		d.Instance.CurrentActivityID = key
		d.Instance.UpdatedAt = t.now
		return nil
	})
}

var pathRE = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9]*(\.[a-zA-Z_][a-zA-Z_0-9]*)*$`)

func matchInput(data []byte, filters map[string]any) bool {
	if len(filters) == 0 {
		return true
	}
	var input any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if decoder.Decode(&input) != nil {
		return false
	}
	for path, want := range filters {
		value := input
		for _, part := range strings.Split(path, ".") {
			obj, _ := value.(map[string]any)
			var found bool
			value, found = obj[part]
			if !found {
				value = nil
				break
			}
		}
		a, _ := json.Marshal(value)
		v, err := json.Marshal(want)
		if err != nil || !bytes.Equal(a, v) {
			return false
		}
	}
	return true
}

const instancePage = `SELECT VALUE summary FROM (SELECT summary,started,iid FROM sv_instance
 WHERE ($args[0]='' OR state=$args[0])
 AND string::contains(string::lowercase(workflow),$args[1])
 AND string::contains(string::lowercase(iid),$args[2])
 AND ($args[3]=NULL OR started>$args[3])
 AND ($args[4]=NULL OR started<$args[4])
 AND ($args[5]=NULL OR started<$args[5] OR (started=$args[5] AND iid<$args[6]))
 ORDER BY started DESC,iid DESC LIMIT $args[7])`

func timestamp(v *time.Time) *int64 {
	if v == nil || v.IsZero() {
		return nil
	}
	return new(v.UnixNano())
}

func (s *store) ListInstances(ctx context.Context, o b.ListInstancesOptions) (*b.PaginationResult, error) {
	for path := range o.InputFilters {
		if !pathRE.MatchString(path) {
			return nil, errors.New("invalid input filter path")
		}
	}
	name, status := o.Filters()
	name = strings.ToLower(name)
	if o.Limit <= 0 {
		o.Limit = 50
	}
	var cursor b.WorkflowInstance
	if date, id, ok := strings.Cut(o.PageToken, "||"); ok {
		cursor.StartedAt, _ = time.Parse(time.RFC3339Nano, date)
		cursor.InstanceID = id
	}
	return read(ctx, s, func(t *transaction) *b.PaginationResult {
		p := &b.PaginationResult{}
		// Apply arbitrary JSON paths to a bounded page of candidates. The
		// common case only transfers summaries, excluding input and output.
		size := min(o.Limit, 99) + 1
		for len(p.Instances) <= o.Limit {
			rows := selectRows[*b.WorkflowInstance](t, instancePage, status, name, strings.ToLower(o.InstanceIDFilter), timestamp(o.StartedAfter), timestamp(o.StartedBefore), timestamp(&cursor.StartedAt), cursor.InstanceID, size)
			for _, i := range rows {
				cursor = *i
				if len(o.InputFilters) > 0 {
					d := t.get(i.InstanceID)
					delete(t.loaded, i.InstanceID)
					if d == nil || !matchInput(d.Instance.InputData, o.InputFilters) {
						continue
					}
				}
				p.Instances = append(p.Instances, i)
				if len(p.Instances) > o.Limit {
					break
				}
			}
			if len(rows) < size {
				break
			}
		}
		if len(p.Instances) > o.Limit {
			p.HasMore = true
			p.Instances = p.Instances[:o.Limit]
			last := p.Instances[o.Limit-1]
			p.NextPageToken = last.StartedAt.UTC().Format(time.RFC3339Nano) + "||" + last.InstanceID
		}
		return p
	})
}

func millis(ttl time.Duration) int64 {
	ms := ttl.Milliseconds()
	if ttl%time.Millisecond > 0 {
		ms++
	}
	return ms
}

func (d *document) owns(f b.Fence) bool {
	return d != nil && f.Owner != "" && d.Instance.LeaseOwner == f.Owner && d.Instance.LeaseEpoch == f.Epoch
}

func (d *document) ready(now int64) bool {
	if d == nil || d.Instance.Status != b.StatusRunning {
		return false
	}
	i := &d.Instance
	if i.LeaseOwner == "" {
		return i.Runnable
	}
	return *i.LeaseExpiresMS < now
}

func (s *store) AcquireLease(ctx context.Context, id, owner string, ttl time.Duration) (f b.Fence, ok bool, err error) {
	if ttl <= 0 || owner == "" {
		return f, false, errors.New("lease requires owner and positive TTL")
	}
	err = s.run(ctx, func(t *transaction) error {
		if !t.get(id).ready(t.now.UnixMilli()) {
			return nil
		}
		i := &t.edit(id).Instance
		i.LeaseEpoch++
		i.LeaseOwner = owner
		i.Runnable = false
		i.LeaseExpiresMS = new(t.now.UnixMilli() + millis(ttl))
		f = b.Fence{Owner: owner, Epoch: i.LeaseEpoch, InstanceID: id}
		ok = true
		return nil
	})
	return f, ok && err == nil, err
}

func (s *store) RenewLease(ctx context.Context, f b.Fence, ttl time.Duration) (ok bool, err error) {
	if ttl <= 0 {
		return false, errors.New("lease requires positive TTL")
	}
	err = s.run(ctx, func(t *transaction) error {
		d := t.get(f.InstanceID)
		if d.owns(f) && *d.Instance.LeaseExpiresMS >= t.now.UnixMilli() {
			t.edit(f.InstanceID).Instance.LeaseExpiresMS = new(t.now.UnixMilli() + millis(ttl))
			ok = true
		}
		return nil
	})
	return ok && err == nil, err
}

func (s *store) ReleaseLease(ctx context.Context, f b.Fence, runnable bool) error {
	return s.run(ctx, func(t *transaction) error {
		if !t.get(f.InstanceID).owns(f) {
			return b.ErrFenced
		}
		i := &t.edit(f.InstanceID).Instance
		i.LeaseOwner = ""
		i.LeaseExpiresMS = nil
		i.Runnable = i.Runnable || runnable
		return nil
	})
}

func (s *store) MarkRunnable(ctx context.Context, id string) error {
	return s.run(ctx, func(t *transaction) error {
		if d := t.edit(id); d != nil && d.Instance.Status == b.StatusRunning {
			d.Instance.Runnable = true
		}
		return nil
	})
}

func limit(n int) int {
	if n <= 0 {
		return 100
	}
	return n
}

func (s *store) FindDispatchable(ctx context.Context, n int, names ...string) ([]string, error) {
	return read(ctx, s, func(t *transaction) []string {
		return t.query(`SELECT VALUE iid FROM (SELECT iid,started FROM sv_instance
 WHERE state='running' AND ready!=NULL AND ready<$args[0]
 AND ($args[1]=NULL OR workflow IN $args[1])
 ORDER BY started,iid LIMIT $args[2])`, t.now.UnixMilli(), names, limit(n))
	})
}

func (s *store) TryAcquireSystemLock(ctx context.Context, name, owner string, ttl time.Duration) (ok bool, err error) {
	err = s.run(ctx, func(t *transaction) error {
		l := lookup[b.SystemLock](t, "sv_lock", encode(name))
		if l == nil || l.LockedBy == owner || l.ExpiresAt.Before(t.now) {
			t.putLock(b.SystemLock{LockName: name, LockedBy: owner, LockedAt: t.now, ExpiresAt: t.now.Add(ttl)})
			ok = true
		}
		return nil
	})
	return ok && err == nil, err
}

func (s *store) ReleaseSystemLock(ctx context.Context, name, owner string) error {
	return s.run(ctx, func(t *transaction) error {
		if l := lookup[b.SystemLock](t, "sv_lock", encode(name)); l != nil && l.LockedBy == owner {
			t.remove("sv_lock", encode(name))
		}
		return nil
	})
}

func (s *store) CleanupExpiredSystemLocks(ctx context.Context) error {
	return s.run(ctx, func(t *transaction) error {
		for _, l := range selectRows[b.SystemLock](t, "SELECT VALUE payload FROM sv_lock WHERE expiry<$args[0]", t.now.UnixNano()) {
			t.remove("sv_lock", encode(l.LockName))
		}
		return nil
	})
}
