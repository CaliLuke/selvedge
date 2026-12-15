// Package surrealdb implements Selvedge persistence with embedded SurrealDB 4.
// Use a dedicated SurrealKV directory, owned by one process at a time.
package surrealdb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	b "github.com/CaliLuke/selvedge/backend"
)

// New returns a reusable factory. All opens of the same directory in this
// process share one database and writer. The final Close shuts down SurrealKV.
func New(path string) b.Open {
	return func(ctx context.Context) (b.Store, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := strings.TrimPrefix(path, "surrealkv://")
		if name == "" || strings.Contains(name, "://") || strings.ContainsAny(name, "?#") {
			return nil, errors.New("expected a SurrealKV directory")
		}
		name, err := filepath.Abs(name)
		if err != nil {
			return nil, err
		}
		if err := os.MkdirAll(name, 0o700); err != nil {
			return nil, err
		}
		name, err = filepath.EvalSymlinks(name)
		if err != nil {
			return nil, err
		}
		registry.Lock()
		defer registry.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		db := registry.dbs[name]
		if db == nil {
			db = &database{path: name}
			if err := db.load(ctx); err != nil {
				return nil, err
			}
			registry.dbs[name] = db
		}
		db.refs++
		return &store{database: db}, nil
	}
}

var registry = struct {
	sync.Mutex
	dbs map[string]*database
}{dbs: make(map[string]*database)}

type store struct {
	*database
	closed bool
}

type database struct {
	mu     sync.Mutex
	engine engine
	path   string
	refs   int
	fault  error
}

func (db *database) load(ctx context.Context) error {
	if err := db.engine.open(db.path); err != nil {
		return err
	}
	if err := db.migrate(ctx); err != nil {
		return errors.Join(err, db.engine.close())
	}
	return nil
}

func (s *store) Close() error {
	registry.Lock()
	defer registry.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.refs--
	if s.refs > 0 {
		return nil
	}
	delete(registry.dbs, s.path)
	return s.engine.close()
}

func (s *store) NotifyRunnable(context.Context) {}

// All handles serialize reads, fence checks and commit. Only the rows
// touched during this operation are retained, and no state survives it.
type transaction struct {
	*database
	now     time.Time
	loaded  map[string]*document
	ops     []mutation
	counter *int64
	err     error
}

type document struct {
	Instance           b.WorkflowInstance
	Cancel             bool
	LastID             int64
	Revision, Commands int64

	tx          *transaction
	dirty       bool
	historyRows map[string]*b.HistoryEvent
	tags        map[string]*versionedHeader
	tasks       map[string]*b.ActivityTask
	signals     map[int64]*b.Signal
}

func (db *database) begin() *transaction {
	return &transaction{database: db, now: time.Now().UTC(), loaded: make(map[string]*document)}
}

func (s *store) run(ctx context.Context, fn func(*transaction) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed {
		return os.ErrClosed
	}
	if s.fault != nil {
		return s.fault
	}
	tx := s.begin()
	err := fn(tx)
	if tx.err != nil {
		return tx.err
	}
	if err != nil {
		return err
	}
	return tx.commit(ctx)
}

func (t *transaction) commit(ctx context.Context) error {
	if t.counter != nil {
		t.put("sv_counter", "next", *t.counter, fields{})
	}
	for _, d := range t.loaded {
		if d != nil && d.dirty {
			d.flush()
		}
	}
	if t.err != nil {
		return t.err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(t.ops) == 0 {
		return nil
	}
	if _, err := t.engine.query(commitSQL, t.ops, false); err != nil {
		t.fault = fmt.Errorf("reopen store after failed commit: %w", err)
		return t.fault
	}
	return nil
}

func (t *transaction) next() int64 {
	if t.counter == nil {
		t.counter = lookup[int64](t, "sv_counter", "next")
		if t.counter == nil {
			t.counter = new(int64)
		}
	}
	*t.counter++
	return *t.counter
}

func (t *transaction) attach(d *document) {
	t.loaded[d.Instance.InstanceID] = d
	d.tx = t
	d.historyRows = make(map[string]*b.HistoryEvent)
	d.tasks = make(map[string]*b.ActivityTask)
	d.signals = make(map[int64]*b.Signal)
}

func (t *transaction) get(id string) *document {
	if d, ok := t.loaded[id]; ok {
		return d
	}
	d := lookup[document](t, "sv_instance", encode(id))
	if d == nil {
		t.loaded[id] = nil
		return nil
	}
	if d.Instance.InstanceID != id || (d.Instance.LeaseOwner == "") != (d.Instance.LeaseExpiresMS == nil) {
		t.err = fmt.Errorf("invalid workflow record %q", id)
		return nil
	}
	t.attach(d)
	return d
}

func (t *transaction) edit(id string) *document {
	d := t.get(id)
	if d != nil {
		d.dirty = true
	}
	return d
}

func read[T any](ctx context.Context, s *store, fn func(*transaction) T) (out T, err error) {
	err = s.run(ctx, func(t *transaction) error { out = fn(t); return nil })
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

func (s *store) guarded(ctx context.Context, f *b.Fence, id string, fn func(*transaction, *document) error) error {
	if f == nil || f.InstanceID != id || f.Owner == "" {
		return b.RejectFence(ctx)
	}
	return s.run(ctx, func(t *transaction) error {
		if err := b.CheckCommit(ctx); err != nil {
			return err
		}
		d := t.get(id)
		if d == nil || !d.owns(*f) {
			return b.RejectFence(ctx)
		}
		return fn(t, t.edit(id))
	})
}
