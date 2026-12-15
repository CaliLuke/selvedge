package surrealdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	b "github.com/CaliLuke/selvedge/backend"
)

type metadata struct {
	Next  int64
	Locks map[string]b.SystemLock
}

type legacyDocument struct {
	Instance b.WorkflowInstance
	Cancel   bool
	History  []*b.HistoryEvent
	Tasks    map[string]*b.ActivityTask
	Timers   map[string]*b.TimerSubscription
	Signals  []*b.Signal
}

type envelope struct {
	Version  int
	Meta     *metadata       `json:",omitempty"`
	Workflow *legacyDocument `json:",omitempty"`
}

// Validate invariants used by dispatch and replay before serving a recovered store.
func (d *legacyDocument) valid() bool {
	i := &d.Instance
	if (i.LeaseOwner == "") != (i.LeaseExpiresMS == nil) || d.Timers == nil || d.Tasks == nil {
		return false
	}
	for k, h := range d.History {
		if h == nil || h.InstanceID != i.InstanceID || h.ID != int64(k+1) {
			return false
		}
	}
	for _, v := range d.Signals {
		if v == nil || v.InstanceID != i.InstanceID {
			return false
		}
	}
	for k, v := range d.Timers {
		if v == nil || v.InstanceID != i.InstanceID || v.TimerID != k {
			return false
		}
	}
	for k, v := range d.Tasks {
		if v == nil || v.InstanceID != i.InstanceID || v.ActivityID != k || v.Status == "running" && v.ClaimExpiresMS == nil {
			return false
		}
	}
	return true
}

// Migrate the original aggregate format one workflow at a time. Removing
// its source in the same transaction makes interruption safe.
func (db *database) migrate(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		t := db.begin()
		rows := t.query("SELECT VALUE payload FROM sv_document LIMIT 1")
		if t.err != nil {
			return t.err
		}
		if len(rows) == 0 {
			return db.upgradeHeaders(ctx)
		}
		if err := t.importDocument(rows[0]); err != nil {
			return err
		}
		if err := t.commit(ctx); err != nil {
			return err
		}
	}
}

func (t *transaction) importDocument(row string) error {
	var e envelope
	if err := json.Unmarshal([]byte(row), &e); err != nil {
		return err
	}
	if e.Version != 1 || (e.Meta == nil) == (e.Workflow == nil) {
		return errors.New("invalid Selvedge document or unsupported format")
	}
	key := "meta"
	if e.Meta != nil {
		if e.Meta.Next < 0 || e.Meta.Locks == nil {
			return errors.New("invalid Selvedge metadata")
		}
		t.counter = &e.Meta.Next
		for _, l := range e.Meta.Locks {
			t.putLock(l)
		}
	} else {
		v := e.Workflow
		if !v.valid() {
			return fmt.Errorf("invalid Selvedge workflow document %q", v.Instance.InstanceID)
		}
		d := &document{Instance: v.Instance, Cancel: v.Cancel, LastID: int64(len(v.History)), dirty: true}
		key = "w_" + encode(d.Instance.InstanceID)[1:]
		t.attach(d)
		for _, h := range v.History {
			if h.Seq > 0 {
				d.Commands++
			}
			t.putHistory(h, 0)
		}
		for _, task := range v.Tasks {
			t.putTask(task)
		}
		for _, timer := range v.Timers {
			t.putTimer(timer)
		}
		for _, signal := range v.Signals {
			t.insertSignal(signal)
		}
	}
	stored := t.query("SELECT VALUE payload FROM type::record('sv_document',$args[0])", key)
	if len(stored) != 1 || stored[0] != row {
		return errors.New("invalid Selvedge document key")
	}
	t.remove("sv_document", key)
	return nil
}

// Import the original per-event schema and version 2 in bounded pages.
// Replacing each marker, ordered index and counter is one atomic commit.
func (db *database) upgradeHeaders(ctx context.Context) error {
	t := db.begin()
	version := lookup[int](t, "sv_counter", "index_schema")
	if t.err != nil {
		return t.err
	}
	if version != nil {
		if *version == 4 {
			return nil
		}
		if *version != 2 && *version != 3 {
			return fmt.Errorf("unsupported history index version %d", *version)
		}
	}
	if version == nil || *version < 3 {
		if err := db.upgradeTable(ctx, "sv_history", 3); err != nil {
			return err
		}
	}
	if err := db.upgradeTable(ctx, "sv_signal", 4); err != nil {
		return err
	}
	t.put("sv_counter", "index_schema", 4, fields{})
	return t.commit(ctx)
}

func (db *database) upgradeTable(ctx context.Context, table string, target int) error {
	t := db.begin()
	var cursor string
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page := "SELECT VALUE record::id(id) FROM (SELECT id FROM " + table + " WHERE (revision IS NONE OR revision<$args[1])"
		if cursor != "" {
			page += " AND id>type::record('" + table + "',$args[0])"
		}
		keys := t.query(page+" ORDER BY id LIMIT 128)", cursor, target)
		if t.err != nil || len(keys) == 0 {
			return t.err
		}
		for _, key := range keys {
			update := db.begin()
			if err := update.upgrade(table, key); err != nil {
				return err
			}
			if err := update.commit(ctx); err != nil {
				return err
			}
			cursor = key
		}
	}
}

func (t *transaction) upgrade(table, key string) error {
	if table == "sv_signal" {
		v := lookup[b.Signal](t, table, key)
		if v == nil {
			return errors.New("missing signal during index upgrade")
		}
		// Some pre-release databases already split the payload. Preserve
		// it when the old record contains only the delivery metadata.
		if v.Payload == nil && lookup[[]byte](t, "sv_signal_value", key) != nil {
			t.putSignal(v, 0)
		} else {
			t.insertSignal(v)
		}
		return t.err
	}
	row := lookup[b.HistoryEvent](t, "sv_value", key)
	if t.err != nil {
		return t.err
	}
	if row == nil || pair(row.InstanceID, row.ActivityID) != key {
		return errors.New("missing or invalid history value during index upgrade")
	}
	if row.Seq > 0 {
		d := t.edit(row.InstanceID)
		if d == nil {
			return errors.New("missing instance during index upgrade")
		}
		if lookup[string](t, "sv_replay", replayPrefix(row.InstanceID, "i")+number(row.ID)) == nil {
			d.Commands++
		}
	}
	t.putHeader(key, row, 0)
	return t.err
}
