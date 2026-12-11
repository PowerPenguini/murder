package store

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"modernc.org/sqlite"
)

// replicatedTables are the tables every node of a cluster holds the same,
// in an order that inserts referenced rows first. The others (meta's node
// name, images) belong to one node.
var replicatedTables = []string{"apps", "app_revisions", "rollouts", "tenants", "secrets", "domains", "acme_challenges", "acme_accounts", "acme_revocations", "plugins", "plugin_tenants", "plugin_usage", "plugin_reports", "nodes", "admissions", "departed_keys", "events", "devices", "panel_users", "panel_passkeys", "panel_enrollments", "panel_sessions", "panel_secrets", "operation_lease"}

// tableSince is the schema version that added a replicated table: a
// snapshot of an older release has none.
var tableSince = map[string]int{"plugins": PluginsSchema, "plugin_tenants": PluginsSchema, "plugin_usage": PluginsSchema, "plugin_reports": PluginsSchema, "operation_lease": LeaseSchema, "acme_revocations": 19, "domains": 18, "acme_challenges": 18, "acme_accounts": 18, "admissions": 16, "departed_keys": 16, "app_revisions": 14, "rollouts": 15, "devices": 12, "panel_users": 13, "panel_passkeys": 13, "panel_enrollments": 13, "panel_sessions": 13, "panel_secrets": 13}

// Refused reports whether a batch failed the same way on every node that
// applies it: stale, malformed, or against the state (a constraint, a
// statement the schema cannot run). Any other failure, such as a full disk
// or a batch of a newer release, is the node's own, and a node that cannot
// apply what every other node applied must stop rather than diverge.
func Refused(err error) bool {
	return errors.Is(err, ErrStale) || errors.As(err, new(refusal))
}

// refusal is a batch every node refuses alike.
type refusal struct{ err error }

func (r refusal) Error() string { return "refused: " + r.err.Error() }
func (r refusal) Unwrap() error { return r.err }

// undecodable is a value the state holds that this node cannot read, as
// JSON that does not parse: every node of its release reads it alike.
type undecodable struct{ err error }

func (u undecodable) Error() string { return u.err.Error() }
func (u undecodable) Unwrap() error { return u.err }

// nodeFailure reports a SQLite failure of this node's own database rather
// than of the statement: it may not happen on another node.
func nodeFailure(err error) bool {
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) {
		return true // not SQLite's verdict on the statement
	}
	switch sqliteErr.Code() & 0xff {
	case 3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 14, 15, 26: // PERM ABORT BUSY LOCKED NOMEM READONLY INTERRUPT IOERR CORRUPT FULL CANTOPEN PROTOCOL NOTADB
		return true
	}
	return false
}

// appliedIndex is the index of the last log entry applied, with a way to
// wait for a later one.
type appliedIndex struct {
	mu      sync.Mutex
	index   uint64
	advance chan struct{}
}

func (a *appliedIndex) get() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.index
}

func (a *appliedIndex) set(index uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.index = index
	if a.advance != nil {
		close(a.advance)
		a.advance = nil
	}
}

// wait returns once index is applied.
func (a *appliedIndex) wait(ctx context.Context, index uint64) error {
	for {
		a.mu.Lock()
		if a.index >= index {
			a.mu.Unlock()
			return nil
		}
		if a.advance == nil {
			a.advance = make(chan struct{})
		}
		advance := a.advance
		a.mu.Unlock()
		select {
		case <-advance:
		case <-ctx.Done():
			return fmt.Errorf("wait for log entry %d: %w", index, ctx.Err())
		}
	}
}

// Replicate hands every batch to commit, which must have the cluster's log
// apply it here (through ApplyEntry) before it returns its index, instead
// of applying it at once. Before a write is computed, catchUp must apply
// here every change the cluster has made, so the write is checked against
// them.
func (s *SQLite) Replicate(commit func(Batch) (uint64, error), catchUp func() error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.catchUp = catchUp
	s.commit = func(batch Batch) (*snapshot, error) {
		index, err := commit(batch)
		if err != nil {
			return nil, err
		}
		// What the write made, not what later entries made of it.
		if state, ok := s.recent.get(index); ok {
			return state, nil
		}
		return s.state.Load(), nil
	}
}

// recentStates keeps the states the last log entries made, for the writes
// waiting for them.
type recentStates struct {
	mu     sync.Mutex
	states map[uint64]*snapshot
	order  []uint64
	// outcomes are how the last batches went, by ID.
	outcomes map[string]Outcome
	ids      []string
}

// Outcome is how a batch went: the entry it was applied as, or why every
// node refused it.
type Outcome struct {
	Index uint64
	Err   error
}

func (r *recentStates) outcome(id string, index uint64, err error) {
	if id == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.outcomes == nil {
		r.outcomes = map[string]Outcome{}
	}
	// A batch sent again after its first copy reached the log is refused
	// as stale: how the first went is its outcome.
	if _, known := r.outcomes[id]; known {
		return
	}
	r.outcomes[id] = Outcome{Index: index, Err: err}
	r.ids = append(r.ids, id)
	if len(r.ids) > outcomesKept {
		delete(r.outcomes, r.ids[0])
		r.ids = r.ids[1:]
	}
}

// Applied says how the batch with id went, if this node applied it
// lately.
func (s *SQLite) Outcome(id string) (Outcome, bool) {
	s.recent.mu.Lock()
	defer s.recent.mu.Unlock()
	outcome, ok := s.recent.outcomes[id]
	return outcome, ok
}

const recentKept = 64

// outcomesKept is how many batches' outcomes a node remembers, from every
// node's writes: enough that a write whose leader went away while it was
// committed finds how it went, however busy the cluster was meanwhile,
// instead of being made again. One costs about a hundred bytes.
const outcomesKept = 16384

func (r *recentStates) put(index uint64, state *snapshot) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.states == nil {
		r.states = map[uint64]*snapshot{}
	}
	r.states[index] = state
	r.order = append(r.order, index)
	if len(r.order) > recentKept {
		delete(r.states, r.order[0])
		r.order = r.order[1:]
	}
}

func (r *recentStates) get(index uint64) (*snapshot, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	state, ok := r.states[index]
	return state, ok
}

// Applied is the index of the last log entry applied here.
func (s *SQLite) Applied() uint64 { return s.applied.get() }

// WaitApplied returns once the log entry at index is applied here.
func (s *SQLite) WaitApplied(ctx context.Context, index uint64) error {
	return s.applied.wait(ctx, index)
}

// ApplyEntry applies the batch of the cluster log's entry at index. An entry
// at or below the applied index is skipped: the log replays entries the
// database already holds after a restart. A refused batch changes nothing,
// on every node, and still counts as applied.
func (s *SQLite) ApplyEntry(index uint64, batch Batch) error {
	if index <= s.applied.get() {
		return nil
	}
	next, err := s.transactBatch(batch.Signal, func(tx *sql.Tx, current *snapshot, w *watched) error {
		// The applied index is counted under the batch's authorizer too.
		return applyBatch(tx, current, batch, w, func() error {
			return setMeta(tx, "applied", strconv.FormatUint(index, 10))
		})
	})
	if err == nil {
		s.recent.put(index, next)
	}
	if err == nil || Refused(err) {
		s.recent.outcome(batch.ID, index, err)
		s.applied.set(index)
	}
	return err
}

// StartLog prepares the state for a new cluster log, whose first entries
// the state does not hold: the log starts at index 1 again.
func (s *SQLite) StartLog() error {
	err := s.local(func(tx *sql.Tx) error {
		_, err := tx.Exec(`UPDATE meta SET value = '0' WHERE key = 'applied'`)
		return err
	})
	if err == nil {
		s.applied.set(0)
	}
	return err
}

// Cluster names the cluster the state belongs to: empty for a node of no
// cluster, which a bootstrap names.
func (s *SQLite) Cluster() string { return s.state.Load().cluster }

// NameCluster names the cluster a bootstrap started, in its first entry.
func (s *SQLite) NameCluster(name, actor string) error {
	_, err := s.write(false, func(tx *recorder, current *snapshot, now time.Time) error {
		if current.cluster == name {
			return errUnchanged
		}
		if err := tx.Exec(`INSERT INTO meta (key, value) VALUES ('cluster', ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value`, name); err != nil {
			return err
		}
		return event(tx, now, actor, "cluster.started", "", "", name)
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// Fresh reports whether the state holds nothing yet: a node may only join a
// cluster, and take the cluster's state, with nothing of its own to lose.
func (s *SQLite) Fresh() bool {
	state := s.state.Load()
	return state.version == 0 && len(state.apps) == 0 && len(state.tenants) == 0 && len(state.nodes) == 0 && state.cluster == ""
}

// SnapshotFile writes a copy of the whole database, as it is at one
// moment, to a new private file beside it and returns its name; the
// caller removes it. It includes the index of the last log entry applied.
func (s *SQLite) SnapshotFile() (string, error) {
	temp, err := os.CreateTemp(filepath.Dir(s.path), filepath.Base(s.path)+".backup-*")
	if err != nil {
		return "", err
	}
	name := temp.Name()
	_ = temp.Close()
	if _, err := s.db.Exec(`VACUUM INTO ?`, name); err != nil {
		removeDatabase(name)
		return "", fmt.Errorf("copy the database: %w", err)
	}
	if err := selfContained(name); err != nil {
		removeDatabase(name)
		return "", fmt.Errorf("check the copy: %w", err)
	}
	return name, nil
}

// InstallSnapshot replaces the replicated state with the one in from,
// a copy SnapshotFile made on another node of the same release, unless the
// state already holds the log entries the snapshot does. What belongs to
// this node alone stays. It reports whether it replaced the state.
func (s *SQLite) InstallSnapshot(from io.Reader) (bool, error) {
	temp, err := os.CreateTemp(filepath.Dir(s.path), filepath.Base(s.path)+".restore-*")
	if err != nil {
		return false, err
	}
	name := temp.Name()
	defer removeDatabase(name)
	_, err = io.Copy(temp, from)
	if err = errors.Join(err, temp.Close()); err != nil {
		return false, err
	}
	version, err := checkSnapshot(name)
	if err != nil {
		return false, fmt.Errorf("snapshot: %w", err)
	}

	s.applying.Lock()
	defer s.applying.Unlock()
	// ATTACH cannot run inside a transaction; the one connection keeps it.
	if _, err := s.db.Exec(`ATTACH DATABASE ? AS snapshot`, uri(name, "mode=ro")); err != nil {
		return false, err
	}
	defer s.db.Exec(`DETACH DATABASE snapshot`)
	var index uint64
	installed := false
	_, err = s.transactLocked(true, func(tx *sql.Tx, _ *snapshot) error {
		var applied string
		if err := tx.QueryRow(`SELECT value FROM snapshot.meta WHERE key = 'applied'`).Scan(&applied); err != nil {
			return err
		}
		if index, err = strconv.ParseUint(applied, 10, 64); err != nil {
			return fmt.Errorf("applied log index %q: %w", applied, err)
		}
		if index <= s.applied.get() {
			return nil
		}
		// A snapshot of an older release, such as this node's own from
		// before an upgrade, lacks what migrations added since.
		if version > schemaVersion {
			return fmt.Errorf("%w: a snapshot of schema version %d, this node runs %d", ErrSchema, version, schemaVersion)
		}
		for _, table := range slices.Backward(replicatedTables) {
			if _, err := tx.Exec(`DELETE FROM main.` + table); err != nil {
				return err
			}
		}
		for _, table := range replicatedTables {
			if version < tableSince[table] {
				continue
			}
			columns, err := columnsOf(tx, "snapshot", table)
			if err != nil {
				return err
			}
			if table == "events" {
				// Events of ids past the bound, which a snapshot of an
				// older release may hold, get ids below it as an upgrade
				// gives them.
				if err := installEvents(tx, columns); err != nil {
					return err
				}
				continue
			}
			if _, err := tx.Exec(`INSERT INTO main.` + table + ` (` + columns + `) SELECT ` + columns + ` FROM snapshot.` + table); err != nil {
				return err
			}
		}
		installed = true
		if _, err := tx.Exec(`DELETE FROM main.meta WHERE key = 'cluster'`); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM main.meta WHERE key = 'frozen'`); err != nil {
			return err
		}
		_, err := tx.Exec(`INSERT INTO main.meta (key, value) SELECT key, value FROM snapshot.meta WHERE key IN ('version', 'applied', 'cluster', 'frozen')
			ON CONFLICT (key) DO UPDATE SET value = excluded.value`)
		return err
	})
	if err != nil {
		return false, err
	}
	if installed {
		s.applied.set(index)
	}
	return installed, nil
}

// installEvents copies a snapshot's events, giving those of ids past
// maxEventID ids below it, in the order of their ids, as boundEventIDs does
// on a node that upgrades the same events in place: the ids are the same.
func installEvents(tx *sql.Tx, columns string) error {
	if _, err := tx.Exec(`INSERT INTO main.events (`+columns+`) SELECT `+columns+` FROM snapshot.events WHERE id <= ?`, maxEventID); err != nil {
		return err
	}
	high, err := highEventIDs(tx, "snapshot.events")
	if err != nil || len(high) == 0 {
		return err
	}
	var others []string
	for _, column := range strings.Split(columns, ", ") {
		if column != `"id"` {
			others = append(others, column)
		}
	}
	rest := strings.Join(others, ", ")
	ids, err := newEventIDs(tx, "main.events")
	if err != nil {
		return err
	}
	for _, old := range high {
		id, err := ids.take()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO main.events ("id", `+rest+`) SELECT ?, `+rest+` FROM snapshot.events WHERE id = ?`, id, old); err != nil {
			return err
		}
	}
	return nil
}

// checkSnapshot checks that a snapshot is whole and made by a release that
// replicates, and returns its schema version.
func checkSnapshot(path string) (int, error) {
	db, err := sql.Open("sqlite", uri(path, "mode=ro"))
	if err != nil {
		return 0, err
	}
	defer db.Close()
	var version int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil {
		return 0, err
	}
	if version < firstBatchSchema {
		return 0, fmt.Errorf("%w: schema version %d comes from no cluster", ErrSchema, version)
	}
	if version > schemaVersion {
		return version, nil // refused unless the node holds it already
	}
	return version, check(db)
}

// columnsOf lists a table's columns, quoted, for copying between schema
// versions.
func columnsOf(tx *sql.Tx, schema, table string) (string, error) {
	rows, err := tx.Query(`SELECT name FROM pragma_table_info(?, ?)`, table, schema)
	if err != nil {
		return "", err
	}
	var columns []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			rows.Close()
			return "", err
		}
		columns = append(columns, `"`+column+`"`)
	}
	if err := closeRows(rows); err != nil {
		return "", err
	}
	if len(columns) == 0 {
		return "", fmt.Errorf("the snapshot has no table %s", table)
	}
	return strings.Join(columns, ", "), nil
}

func (s *SQLite) Nodes() []Node {
	state := s.state.Load()
	nodes := make([]Node, 0, len(state.nodes))
	for _, name := range slices.Sorted(maps.Keys(state.nodes)) {
		// States share what a write did not change: a caller must not
		// change the state through what it gets.
		node := state.nodes[name]
		node.Public = slices.Clone(node.Public)
		if node.Tunnel != nil {
			tunnel := *node.Tunnel
			node.Tunnel = &tunnel
		}
		nodes = append(nodes, node)
	}
	return nodes
}

// PutNode adds a node, or changes its address, as a bootstrap does for
// the node itself, the only voter, on a state that may hold its row from
// before, as one restored from a backup does. A key given becomes the
// node's: one held before goes with the node's row, which comes back.
func (s *SQLite) PutNode(node Node, actor string) error {
	return s.putNode(node, func(string) bool { return false }, actor, true)
}

// AddNode adds a node that joins, or leaves one at the same address and
// with the same key as it is. It refuses, with ErrConflict, a node of that
// name at another address, and, with ErrNotAdmitted, a node that brings
// neither the key an invitation admitted (see Admit) nor the key the state
// holds for it. An admission replaces the key the state holds for a node
// only if voter says it is no voter, as after the cluster was rebuilt from
// a backup: a voter's key stays. The checks are part of the replicated
// write: a leader that lost its leadership while a join waited cannot move
// a node another leader added meanwhile. The admission is used up. Only the
// leader adds a node, and voter is what its voters are.
func (s *SQLite) AddNode(node Node, voter func(name string) bool, actor string) error {
	return s.putNode(node, voter, actor, false)
}

// ErrNotAdmitted refuses a node that joins without an admission for its
// name and identity key.
var ErrNotAdmitted = errors.New("not admitted")

// AdmissionValid is how long a host has, once it redeemed an invitation,
// to join with the key it named.
const AdmissionValid = time.Hour

// putNode adds node, or changes its address and key if move.
func (s *SQLite) putNode(node Node, voter func(string) bool, actor string, move bool) error {
	if !nodePattern.MatchString(node.Name) {
		return fmt.Errorf("node name %q must be 1-63 letters, digits, dots or hyphens", node.Name)
	}
	if node.Key != "" {
		if err := checkNodeKey(node.Key); err != nil {
			return err
		}
	}
	_, err := s.write(false, func(tx *recorder, current *snapshot, now time.Time) error {
		tx.leaderOnly = true
		existing, found := current.nodes[node.Name]
		admission, admitted := current.admissions[node.Name]
		admitted = admitted && node.Key != "" && admission.Key == node.Key && now.Before(admission.Expires)
		if found && !move && existing.Address != node.Address {
			return fmt.Errorf("%w: node %s is already a member at %s; remove it first, or give the new node another name", ErrConflict, node.Name, existing.Address)
		}
		if !move && !admitted && (!found || node.Key == "" || existing.Key != node.Key) {
			return fmt.Errorf("%w: node %s did not bring the identity key an invitation let in: join with an invitation (murder cluster invite on a node of the cluster)", ErrNotAdmitted, node.Name)
		}
		// An admission is for a node to come: never a voter's, with a key
		// or without, in the state or not. A voter with no key registers
		// its own, presenting it.
		if !move && admitted && voter(node.Name) {
			return fmt.Errorf("%w: node %s is a voter of the cluster: an admission is for a new node; remove it first, or give the new node another name", ErrConflict, node.Name)
		}
		key := existing.Key
		if node.Key != "" {
			key = node.Key
		}
		// Another key in a node's place: only for a node no voter, and
		// then the node goes and comes back, as its key never changes.
		replaced := found && existing.Key != "" && key != existing.Key
		if replaced && voter(node.Name) {
			return fmt.Errorf("%w: node %s is a voter of the cluster with another identity key; remove it first, or give the new node another name", ErrConflict, node.Name)
		}
		if found && existing.Address == node.Address && existing.Key == key && !admitted {
			return errUnchanged
		}
		for _, name := range slices.Sorted(maps.Keys(current.nodes)) {
			other := current.nodes[name]
			if other.Name == node.Name {
				continue
			}
			if other.Address == node.Address {
				return fmt.Errorf("%w: node %s already has address %s", ErrConflict, other.Name, node.Address)
			}
		}
		if replaced {
			// The key goes with the row, which comes back as it was, at
			// the node's address, with its new key.
			kept := existing
			kept.Address = node.Address
			kept.CopiesRefusedUntil = time.Time{}
			if err := rekeyNode(tx, kept, key); err != nil {
				return err
			}
		} else if err := tx.Exec(`INSERT INTO nodes (name, address, created_at, key) VALUES (?, ?, ?, ?)
			ON CONFLICT (name) DO UPDATE SET address = excluded.address, copies_refused_until = NULL, key = excluded.key`,
			node.Name, node.Address, formatTime(now), key); err != nil {
			return err
		}
		if admitted {
			if err := tx.Exec(`DELETE FROM admissions WHERE name = ?`, node.Name); err != nil {
				return err
			}
		}
		// A node of the name taken out before is a voter no more: the one
		// added now is checked by its own key.
		if _, departed := current.departed[node.Name]; departed && !found {
			if err := tx.Exec(`DELETE FROM departed_keys WHERE name = ?`, node.Name); err != nil {
				return err
			}
		}
		action := "node.joined"
		if found {
			action = "node.changed"
		}
		return event(tx, now, actor, action, "", "", node.Name+" at "+node.Address)
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// rekeyNode puts node's row back with key: a node keeps its identity key
// (see identityTriggers), so its row is taken out and put back, with every
// other column as it was, and the tenants that name the node still do.
func rekeyNode(tx *recorder, node Node, key string) error {
	if err := tx.Exec(`DELETE FROM nodes WHERE name = ?`, node.Name); err != nil {
		return err
	}
	optional := func(t time.Time) any {
		if t.IsZero() {
			return nil
		}
		return formatTime(t)
	}
	tunnel := ""
	if node.Tunnel != nil {
		tunnel = node.Tunnel.Address.String() + " " + node.Tunnel.Key + " " + strconv.Itoa(node.Tunnel.Port)
	}
	return tx.Exec(`INSERT INTO nodes (name, address, created_at, failed_at, away_until, copies_refused_until, public, tunnel, key) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		node.Name, node.Address, formatTime(node.CreatedAt), optional(node.FailedAt), optional(node.AwayUntil), optional(node.CopiesRefusedUntil), publicField(node.Public), tunnel, key)
}

// ReplaceNodeKey gives node name the identity key key in place of the one
// the state holds: the way back for a node that lost its key file, which
// keeps its place, its tenants and its data. Only the leader does, as an
// operator asks it, on another node, with the key the node shows; never
// while changes are frozen.
func (s *SQLite) ReplaceNodeKey(name, key, actor string) error {
	if err := checkNodeKey(key); err != nil {
		return err
	}
	_, err := s.write(false, func(tx *recorder, current *snapshot, now time.Time) error {
		tx.leaderOnly = true
		node, found := current.nodes[name]
		switch {
		case !found:
			return fmt.Errorf("node %s: %w", name, ErrNotFound)
		case node.Key == key:
			return errUnchanged
		}
		if err := rekeyNode(tx, node, key); err != nil {
			return err
		}
		return event(tx, now, actor, "node.rekeyed", "", "", name)
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// checkNodeKey refuses what is not an ed25519 public key in base64.
func checkNodeKey(key string) error {
	raw, err := base64.StdEncoding.DecodeString(key)
	if err != nil || len(raw) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: a node's identity key is an ed25519 public key in base64", ErrInvalid)
	}
	return nil
}

// NodeKey is the identity key the state holds for node name, empty for a
// node of a release before keys; ok is false if no node has that name.
func (s *SQLite) NodeKey(name string) (key string, ok bool) {
	node, ok := s.state.Load().nodes[name]
	return node.Key, ok
}

// SetNodeKey registers a node's identity key, once: a node of a release
// before keys registers its own as it starts on one that has them. A key
// the state holds already is not replaced (ErrConflict).
func (s *SQLite) SetNodeKey(name, key, actor string) error {
	if err := checkNodeKey(key); err != nil {
		return err
	}
	_, err := s.write(false, func(tx *recorder, current *snapshot, now time.Time) error {
		tx.leaderOnly = true
		node, found := current.nodes[name]
		switch {
		case !found:
			return fmt.Errorf("node %s: %w", name, ErrNotFound)
		case node.Key == key:
			return errUnchanged
		case node.Key != "":
			return fmt.Errorf("%w: the state holds another identity key for node %s", ErrConflict, name)
		}
		if err := tx.Exec(`UPDATE nodes SET key = ? WHERE name = ? AND key = ''`, key, name); err != nil {
			return err
		}
		return event(tx, now, actor, "node.key-registered", "", "", name)
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// Admit lets a host that brought an invitation join as node name, with
// the identity key key, until expires: only it may fetch the state and be
// added. An admission for the same name replaces the one before; expired
// ones go. A name voter says is a voter is refused, whether the state names
// it or not: a node at work keeps its key. A name the state holds but the
// voters do not, as after a cluster was rebuilt from a backup, may be let
// in again with a new key. Only the leader admits, under its lock on
// changes of the members, and voter is what its voters are.
func (s *SQLite) Admit(name, key string, expires time.Time, voter func(name string) bool, actor string) error {
	if !nodePattern.MatchString(name) {
		return fmt.Errorf("node name %q must be 1-63 letters, digits, dots or hyphens", name)
	}
	if err := checkNodeKey(key); err != nil {
		return err
	}
	_, err := s.write(false, func(tx *recorder, current *snapshot, now time.Time) error {
		tx.leaderOnly = true
		if !expires.After(now) {
			return fmt.Errorf("%w: an admission that expired already", ErrInvalid)
		}
		if voter(name) {
			return fmt.Errorf("%w: a node named %s is in the cluster already: give the new one another name, or remove that one first", ErrConflict, name)
		}
		for _, other := range slices.Sorted(maps.Keys(current.admissions)) {
			if !current.admissions[other].Expires.After(now) {
				if err := tx.Exec(`DELETE FROM admissions WHERE name = ?`, other); err != nil {
					return err
				}
			}
		}
		if err := tx.Exec(`INSERT INTO admissions (name, key, expires_at, actor) VALUES (?, ?, ?, ?)
			ON CONFLICT (name) DO UPDATE SET key = excluded.key, expires_at = excluded.expires_at, actor = excluded.actor`,
			name, key, formatTime(expires), actor); err != nil {
			return err
		}
		return event(tx, now, actor, "node.admitted", "", "", name+" until "+expires.UTC().Format(time.RFC3339))
	})
	return err
}

// Admitted reports whether a host may join as node name with the identity
// key key at now.
func (s *SQLite) Admitted(name, key string, now time.Time) bool {
	admission, ok := s.state.Load().admissions[name]
	return ok && key != "" && admission.Key == key && now.Before(admission.Expires)
}

// Departure is a node taken out of the state, kept with the identity key
// it had while it may still be a voter. Seq tells it from another departure
// of the same name.
type Departure struct {
	Name string
	Key  string
	Seq  int64
}

// Departed lists the nodes taken out of the state whose identity keys the
// state keeps for Raft (see DepartedKey), by name.
func (s *SQLite) Departed() []Departure {
	departed := s.state.Load().departed
	list := make([]Departure, 0, len(departed))
	for _, name := range slices.Sorted(maps.Keys(departed)) {
		list = append(list, departed[name])
	}
	return list
}

// Departure is node name's departure, if it was taken out of the state and
// its key is still kept.
func (s *SQLite) Departure(name string) (Departure, bool) {
	departure, ok := s.state.Load().departed[name]
	return departure, ok
}

// ForgetDeparted drops the key kept for departure, once its node is out of
// the voters: nothing takes it by that key any more. It drops that one
// departure only: a later one of the same name, after the node joined
// again and was taken out again, stays. Only the leader does, which knows
// its voters.
func (s *SQLite) ForgetDeparted(departure Departure, actor string) error {
	_, err := s.write(false, func(tx *recorder, current *snapshot, _ time.Time) error {
		tx.leaderOnly = true
		if current.departed[departure.Name] != departure {
			return errUnchanged
		}
		return tx.Exec(`DELETE FROM departed_keys WHERE name = ? AND key = ? AND seq = ?`, departure.Name, departure.Key, departure.Seq)
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// DepartedKey is the identity key node name had when it was taken out of
// the state, if it was: a removal takes a node out of the state before the
// voters, and until then Raft takes it by this key alone. It is empty for
// a node that had registered none, which is taken by its name until then.
func (s *SQLite) DepartedKey(name string) (string, bool) {
	departure, ok := s.state.Load().departed[name]
	return departure.Key, ok
}

// removable says why node name cannot be taken out of current.
func removable(current *snapshot, name string) error {
	if _, found := current.nodes[name]; !found {
		return fmt.Errorf("node %s: %w", name, ErrNotFound)
	}
	var tenants []string
	for _, tenant := range slices.Sorted(maps.Keys(current.tenants)) {
		if current.tenants[tenant].Node == name {
			tenants = append(tenants, tenant)
		}
	}
	if len(tenants) > 0 {
		return fmt.Errorf("%w: node %s runs tenants %s; purge them first (archived ones count)", ErrInUse, name, strings.Join(tenants, ", "))
	}
	for _, tenant := range slices.Sorted(maps.Keys(current.tenants)) {
		if current.tenants[tenant].MoveTo == name {
			return fmt.Errorf("%w: tenant %s is moving to node %s; wait until it has moved, or the move is undone", ErrInUse, tenant, name)
		}
	}
	return nil
}

// RemoveNode takes a node out of the state, keeping its identity key as
// departed (see DepartedKey) for Raft until the node is out of the voters
// too, which comes next. Only the leader does, and every check of the
// removal is part of this write, before anything changes in Raft.
func (s *SQLite) RemoveNode(name, actor string) error {
	return s.RemoveNodeFenced(name, actor, Fence{})
}

// RemoveNodeFenced is RemoveNode for an operation under the cluster's
// lease (see Fence): refused once the lease is no longer fence's.
func (s *SQLite) RemoveNodeFenced(name, actor string, fence Fence) error {
	_, err := s.write(false, func(tx *recorder, current *snapshot, now time.Time) error {
		tx.leaderOnly = true
		if err := fenced(tx, current, now, fence); err != nil {
			return err
		}
		node, found := current.nodes[name]
		if !found {
			return fmt.Errorf("node %s: %w", name, ErrNotFound)
		}
		if err := removable(current, name); err != nil {
			return err
		}
		// Copies kept there go with it; placement gives those tenants others.
		if err := tx.Exec(`UPDATE tenants SET replica = '', replica_ready = 0 WHERE replica = ?`, name); err != nil {
			return err
		}
		if err := tx.Exec(`UPDATE tenants SET replica_next = '' WHERE replica_next = ?`, name); err != nil {
			return err
		}
		if err := tx.Exec(`DELETE FROM nodes WHERE name = ?`, name); err != nil {
			return err
		}
		// Until it is out of the voters too, Raft takes it by its key: one
		// that has none yet, of a cluster from before keys, by its name, as
		// it was taken until now. Either way it may finish its own removal.
		if err := tx.Exec(`INSERT INTO departed_keys (name, key, seq) VALUES (?, ?, ?) ON CONFLICT (name) DO UPDATE SET key = excluded.key, seq = excluded.seq`, name, node.Key, current.version); err != nil {
			return err
		}
		return event(tx, now, actor, "node.removed", "", "", node.Name+" at "+node.Address)
	})
	return err
}

func (s *SQLite) Frozen() string { return s.state.Load().frozen }

// UpgradeFreeze begins the reason of an upgrade's freeze.
const UpgradeFreeze = "upgrade to "

// RotationFreeze begins the reason of a master key rotation's freeze.
const RotationFreeze = "master key rotation from node "

// Freeze refuses changes from now on, on every node, and says why. A freeze
// for the same reason again is no change: an upgrade that stopped resumes
// under its own freeze. Any other freeze, another upgrade's too, is
// refused: an upgrade takes another one's over only with TakeOverFreeze.
// So is a freeze while an operation holds the cluster's lease (ErrLeased):
// the two exclude each other, so that an upgrade or a rotation never runs
// beside a drain or a reboot.
// Freezes, thaws and notes are written as of the first schema version
// that writes batches, which every release since applies: nodes of two
// releases take them during an upgrade.
func (s *SQLite) Freeze(reason, actor string) error {
	if reason == "" {
		return errors.New("a freeze needs a reason")
	}
	_, err := s.writeAs(firstBatchSchema, false, false, func(tx *recorder, current *snapshot, now time.Time) error {
		switch current.frozen {
		case reason:
			return errUnchanged
		case "":
		default:
			return fmt.Errorf("%w: %s", ErrFrozen, current.frozen)
		}
		if err := leaseRefuses(current, now); err != nil {
			return err
		}
		if err := tx.Exec(`INSERT INTO meta (key, value) VALUES ('frozen', ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value`, reason); err != nil {
			return err
		}
		return event(tx, now, actor, "changes.frozen", "", "", reason)
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// Thaw takes changes again.
func (s *SQLite) Thaw(actor string) error {
	return s.thaw("", actor)
}

// ThawIf takes changes again only if the freeze is the one for reason, as
// someone saw it: one taken meanwhile, a rotation's say, stays, and the
// thaw is refused.
func (s *SQLite) ThawIf(reason, actor string) error {
	if reason == "" {
		return errors.New("a thaw needs the freeze it ends")
	}
	if frozen := s.Frozen(); frozen != "" && frozen != reason {
		return fmt.Errorf("%w: changes are frozen for another reason now: %s", ErrConflict, frozen)
	}
	_, err := s.writeAs(firstBatchSchema, false, false, func(tx *recorder, current *snapshot, now time.Time) error {
		switch current.frozen {
		case "":
			return errUnchanged
		case reason:
		default:
			return fmt.Errorf("%w: changes are frozen for another reason now: %s", ErrConflict, current.frozen)
		}
		if err := tx.Exec(`DELETE FROM meta WHERE key = 'frozen'`); err != nil {
			return err
		}
		return event(tx, now, actor, "changes.thawed", "", "", "")
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// ThawOwn takes changes again only if the freeze is still the one for
// reason: one someone else took meanwhile stays.
func (s *SQLite) ThawOwn(reason, actor string) error {
	return s.thaw(reason, actor)
}

func (s *SQLite) thaw(reason, actor string) error {
	_, err := s.writeAs(firstBatchSchema, false, false, func(tx *recorder, current *snapshot, now time.Time) error {
		if current.frozen == "" || reason != "" && current.frozen != reason {
			return errUnchanged
		}
		if err := tx.Exec(`DELETE FROM meta WHERE key = 'frozen'`); err != nil {
			return err
		}
		return event(tx, now, actor, "changes.thawed", "", "", "")
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// TakeOverFreeze puts the upgrade freeze reason in place of the upgrade
// freeze from, and only of that one: an upgrade resumes, or takes over one
// that stopped, under a freeze of its own, and one that took the freeze
// meanwhile keeps it. Both must be upgrade freezes.
func (s *SQLite) TakeOverFreeze(from, reason, actor string) error {
	if !strings.HasPrefix(from, UpgradeFreeze) || !strings.HasPrefix(reason, UpgradeFreeze) {
		return errors.New("only an upgrade takes over an upgrade's freeze")
	}
	_, err := s.writeAs(firstBatchSchema, false, false, func(tx *recorder, current *snapshot, now time.Time) error {
		switch current.frozen {
		case reason:
			return errUnchanged
		case from:
		case "":
			return fmt.Errorf("%w: changes are no longer frozen for %q", ErrConflict, from)
		default:
			return fmt.Errorf("%w: %s", ErrFrozen, current.frozen)
		}
		if err := tx.Exec(`UPDATE meta SET value = ? WHERE key = 'frozen'`, reason); err != nil {
			return err
		}
		return event(tx, now, actor, "changes.frozen", "", "", reason+" (took over from "+from+")")
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}

// Note records an event that changes nothing else, frozen or not, such as
// a binary installed during an upgrade.
func (s *SQLite) Note(action, detail, actor string) error {
	_, err := s.writeAs(firstBatchSchema, false, false, func(tx *recorder, _ *snapshot, now time.Time) error {
		return event(tx, now, actor, action, "", "", detail)
	})
	return err
}

// NoteTenant is Note of a tenant's, there or gone, so its events show it:
// as the deletion of a purged tenant's backups.
func (s *SQLite) NoteTenant(tenant, action, detail, actor string) error {
	_, err := s.writeAs(firstBatchSchema, false, false, func(tx *recorder, _ *snapshot, now time.Time) error {
		return event(tx, now, actor, action, tenant, "", detail)
	})
	return err
}

func (s *SQLite) StartMove(name, target, actor string) (Record, error) {
	return s.StartMoveFenced(name, target, actor, Fence{})
}

// StartMoveFenced is StartMove for an operation under the cluster's lease
// (see Fence): refused once the lease is no longer fence's, and for a
// tenant that no longer runs on fence.From, where the operation planned
// it: failed over meanwhile, say, which wins over the plan.
func (s *SQLite) StartMoveFenced(name, target, actor string, fence Fence) (Record, error) {
	next, err := s.write(true, func(tx *recorder, current *snapshot, now time.Time) error {
		record, ok := current.tenants[name]
		if err := fenced(tx, current, now, fence); err != nil {
			return err
		}
		switch {
		case !ok:
			return fmt.Errorf("tenant %s: %w", name, ErrNotFound)
		case fence.From != "" && record.Node != fence.From:
			return fmt.Errorf("%w: tenant %s runs on node %s now, not on node %s where the operation planned it: the cluster changed under the plan (a failover, say), so the operation stops here", ErrConflict, name, record.Node, fence.From)
		case record.Node != current.node:
			return fmt.Errorf("%w: tenant %s runs on node %s: move it from there", ErrConflict, name, record.Node)
		case record.MoveTo != "":
			return fmt.Errorf("%w: tenant %s is already moving to node %s", ErrConflict, name, record.MoveTo)
		case target == record.Node:
			return fmt.Errorf("%w: tenant %s runs on node %s already", ErrConflict, name, target)
		}
		if node, member := current.nodes[target]; !member {
			return fmt.Errorf("node %s: %w", target, ErrNotFound)
		} else if node.Failed() {
			return fmt.Errorf("%w: node %s failed and has not answered since", ErrConflict, target)
		}
		// A move onto the replica's node writes over its copy: it is not
		// whole again until replication says so. A copy moving elsewhere
		// stops: the move settles where the tenant and its copy are.
		if err := tx.Exec(`UPDATE tenants SET move_to = ?, replica_ready = CASE WHEN replica = ? THEN 0 ELSE replica_ready END, replica_next = '', updated_at = ? WHERE name = ?`, target, target, formatTime(now), name); err != nil {
			return err
		}
		return event(tx, now, actor, "tenant.moving", name, record.App, record.Node+" → "+target)
	})
	if err != nil {
		return Record{}, err
	}
	return next.tenants[name].clone(), nil
}

func (s *SQLite) HoldMove(name string) error {
	_, err := s.write(true, func(tx *recorder, current *snapshot, _ time.Time) error {
		record, ok := current.tenants[name]
		if !ok || record.MoveTo == "" {
			return fmt.Errorf("tenant %s is not moving: %w", name, ErrConflict)
		}
		if err := targetMember(current, record); err != nil {
			return err
		}
		return tx.Exec(`UPDATE tenants SET move_held = 1 WHERE name = ?`, name)
	})
	return err
}

func (s *SQLite) FinishMove(name, actor string) (Record, error) {
	return s.FinishMoveFenced(name, actor, Fence{})
}

// FinishMoveFenced is FinishMove for an operation under the cluster's
// lease (see Fence): refused once the lease is no longer fence's, so a
// slow move whose operation lost the lease does not hand its tenant over;
// the move is then undone, as any that fails before the handover, and the
// tenant runs on its node again. A move a failover cancelled (its target
// failed) or overtook (its tenant runs from its copy now) is refused too,
// lease or not.
func (s *SQLite) FinishMoveFenced(name, actor string, fence Fence) (Record, error) {
	next, err := s.write(true, func(tx *recorder, current *snapshot, now time.Time) error {
		record, ok := current.tenants[name]
		if err := fenced(tx, current, now, fence); err != nil {
			return err
		}
		if !ok || record.MoveTo == "" {
			return fmt.Errorf("tenant %s is not moving (a failover of its node or its target cancels a move): %w", name, ErrConflict)
		}
		if fence.From != "" && record.Node != fence.From {
			return fmt.Errorf("%w: tenant %s runs on node %s now, not on node %s, which was moving it", ErrConflict, name, record.Node, fence.From)
		}
		if err := targetMember(current, record); err != nil {
			return err
		}
		// A tenant moved onto its replica's node needs another replica.
		if err := tx.Exec(`UPDATE tenants SET node = move_to, move_to = '', replica = CASE WHEN replica = move_to THEN '' ELSE replica END, replica_ready = 0, replica_next = '', generation = generation + 1, updated_at = ? WHERE name = ?`, formatTime(now), name); err != nil {
			return err
		}
		return event(tx, now, actor, "tenant.moved", name, record.App, record.Node+" → "+record.MoveTo)
	})
	if err != nil {
		return Record{}, err
	}
	return next.tenants[name].clone(), nil
}

// targetMember refuses to hand a tenant to a node that left the cluster:
// nothing could run it or move it back.
func targetMember(current *snapshot, record Record) error {
	node, member := current.nodes[record.MoveTo]
	if !member {
		return fmt.Errorf("%w: node %s, which tenant %s was moving to, left the cluster", ErrConflict, record.MoveTo, record.Spec.Name)
	}
	// Handed to a failed node, the tenant would serve nowhere: the move
	// is undone, its node keeping the data.
	if node.Failed() {
		return fmt.Errorf("%w: node %s, which tenant %s was moving to, failed", ErrConflict, record.MoveTo, record.Spec.Name)
	}
	return nil
}

// moveSchema is the schema version that added moves. Cancelling a move and
// serving a moved tenant go on while changes are frozen, so that a move
// under way ends; their batches are marked as of this version, which every
// node that can be part of a move applies, during an upgrade too.
const moveSchema = 7

func (s *SQLite) CancelMove(name, actor string) (bool, error) {
	_, err := s.writeAs(moveSchema, false, true, func(tx *recorder, current *snapshot, now time.Time) error {
		record, ok := current.tenants[name]
		if !ok || record.MoveTo == "" {
			return errUnchanged
		}
		if err := tx.Exec(`UPDATE tenants SET move_to = '', move_held = 0, updated_at = ? WHERE name = ?`, formatTime(now), name); err != nil {
			return err
		}
		return event(tx, now, actor, "tenant.move-cancelled", name, record.App, "stays on "+record.Node)
	})
	if errors.Is(err, errUnchanged) {
		return false, nil
	}
	return err == nil, err
}

func (s *SQLite) ReleaseHold(name string) error {
	_, err := s.writeAs(moveSchema, false, true, func(tx *recorder, current *snapshot, _ time.Time) error {
		if record, ok := current.tenants[name]; !ok || !record.MoveHeld {
			return errUnchanged
		}
		return tx.Exec(`UPDATE tenants SET move_held = 0 WHERE name = ?`, name)
	})
	if errors.Is(err, errUnchanged) {
		return nil
	}
	return err
}
