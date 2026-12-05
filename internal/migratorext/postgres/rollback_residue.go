package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/servercode"
	"ptah.run/internal/sqlident"
)

// rollbackResidue puts back on PostgreSQL what the rollback of a body's
// transaction leaves: the value of each sequence, which nextval and setval
// change outside any transaction, and on the session the statements the body
// named with PREPARE and the session-level advisory locks it took.
//
// Without it a replay that runs the body again starts from the first
// attempt's leftovers. A row the first attempt inserted takes the next serial
// value the second time, so a later foreign key to the first value fails, and
// a PREPARE of the same name fails with SQLSTATE 42P05.
//
// What the body removed from the session, such as a statement it deallocated
// or a lock it released, is not given back. A lock the session held before
// the body ran stays held, however many times the body took it again.
type rollbackResidue struct{}

// Capture implements [migratorext.RollbackResidue].
func (rollbackResidue) Capture(ctx context.Context, session migratorext.Queryer, scope migratorext.ResidueScope) (func(context.Context) error, error) {
	reader, err := newResidueReader(session, scope)
	if err != nil {
		return nil, err
	}
	before, err := reader.read(ctx)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) error {
		return before.restore(ctx, reader)
	}, nil
}

// sessionResidue is what a rollback would not undo, read at one moment.
type sessionResidue struct {
	sequences []sequenceRef
	values    map[int64]sequenceValue
	prepared  []string
	locks     []advisoryLock
}

// sequenceRef names a sequence the session can read and set. Cached reports a
// sequence that hands a session more than one value at a time (CACHE above
// 1).
type sequenceRef struct {
	OID    int64  `json:"oid"`
	Name   string `json:"name"`
	Cached bool   `json:"cached"`
}

// sequenceValue is a sequence's state as setval takes it back: Last and
// Called as the server records them, and, for a cached sequence the session
// has called, the value the session took last, its currval, in Taken.
//
// The server records the end of the block of values it handed the session,
// and the session hands out the rest of the block from memory. Taking one of
// them changes nothing the server records, and a rollback does not give it
// back, so for such a sequence the session's value is the one put back.
type sequenceValue struct {
	OID    int64 `json:"oid"`
	Last   int64 `json:"last"`
	Called bool  `json:"called"`
	Taken  int64 `json:"-"`
	// HasTaken reports that Taken holds the session's currval.
	HasTaken bool `json:"-"`
}

// setBack is the value and the is_called flag that setval takes v back with,
// so that the session's next value is the one it was before.
func (v sequenceValue) setBack() (int64, bool) {
	if v.HasTaken {
		return v.Taken, true
	}
	return v.Last, v.Called
}

// readSequence is a sequence as [residueQuery] reads it. Last is nil where
// the server reports no value: a sequence nothing has called, on a server
// before PostgreSQL 18.
type readSequence struct {
	sequenceRef
	Last   *int64 `json:"last"`
	Called bool   `json:"called"`
}

// advisoryLock is a session-level advisory lock, read back into the keys it
// was taken with.
//
// pg_locks shows a lock taken by one bigint key as objsubid 1, with the key's
// high half in classid and its low half in objid, and a lock taken by two
// integer keys as objsubid 2, with the keys in classid and objid. Both columns
// are oids, so [residueQuery] folds a negative integer key, which reads as its
// unsigned 32-bit value, back.
type advisoryLock struct {
	// Pair reports a lock taken by two integer keys, First and Second, rather
	// than by the one bigint Key.
	Pair   bool  `json:"pair"`
	Key    int64 `json:"key"`
	First  int64 `json:"first"`
	Second int64 `json:"second"`
	Shared bool  `json:"shared"`
}

// residueReader reads the residue of one session in one scope.
type residueReader struct {
	session migratorext.Queryer
	// query is [residueQuery] for the session's server, and schemas and every
	// are its arguments.
	query   string
	schemas string
	every   bool
}

// newResidueReader is the reader of session in scope.
func newResidueReader(session migratorext.Queryer, scope migratorext.ResidueScope) (residueReader, error) {
	schemas, err := json.Marshal(append(make([]string, 0, len(scope.Schemas)), scope.Schemas...))
	if err != nil {
		return residueReader{}, err
	}
	values := sequenceValuesBefore18
	if readsSequenceData(scope.ServerVersion) {
		values = sequenceValuesSince18
	}
	return residueReader{
		session: session,
		query:   strings.Replace(residueQuery, "{{values}}", values, 1),
		schemas: string(schemas),
		every:   len(scope.Schemas) == 0,
	}, nil
}

// readsSequenceData reports whether banner, the server's version(), names
// PostgreSQL 18 or later, which has pg_get_sequence_data. A banner it cannot
// read takes the reads every version has.
func readsSequenceData(banner string) bool {
	rest, ok := strings.CutPrefix(banner, "PostgreSQL ")
	if !ok {
		return false
	}
	major, err := strconv.Atoi(rest[:len(rest)-len(strings.TrimLeft(rest, "0123456789"))])
	return err == nil && major >= 18
}

// residueQuery reads the residue of the session in one statement, so that a
// replay pays one round trip for it before each file it may run twice: the
// sequences of the replay's scope with their values, the statements the session
// named with PREPARE, and its advisory locks. {{values}} is the source of a
// sequence's value for the server; see [sequenceValuesSince18] and
// [sequenceValuesBefore18].
//
// $1 is a JSON array of the schemas the replay owns, and $2 is true where it
// owns every schema. Another session may advance a sequence outside the
// scope, and putting that sequence back would hand the other session's values
// out twice. The session's own temporary sequences are the replay's whatever
// the scope. Another session's temporary sequence cannot be read, so it is
// left out, and so is a sequence in a schema the session has no USAGE on:
// reading it by name fails with SQLSTATE 42501, and the session's statements
// cannot name it either. A sequence an extension owns, such as the run id
// sequence of pg_cron, is the extension's, whose own sessions advance it.
//
// The sequences are chosen in a subquery that OFFSET 0 keeps from being
// merged into the one that reads their values, so that no value is read for
// a relation the conditions leave out: on PostgreSQL 13,
// pg_sequence_last_value fails with SQLSTATE 42501 on a sequence the session
// may not read, where PostgreSQL 19 answers NULL. The privileges are asked with has_table_privilege,
// which answers for any relation; has_sequence_privilege fails on a relation
// that is not a sequence, such as a TOAST table: "pg_toast_18064" is not a
// sequence (SQLSTATE 42809).
//
// The statements named with PREPARE are listed without the driver's own, which
// are not from SQL and stay. A transaction-level advisory lock is gone once the
// transaction ends, so after a rollback every one left is the session's; see
// [advisoryLock] for how its keys are read.
const residueQuery = `SELECT pg_catalog.json_build_object(
  'sequences', COALESCE((
    SELECT pg_catalog.json_agg(pg_catalog.json_build_object(
      'oid', o.oid::pg_catalog.int8, 'name', o.name, 'cached', o.cached,
      'last', v.last_value, 'called', v.is_called
    ) ORDER BY o.oid)
    FROM (
      SELECT c.oid, pg_catalog.format('%I.%I', n.nspname, c.relname) AS name, q.seqcache > 1 AS cached
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
      JOIN pg_catalog.pg_sequence q ON q.seqrelid = c.oid
      WHERE c.relkind = 'S'
        AND (c.relpersistence <> 't' OR n.oid = pg_catalog.pg_my_temp_schema())
        AND ($2::pg_catalog.bool OR n.oid = pg_catalog.pg_my_temp_schema()
          OR n.nspname IN (SELECT pg_catalog.json_array_elements_text($1::pg_catalog.text::pg_catalog.json)))
        AND NOT EXISTS (SELECT FROM pg_catalog.pg_depend d
          WHERE d.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND d.objid = c.oid AND d.deptype = 'e')
        AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
        AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
        AND pg_catalog.has_table_privilege(c.oid, 'UPDATE')
      OFFSET 0
    ) AS o
    CROSS JOIN LATERAL {{values}} AS v), '[]'::pg_catalog.json),
  'prepared', COALESCE((
    SELECT pg_catalog.json_agg(p.name ORDER BY p.name)
    FROM pg_catalog.pg_prepared_statements p
    WHERE p.from_sql), '[]'::pg_catalog.json),
  'locks', COALESCE((
    SELECT pg_catalog.json_agg(pg_catalog.json_build_object(
      'pair', l.objsubid = 2,
      'key', (l.classid::pg_catalog.int8 << 32) | l.objid::pg_catalog.int8,
      'first', CASE WHEN l.classid::pg_catalog.int8 > 2147483647
        THEN l.classid::pg_catalog.int8 - 4294967296 ELSE l.classid::pg_catalog.int8 END,
      'second', CASE WHEN l.objid::pg_catalog.int8 > 2147483647
        THEN l.objid::pg_catalog.int8 - 4294967296 ELSE l.objid::pg_catalog.int8 END,
      'shared', l.mode = 'ShareLock'
    ) ORDER BY l.classid, l.objid, l.objsubid, l.mode)
    FROM pg_catalog.pg_locks l
    WHERE l.locktype = 'advisory' AND l.granted AND l.pid = pg_catalog.pg_backend_pid()), '[]'::pg_catalog.json)
)::pg_catalog.text`

// sequenceValuesSince18 reads a sequence's value and whether it was called
// with pg_get_sequence_data, which PostgreSQL 18 added and which answers for
// a sequence nothing has called too.
const sequenceValuesSince18 = `pg_catalog.pg_get_sequence_data(o.oid::pg_catalog.regclass)`

// sequenceValuesBefore18 reads a sequence's value with pg_sequence_last_value,
// which answers no value for a sequence nothing has called. Such a sequence's
// value is read by its name afterwards ([residueReader.readUncalled]),
// because setval needs it back: it is not the start value after `RESTART WITH
// 100`.
const sequenceValuesBefore18 = `(SELECT r.last_value, r.last_value IS NOT NULL AS is_called
      FROM (SELECT pg_catalog.pg_sequence_last_value(o.oid::pg_catalog.regclass) AS last_value) AS r)`

// sequenceReadBatch bounds how many sequences one statement reads by name.
const sequenceReadBatch = 200

// read reads the residue of the session: one statement, one more for each
// [sequenceReadBatch] sequences nothing has called on a server before
// PostgreSQL 18, and one for each cached sequence ([residueReader.readTaken]).
func (r residueReader) read(ctx context.Context) (sessionResidue, error) {
	var answer struct {
		Sequences []readSequence `json:"sequences"`
		Prepared  []string       `json:"prepared"`
		Locks     []advisoryLock `json:"locks"`
	}
	if err := readJSON(ctx, r.session, r.query, &answer, r.schemas, r.every); err != nil {
		return sessionResidue{}, fmt.Errorf("read the session's sequences, prepared statements and advisory locks: %w", err)
	}
	residue := sessionResidue{
		sequences: make([]sequenceRef, 0, len(answer.Sequences)),
		values:    make(map[int64]sequenceValue, len(answer.Sequences)),
		prepared:  answer.Prepared,
		locks:     answer.Locks,
	}
	var uncalled []sequenceRef
	for _, sequence := range answer.Sequences {
		residue.sequences = append(residue.sequences, sequence.sequenceRef)
		if sequence.Last == nil {
			uncalled = append(uncalled, sequence.sequenceRef)
			continue
		}
		residue.values[sequence.OID] = sequenceValue{OID: sequence.OID, Last: *sequence.Last, Called: sequence.Called}
	}
	if err := r.readUncalled(ctx, uncalled, residue.values); err != nil {
		return sessionResidue{}, err
	}
	if err := r.readTaken(ctx, residue.sequences, residue.values); err != nil {
		return sessionResidue{}, err
	}
	return residue, nil
}

// undefinedCurrval is the SQLSTATE currval answers for a sequence the session
// has not called: object_not_in_prerequisite_state.
const undefinedCurrval = "55000"

// readTaken reads the currval of each cached sequence of sequences that the
// server records as called, one statement each, into values. A sequence the
// session has not called keeps no Taken. The capture and the restore run
// outside a transaction, so a refused currval ends nothing.
//
// A sequence that caches one value at a time gives the session nothing the
// server does not record, and needs no read.
func (r residueReader) readTaken(ctx context.Context, sequences []sequenceRef, values map[int64]sequenceValue) error {
	for _, sequence := range sequences {
		value := values[sequence.OID]
		if !sequence.Cached || !value.Called {
			continue
		}
		err := r.session.QueryRowContext(ctx, sqlutil.Rebind(platform.Postgres,
			"SELECT pg_catalog.currval(?::pg_catalog.int8::pg_catalog.oid::pg_catalog.regclass)"),
			sequence.OID,
		).Scan(&value.Taken)
		if state, _ := servercode.Read(err); state == undefinedCurrval {
			continue
		}
		if err != nil {
			return fmt.Errorf("read the session's value of sequence %s: %w", sequence.Name, err)
		}
		value.HasTaken = true
		values[sequence.OID] = value
	}
	return nil
}

// readUncalled reads last_value and is_called of each of sequences into
// values, a batch of them in one statement.
func (r residueReader) readUncalled(ctx context.Context, sequences []sequenceRef, values map[int64]sequenceValue) error {
	for batch := range slices.Chunk(sequences, sequenceReadBatch) {
		reads := make([]string, 0, len(batch))
		for _, sequence := range batch {
			reads = append(reads, fmt.Sprintf(
				"SELECT %d::pg_catalog.int8 AS seq, last_value, is_called FROM %s", sequence.OID, sequence.Name))
		}
		query := `SELECT COALESCE(pg_catalog.json_agg(pg_catalog.json_build_object(
  'oid', s.seq, 'last', s.last_value, 'called', s.is_called)), '[]')
FROM (` + strings.Join(reads, "\nUNION ALL\n") + `) s`
		var read []sequenceValue
		if err := readJSON(ctx, r.session, query, &read); err != nil {
			return fmt.Errorf("read the session's sequence values: %w", err)
		}
		for _, value := range read {
			values[value.OID] = value
		}
	}
	return nil
}

// readJSON scans the one JSON value query answers, given args, into target.
func readJSON(ctx context.Context, session migratorext.Queryer, query string, target any, args ...any) error {
	var document string
	if err := session.QueryRowContext(ctx, query, args...).Scan(&document); err != nil {
		return err
	}
	return json.Unmarshal([]byte(document), target)
}

// restore puts the session back to r: each sequence whose value changed is
// set back, and each prepared statement and advisory lock the session holds
// and r did not is dropped.
func (r sessionResidue) restore(ctx context.Context, reader residueReader) error {
	session := reader.session
	now, err := reader.read(ctx)
	if err != nil {
		return err
	}
	for _, sequence := range r.sequences {
		before, current := r.values[sequence.OID], now.values[sequence.OID]
		if before == current {
			continue
		}
		last, called := before.setBack()
		if _, err := session.ExecContext(ctx, sqlutil.Rebind(platform.Postgres,
			"SELECT pg_catalog.setval(?::pg_catalog.int8::pg_catalog.oid::pg_catalog.regclass, ?, ?)"),
			sequence.OID, last, called,
		); err != nil {
			return fmt.Errorf("set sequence %s back to %d: %w", sequence.Name, last, err)
		}
	}
	for _, name := range now.prepared {
		if slices.Contains(r.prepared, name) {
			continue
		}
		if _, err := session.ExecContext(ctx, "DEALLOCATE "+sqlident.Quote(platform.Postgres, name)); err != nil {
			return fmt.Errorf("deallocate prepared statement %q: %w", name, err)
		}
	}
	for _, lock := range now.locks {
		if slices.Contains(r.locks, lock) {
			continue
		}
		if err := lock.release(ctx, session); err != nil {
			return err
		}
	}
	return nil
}

// release unlocks l until the session no longer holds it: a session-level
// advisory lock taken twice is held until it is released twice.
func (l advisoryLock) release(ctx context.Context, session migratorext.Queryer) error {
	query, args := l.unlock()
	for {
		var released bool
		if err := session.QueryRowContext(ctx, sqlutil.Rebind(platform.Postgres, query), args...).Scan(&released); err != nil {
			return fmt.Errorf("release advisory lock %s: %w", l, err)
		}
		if !released {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(fmt.Errorf("release advisory lock %s", l), err)
		}
	}
}

// unlock is the statement that releases l once, and its arguments.
func (l advisoryLock) unlock() (string, []any) {
	function := "pg_catalog.pg_advisory_unlock"
	if l.Shared {
		function = "pg_catalog.pg_advisory_unlock_shared"
	}
	if l.Pair {
		return "SELECT " + function + "(?::pg_catalog.int4, ?::pg_catalog.int4)", []any{l.First, l.Second}
	}
	return "SELECT " + function + "(?::pg_catalog.int8)", []any{l.Key}
}

// String names l as the arguments it was taken with.
func (l advisoryLock) String() string {
	_, args := l.unlock()
	parts := make([]string, 0, len(args))
	for _, arg := range args {
		parts = append(parts, fmt.Sprint(arg))
	}
	return "(" + strings.Join(parts, ", ") + ")"
}
