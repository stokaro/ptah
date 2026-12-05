package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/migratorext"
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
	sequences, err := listSequences(ctx, session, scope)
	if err != nil {
		return nil, err
	}
	before, err := readSessionResidue(ctx, session, sequences)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) error {
		return before.restore(ctx, session)
	}, nil
}

// sessionResidue is what a rollback would not undo, read at one moment.
type sessionResidue struct {
	sequences []sequenceRef
	values    map[int64]sequenceValue
	prepared  []string
	locks     []advisoryLock
}

// sequenceRef names a sequence the session can read and set.
type sequenceRef struct {
	OID  int64  `json:"oid"`
	Name string `json:"name"`
}

// sequenceValue is a sequence's state as setval takes it back.
type sequenceValue struct {
	OID    int64 `json:"oid"`
	Last   int64 `json:"last"`
	Called bool  `json:"called"`
}

// advisoryLock is a session-level advisory lock, read back into the keys it
// was taken with; see [locksQuery].
type advisoryLock struct {
	// Pair reports a lock taken by two integer keys, First and Second, rather
	// than by the one bigint Key.
	Pair   bool  `json:"pair"`
	Key    int64 `json:"key"`
	First  int64 `json:"first"`
	Second int64 `json:"second"`
	Shared bool  `json:"shared"`
}

// sequencesQuery lists the sequences of the replay's scope that the session
// can both read and set, named as a statement names them. $1 is a JSON array
// of the schemas the replay owns, and $2 is true where it owns every schema.
// Another session may advance a sequence outside the scope, and putting that
// sequence back would hand the other session's values out twice.
//
// The session's own temporary sequences are the replay's whatever the scope.
// Another session's temporary sequence cannot be read, so it is left out, and
// so is a sequence in a schema the session has no USAGE on: reading it by
// name fails with SQLSTATE 42501, and the session's statements cannot name it
// either. A sequence an extension owns, such as the run id sequence of
// pg_cron, is the extension's, whose own sessions advance it.
//
// The privileges are asked with has_table_privilege, which answers for any
// relation. The server may evaluate the condition before the relkind filter,
// and has_sequence_privilege fails on a relation that is not a sequence, such
// as a TOAST table: "pg_toast_18064" is not a sequence (SQLSTATE 42809).
const sequencesQuery = `SELECT COALESCE(pg_catalog.json_agg(pg_catalog.json_build_object(
  'oid', c.oid::pg_catalog.int8,
  'name', pg_catalog.format('%I.%I', n.nspname, c.relname)
) ORDER BY c.oid), '[]')
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind = 'S'
  AND (c.relpersistence <> 't' OR n.oid = pg_catalog.pg_my_temp_schema())
  AND ($2::pg_catalog.bool OR n.oid = pg_catalog.pg_my_temp_schema()
    OR n.nspname IN (SELECT pg_catalog.json_array_elements_text($1::pg_catalog.text::pg_catalog.json)))
  AND NOT EXISTS (SELECT FROM pg_catalog.pg_depend d
    WHERE d.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND d.objid = c.oid AND d.deptype = 'e')
  AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
  AND pg_catalog.has_table_privilege(c.oid, 'SELECT')
  AND pg_catalog.has_table_privilege(c.oid, 'UPDATE')`

// preparedQuery lists the statements the session named with PREPARE. The
// driver's own prepared statements are not from SQL, and stay.
const preparedQuery = `SELECT COALESCE(pg_catalog.json_agg(p.name ORDER BY p.name), '[]')
FROM pg_catalog.pg_prepared_statements p
WHERE p.from_sql`

// locksQuery lists the advisory locks the session holds, with the keys each
// was taken with. A transaction-level lock is gone once the transaction ends,
// so after a rollback every one left is the session's.
//
// pg_locks shows a lock taken by one bigint key as objsubid 1, with the key's
// high half in classid and its low half in objid, and a lock taken by two
// integer keys as objsubid 2, with the keys in classid and objid. Both columns
// are oids, so a negative integer key reads as its unsigned 32-bit value and
// is folded back here.
const locksQuery = `SELECT COALESCE(pg_catalog.json_agg(pg_catalog.json_build_object(
  'pair', l.objsubid = 2,
  'key', (l.classid::pg_catalog.int8 << 32) | l.objid::pg_catalog.int8,
  'first', CASE WHEN l.classid::pg_catalog.int8 > 2147483647
    THEN l.classid::pg_catalog.int8 - 4294967296 ELSE l.classid::pg_catalog.int8 END,
  'second', CASE WHEN l.objid::pg_catalog.int8 > 2147483647
    THEN l.objid::pg_catalog.int8 - 4294967296 ELSE l.objid::pg_catalog.int8 END,
  'shared', l.mode = 'ShareLock'
) ORDER BY l.classid, l.objid, l.objsubid, l.mode), '[]')
FROM pg_catalog.pg_locks l
WHERE l.locktype = 'advisory' AND l.granted AND l.pid = pg_catalog.pg_backend_pid()`

// sequenceReadBatch bounds how many sequences one statement reads.
const sequenceReadBatch = 200

// listSequences lists the sequences of scope; see [sequencesQuery].
func listSequences(ctx context.Context, session migratorext.Queryer, scope migratorext.ResidueScope) ([]sequenceRef, error) {
	schemas, err := json.Marshal(append(make([]string, 0, len(scope.Schemas)), scope.Schemas...))
	if err != nil {
		return nil, err
	}
	var sequences []sequenceRef
	if err := readJSON(ctx, session, sequencesQuery, &sequences,
		string(schemas), len(scope.Schemas) == 0); err != nil {
		return nil, fmt.Errorf("read the session's sequences: %w", err)
	}
	return sequences, nil
}

// readSessionResidue reads the session's residue, with the values of
// sequences.
func readSessionResidue(ctx context.Context, session migratorext.Queryer, sequences []sequenceRef) (sessionResidue, error) {
	residue := sessionResidue{sequences: sequences}
	values, err := readSequenceValues(ctx, session, residue.sequences)
	if err != nil {
		return sessionResidue{}, err
	}
	residue.values = values
	if err := readJSON(ctx, session, preparedQuery, &residue.prepared); err != nil {
		return sessionResidue{}, fmt.Errorf("read the session's prepared statements: %w", err)
	}
	if err := readJSON(ctx, session, locksQuery, &residue.locks); err != nil {
		return sessionResidue{}, fmt.Errorf("read the session's advisory locks: %w", err)
	}
	return residue, nil
}

// readSequenceValues reads last_value and is_called of each sequence, a batch
// of them in one statement. pg_sequences answers no value for a sequence
// nothing has called, so it cannot tell `RESTART WITH 100` from a new
// sequence, and setval needs that value back.
func readSequenceValues(ctx context.Context, session migratorext.Queryer, sequences []sequenceRef) (map[int64]sequenceValue, error) {
	values := make(map[int64]sequenceValue, len(sequences))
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
		if err := readJSON(ctx, session, query, &read); err != nil {
			return nil, fmt.Errorf("read the session's sequence values: %w", err)
		}
		for _, value := range read {
			values[value.OID] = value
		}
	}
	return values, nil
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
func (r sessionResidue) restore(ctx context.Context, session migratorext.Queryer) error {
	now, err := readSessionResidue(ctx, session, r.sequences)
	if err != nil {
		return err
	}
	for _, sequence := range r.sequences {
		before, current := r.values[sequence.OID], now.values[sequence.OID]
		if before == current {
			continue
		}
		if _, err := session.ExecContext(ctx, sqlutil.Rebind(platform.Postgres,
			"SELECT pg_catalog.setval(?::pg_catalog.int8::pg_catalog.oid::pg_catalog.regclass, ?, ?)"),
			sequence.OID, before.Last, before.Called,
		); err != nil {
			return fmt.Errorf("set sequence %s back to %d: %w", sequence.Name, before.Last, err)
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
