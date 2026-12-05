package postgres_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/core/dataext"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/postgres"
)

// sessionAnswers is what a session reads as at one moment, each list as the
// JSON the residue's read answers: sequences, prepared and locks in the one
// statement that reads the session, and values when the sequences nothing has
// called are read by name.
type sessionAnswers struct {
	sequences, values, prepared, locks string
	// currval is what currval of a cached sequence answers: its value, or
	// the server's refusal for a sequence the session has not called.
	currval any
}

// residueSession is a PostgreSQL session that answers the reads of the rollback
// residue from before until moved is set and from after once it is, and that
// records every statement sent to it.
type residueSession struct {
	migratorext.Queryer
	before, after sessionAnswers
	moved         bool
	// held is how many more unlocks of a lock the session still holds.
	held     int
	failRead string
	failExec string
	sent     []sentStatement
	// read are the queries the session answered, in order.
	read []sentStatement
}

// sentStatement is a statement the session was sent, with its arguments.
type sentStatement struct {
	SQL  string
	Args []any
}

type answerRow struct {
	value any
	err   error
}

func (r answerRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	switch target := dest[0].(type) {
	case *string:
		value, ok := r.value.(string)
		if !ok {
			return fmt.Errorf("unexpected answer %T for a string", r.value)
		}
		*target = value
	case *bool:
		value, ok := r.value.(bool)
		if !ok {
			return fmt.Errorf("unexpected answer %T for a bool", r.value)
		}
		*target = value
	case *int64:
		value, ok := r.value.(int64)
		if !ok {
			return fmt.Errorf("unexpected answer %T for an int64", r.value)
		}
		*target = value
	default:
		return fmt.Errorf("unexpected scan target %T", dest[0])
	}
	return nil
}

func (r answerRow) Err() error { return r.err }

func (s *residueSession) QueryRowContext(_ context.Context, query string, args ...any) dataext.Row {
	answers := s.before
	if s.moved {
		answers = s.after
	}
	s.read = append(s.read, sentStatement{SQL: query, Args: args})
	if s.failRead != "" && strings.Contains(query, s.failRead) {
		return answerRow{err: errors.New("permission denied")}
	}
	switch {
	case strings.Contains(query, "pg_advisory_unlock"):
		s.sent = append(s.sent, sentStatement{SQL: query, Args: args})
		released := s.held > 0
		s.held--
		return answerRow{value: released}
	case strings.Contains(query, "'sequences'"):
		return answerRow{value: fmt.Sprintf(`{"sequences": %s, "prepared": %s, "locks": %s}`,
			answers.sequences, answers.prepared, answers.locks)}
	case strings.Contains(query, "AS seq,"):
		return answerRow{value: answers.values}
	case strings.Contains(query, "pg_catalog.currval("):
		if refusal, ok := answers.currval.(error); ok {
			return answerRow{err: refusal}
		}
		return answerRow{value: answers.currval}
	}
	return answerRow{err: fmt.Errorf("unexpected query %q", query)}
}

type sentResult struct{}

func (sentResult) LastInsertId() (int64, error) { return 0, nil }
func (sentResult) RowsAffected() (int64, error) { return 0, nil }

func (s *residueSession) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	s.sent = append(s.sent, sentStatement{SQL: query, Args: args})
	if s.failExec != "" && strings.Contains(query, s.failExec) {
		return nil, errors.New("must be owner of sequence")
	}
	return sentResult{}, nil
}

// A session holding one sequence that nothing has called, the statement
// "keep" and the lock on key 7: the state of a replay session before the body
// a server refuses inside its transaction. A server before PostgreSQL 18 reads
// no value for the sequence until it is read by name.
const (
	residueSequences = `[{"oid": 16384, "name": "public.items_id_seq", "last": null, "called": false}]`
	residueNoCall    = `[{"oid": 16384, "last": 1, "called": false}]`
	residueCalled    = `[{"oid": 16384, "name": "public.items_id_seq", "last": 1, "called": true}]`
	residueKeep      = `["keep"]`
	residueLock7     = `[{"pair": false, "key": 7, "first": 0, "second": 7, "shared": false}]`
)

var residueBefore = sessionAnswers{
	sequences: residueSequences,
	values:    residueNoCall,
	prepared:  residueKeep,
	locks:     residueLock7,
}

// TestPostgresRollbackResidue_HappyPath puts back what the rolled-back first
// run of a body left on the session. Without it the second run inserts the
// row the first one inserted as serial 2, so a later foreign key to row 1
// fails, and its PREPARE fails with SQLSTATE 42P05.
func TestPostgresRollbackResidue_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		after    sessionAnswers
		held     int
		wantSent []sentStatement
	}{
		{
			name: "a sequence the first run advanced is set back",
			after: sessionAnswers{
				sequences: residueCalled,
				prepared:  residueKeep,
				locks:     residueLock7,
			},
			wantSent: []sentStatement{{
				SQL:  "SELECT pg_catalog.setval($1::pg_catalog.int8::pg_catalog.oid::pg_catalog.regclass, $2, $3)",
				Args: []any{int64(16384), int64(1), false},
			}},
		},
		{
			name: "a statement the first run prepared is deallocated",
			after: sessionAnswers{
				sequences: residueSequences,
				values:    residueNoCall,
				prepared:  `["keep", "Q"]`,
				locks:     residueLock7,
			},
			wantSent: []sentStatement{{SQL: `DEALLOCATE "Q"`}},
		},
		{
			name: "a bigint lock the first run took twice is released twice",
			after: sessionAnswers{
				sequences: residueSequences,
				values:    residueNoCall,
				prepared:  residueKeep,
				locks:     residueLock7[:len(residueLock7)-1] + `, {"pair": false, "key": -5, "first": -1, "second": -5, "shared": false}]`,
			},
			held: 2,
			wantSent: []sentStatement{
				{SQL: "SELECT pg_catalog.pg_advisory_unlock($1::pg_catalog.int8)", Args: []any{int64(-5)}},
				{SQL: "SELECT pg_catalog.pg_advisory_unlock($1::pg_catalog.int8)", Args: []any{int64(-5)}},
				{SQL: "SELECT pg_catalog.pg_advisory_unlock($1::pg_catalog.int8)", Args: []any{int64(-5)}},
			},
		},
		{
			name: "a shared lock on two keys is released as it was taken",
			after: sessionAnswers{
				sequences: residueSequences,
				values:    residueNoCall,
				prepared:  residueKeep,
				locks:     residueLock7[:len(residueLock7)-1] + `, {"pair": true, "key": 4294967298, "first": 1, "second": 2, "shared": true}]`,
			},
			held: 1,
			wantSent: []sentStatement{
				{SQL: "SELECT pg_catalog.pg_advisory_unlock_shared($1::pg_catalog.int4, $2::pg_catalog.int4)", Args: []any{int64(1), int64(2)}},
				{SQL: "SELECT pg_catalog.pg_advisory_unlock_shared($1::pg_catalog.int4, $2::pg_catalog.int4)", Args: []any{int64(1), int64(2)}},
			},
		},
		{
			name:  "an unchanged session is sent nothing",
			after: residueBefore,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			session := &residueSession{before: residueBefore, after: test.after, held: test.held}

			restore, err := postgres.Postgres().RollbackResidue.Capture(c.Context(), session, migratorext.ResidueScope{})
			c.Assert(err, qt.IsNil)
			session.moved = true
			err = restore(c.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(session.sent, qt.DeepEquals, test.wantSent)
		})
	}
}

// TestPostgresRollbackResidue_FailurePath refuses to capture a session it
// cannot read, and returns the failure to put a sequence back rather than
// reporting the session restored.
func TestPostgresRollbackResidue_FailurePath(t *testing.T) {
	t.Run("a read the server refuses", func(t *testing.T) {
		c := qt.New(t)
		session := &residueSession{before: residueBefore, failRead: "pg_prepared_statements"}

		restore, err := postgres.Postgres().RollbackResidue.Capture(c.Context(), session, migratorext.ResidueScope{})

		c.Assert(err, qt.ErrorMatches, `read the session's sequences, prepared statements and advisory locks: permission denied`)
		c.Assert(restore, qt.IsNil)
	})
	t.Run("a sequence the server does not set back", func(t *testing.T) {
		c := qt.New(t)
		session := &residueSession{
			before: residueBefore,
			after: sessionAnswers{
				sequences: `[{"oid": 16384, "name": "public.items_id_seq", "last": 3, "called": true}]`,
				prepared:  residueKeep,
				locks:     residueLock7,
			},
			failExec: "setval",
		}
		restore, err := postgres.Postgres().RollbackResidue.Capture(c.Context(), session, migratorext.ResidueScope{})
		c.Assert(err, qt.IsNil)
		session.moved = true

		err = restore(c.Context())

		c.Assert(err, qt.ErrorMatches, `set sequence public.items_id_seq back to 1: must be owner of sequence`)
	})
}

// TestPostgresRollbackResidue_ListsWhatTheSessionMayName lists only the
// sequences in a schema the session has USAGE on. The value of a sequence is
// read by its name, which fails with SQLSTATE 42501 in a schema the session
// may not use, so one such sequence would refuse every capture; the session's
// statements cannot name it either.
func TestPostgresRollbackResidue_ListsWhatTheSessionMayName(t *testing.T) {
	c := qt.New(t)
	session := &residueSession{before: residueBefore}

	_, err := postgres.Postgres().RollbackResidue.Capture(c.Context(), session, migratorext.ResidueScope{})

	c.Assert(err, qt.IsNil)
	c.Assert(session.read[0].SQL, qt.Contains, "pg_catalog.has_schema_privilege(n.oid, 'USAGE')")
}

// TestPostgresRollbackResidue_ListsTheReplaysScope lists the sequences of the
// schemas the replay owns, or of every schema where it owns the database.
// Another session may advance a sequence outside them while a body runs, and
// putting it back would hand that session's values out twice.
func TestPostgresRollbackResidue_ListsTheReplaysScope(t *testing.T) {
	tests := []struct {
		name     string
		scope    migratorext.ResidueScope
		wantArgs []any
	}{
		{name: "one schema", scope: migratorext.ResidueScope{Schemas: []string{"dev"}}, wantArgs: []any{`["dev"]`, false}},
		{name: "every schema", wantArgs: []any{`[]`, true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			session := &residueSession{before: residueBefore}

			_, err := postgres.Postgres().RollbackResidue.Capture(c.Context(), session, test.scope)

			c.Assert(err, qt.IsNil)
			c.Assert(session.read[0].Args, qt.DeepEquals, test.wantArgs)
			c.Assert(session.read[0].SQL, qt.Contains, "d.deptype = 'e'")
		})
	}
}

// TestPostgresRollbackResidue_ReadsTheSessionInOneStatement reads the residue
// a replay captures before each file it may run twice in one statement, so the
// capture costs one round trip. Only a server before PostgreSQL 18, which has
// no pg_get_sequence_data, reads a sequence nothing has called by name in a
// second one.
func TestPostgresRollbackResidue_ReadsTheSessionInOneStatement(t *testing.T) {
	tests := []struct {
		name         string
		banner       string
		sequences    string
		wantReads    int
		wantFunction string
	}{
		{
			name:         "PostgreSQL 19, a sequence nothing has called",
			banner:       "PostgreSQL 19.0 (Debian 19.0-2.pgdg13+1) on x86_64-pc-linux-gnu",
			sequences:    `[{"oid": 16384, "name": "public.items_id_seq", "last": 1, "called": false}]`,
			wantReads:    1,
			wantFunction: "pg_catalog.pg_get_sequence_data(",
		},
		{
			name:         "PostgreSQL 18 beta, a sequence nothing has called",
			banner:       "PostgreSQL 18beta1 on x86_64-pc-linux-gnu",
			sequences:    `[{"oid": 16384, "name": "public.items_id_seq", "last": 1, "called": false}]`,
			wantReads:    1,
			wantFunction: "pg_catalog.pg_get_sequence_data(",
		},
		{
			name:         "PostgreSQL 13, a sequence something has called",
			banner:       "PostgreSQL 13.22 (Debian 13.22-1.pgdg13+1) on x86_64-pc-linux-gnu",
			sequences:    residueCalled,
			wantReads:    1,
			wantFunction: "pg_catalog.pg_sequence_last_value(",
		},
		{
			name:         "PostgreSQL 13, a sequence nothing has called",
			banner:       "PostgreSQL 13.22 (Debian 13.22-1.pgdg13+1) on x86_64-pc-linux-gnu",
			sequences:    residueSequences,
			wantReads:    2,
			wantFunction: "pg_catalog.pg_sequence_last_value(",
		},
		{
			name:         "a banner that names no version",
			banner:       "PostgreSQL",
			sequences:    residueSequences,
			wantReads:    2,
			wantFunction: "pg_catalog.pg_sequence_last_value(",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			session := &residueSession{before: sessionAnswers{
				sequences: test.sequences, values: residueNoCall, prepared: residueKeep, locks: residueLock7,
			}}

			_, err := postgres.Postgres().RollbackResidue.Capture(c.Context(), session,
				migratorext.ResidueScope{ServerVersion: test.banner})

			c.Assert(err, qt.IsNil)
			c.Assert(session.read, qt.HasLen, test.wantReads)
			c.Assert(session.read[0].SQL, qt.Contains, test.wantFunction)
		})
	}
}

// TestRollbackResidue_OnlyPostgreSQLPutsBack holds the other engines of the
// family to putting nothing back: CockroachDB never runs a refused body a
// second time, and what YugabyteDB's catalog answers is not measured.
func TestRollbackResidue_OnlyPostgreSQLPutsBack(t *testing.T) {
	c := qt.New(t)
	c.Assert(postgres.CockroachDB().RollbackResidue, qt.IsNil)
	c.Assert(postgres.YugabyteDB().RollbackResidue, qt.IsNil)
	c.Assert(postgres.Postgres().RollbackResidue, qt.IsNotNil)
}

// residueCachedSequence is a sequence that caches 20 values in a session, as
// the server records it once the session or another took the block 1 to 20.
const residueCachedSequence = `[{"oid": 16384, "name": "public.items_id_seq", "cached": true, "last": 20, "called": true}]`

// currvalUndefined is the server's answer to currval of a sequence the
// session has not called.
var currvalUndefined = &pgconn.PgError{Severity: "ERROR", Code: "55000", Message: `currval of sequence "items_id_seq" is not yet defined in this session`}

// TestPostgresRollbackResidueOfACachedSequence_HappyPath puts back a sequence
// that caches values in the session. The server records the end of the
// session's block, and a value the first run takes from the block changes
// nothing it records. Without the session's currval the replay sees no change,
// the second run takes the next value of the block, and a later foreign key
// to the value the first run took fails (SQLSTATE 23503).
func TestPostgresRollbackResidueOfACachedSequence_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		before   any
		after    sessionAnswers
		wantSent []sentStatement
	}{
		{
			name:   "the session took a value from its block",
			before: int64(1),
			after: sessionAnswers{
				sequences: residueCachedSequence, prepared: residueKeep, locks: residueLock7, currval: int64(2),
			},
			wantSent: []sentStatement{{
				SQL:  "SELECT pg_catalog.setval($1::pg_catalog.int8::pg_catalog.oid::pg_catalog.regclass, $2, $3)",
				Args: []any{int64(16384), int64(1), true},
			}},
		},
		{
			name:   "the session took values past its block",
			before: int64(1),
			after: sessionAnswers{
				sequences: `[{"oid": 16384, "name": "public.items_id_seq", "cached": true, "last": 40, "called": true}]`,
				prepared:  residueKeep, locks: residueLock7, currval: int64(21),
			},
			wantSent: []sentStatement{{
				SQL:  "SELECT pg_catalog.setval($1::pg_catalog.int8::pg_catalog.oid::pg_catalog.regclass, $2, $3)",
				Args: []any{int64(16384), int64(1), true},
			}},
		},
		{
			name:   "the session had not called the sequence",
			before: currvalUndefined,
			after: sessionAnswers{
				sequences: `[{"oid": 16384, "name": "public.items_id_seq", "cached": true, "last": 40, "called": true}]`,
				prepared:  residueKeep, locks: residueLock7, currval: int64(21),
			},
			wantSent: []sentStatement{{
				SQL:  "SELECT pg_catalog.setval($1::pg_catalog.int8::pg_catalog.oid::pg_catalog.regclass, $2, $3)",
				Args: []any{int64(16384), int64(20), true},
			}},
		},
		{
			name:   "the session took nothing",
			before: int64(1),
			after: sessionAnswers{
				sequences: residueCachedSequence, prepared: residueKeep, locks: residueLock7, currval: int64(1),
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			session := &residueSession{
				before: sessionAnswers{
					sequences: residueCachedSequence, prepared: residueKeep, locks: residueLock7, currval: test.before,
				},
				after: test.after,
			}

			restore, err := postgres.Postgres().RollbackResidue.Capture(c.Context(), session, migratorext.ResidueScope{})
			c.Assert(err, qt.IsNil)
			session.moved = true
			err = restore(c.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(session.sent, qt.DeepEquals, test.wantSent)
		})
	}
}

// TestPostgresRollbackResidueOfACachedSequence_FailurePath refuses the capture
// when currval fails for a reason other than a sequence the session has not
// called: the replay would put the sequence back to a value it did not read.
func TestPostgresRollbackResidueOfACachedSequence_FailurePath(t *testing.T) {
	c := qt.New(t)
	session := &residueSession{before: sessionAnswers{
		sequences: residueCachedSequence, prepared: residueKeep, locks: residueLock7,
		currval: &pgconn.PgError{Severity: "ERROR", Code: "42501", Message: "permission denied for sequence items_id_seq"},
	}}

	restore, err := postgres.Postgres().RollbackResidue.Capture(c.Context(), session, migratorext.ResidueScope{})

	c.Assert(err, qt.ErrorMatches, `read the session's value of sequence public\.items_id_seq: ERROR: permission denied for sequence items_id_seq \(SQLSTATE 42501\)`)
	c.Assert(restore, qt.IsNil)
}
