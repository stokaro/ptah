//go:build integration

package providercli_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/provider-sdk/provider"
)

// endlessInsert runs until its context ends.
const endlessInsert = `INSERT INTO "arguments" WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n) SELECT x FROM n WHERE x < 0`

// database/sql finishes a transaction at Commit, whatever the driver answers,
// so its Rollback cannot clean up after a commit the host refuses. The refusal
// itself rolls the provider's transaction back, and the handle begins another.
func TestProviderStatementCommitRefusedBeforeItIsSentRollsBack(t *testing.T) {
	c := qt.New(t)
	operator, path := argumentStatements(c, "devdb")
	tx, err := operator.BeginTx(c.Context(), nil)
	c.Assert(err, qt.IsNil)
	_, err = tx.ExecContext(c.Context(), `INSERT INTO "arguments" VALUES ('lost')`)
	c.Assert(err, qt.IsNil)
	short, cancel := context.WithTimeout(c.Context(), time.Second)
	defer cancel()
	_, err = tx.ExecContext(short, endlessInsert)
	c.Assert(err, qt.ErrorIs, provider.ErrOutcomeUnknown)

	refused := tx.Commit()

	c.Assert(refused, qt.ErrorMatches, `(?s)provider transaction cannot commit after failed execution: .*`)
	c.Assert(refused, qt.ErrorIs, provider.ErrOutcomeUnknown)
	c.Assert(tx.Rollback(), qt.ErrorIs, sql.ErrTxDone)
	c.Assert(storedArguments(c, path), qt.HasLen, 0)

	next, err := operator.BeginTx(c.Context(), nil)
	c.Assert(err, qt.IsNil)
	_, err = next.ExecContext(c.Context(), `INSERT INTO "arguments" VALUES ('kept')`)
	c.Assert(err, qt.IsNil)
	c.Assert(next.Commit(), qt.IsNil)
	c.Assert(storedArguments(c, path), qt.DeepEquals, []sql.NullString{{String: "kept", Valid: true}})
}

// The provider committed and its reply was lost. No rollback follows a commit
// that was sent: it cannot undo the commit, and its answer would stand beside
// the one outcome the caller has to act on.
func TestProviderStatementCommitWithoutAReplyKeepsItsOutcome(t *testing.T) {
	c := qt.New(t)
	operator, path := faultyStatements(c, "devdb", "lost-commit")
	tx, err := operator.BeginTx(c.Context(), nil)
	c.Assert(err, qt.IsNil)
	_, err = tx.ExecContext(c.Context(), `INSERT INTO "arguments" VALUES ('sent')`)
	c.Assert(err, qt.IsNil)

	lost := tx.Commit()

	c.Assert(lost, qt.ErrorMatches, `operation outcome is unknown: provider transaction outcome is UNKNOWN\nprovider finish transaction failed \(Unknown\)`)
	c.Assert(lost, qt.ErrorIs, provider.ErrOutcomeUnknown)
	c.Assert(storedArguments(c, path), qt.DeepEquals, []sql.NullString{{String: "sent", Valid: true}})
}

// A rollback that fails as well is reported beside the refusal.
func TestProviderStatementCommitReportsTheFailedRollback(t *testing.T) {
	c := qt.New(t)
	operator, path := faultyStatements(c, "devdb", "reject-rollback")
	tx, err := operator.BeginTx(c.Context(), nil)
	c.Assert(err, qt.IsNil)
	short, cancel := context.WithTimeout(c.Context(), time.Second)
	defer cancel()
	_, err = tx.ExecContext(short, endlessInsert)
	c.Assert(err, qt.ErrorIs, provider.ErrOutcomeUnknown)

	refused := tx.Commit()

	c.Assert(refused, qt.ErrorMatches, `(?s)provider transaction cannot commit after failed execution: .*provider transaction outcome is .*`)
	c.Assert(storedArguments(c, path), qt.HasLen, 0)
}
