//go:build integration

package providercli_test

import (
	"database/sql"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/provider-sdk/provider"
)

// The host reads a provider's engine through a database/sql driver of its own.
// These tests read results longer than the page the host asks for, release
// results early, and open transactions, with the fixture's SQLite as the engine.

// countedRows is a query of the numbers 1 to count, in order.
func countedRows(count int) string {
	return fmt.Sprintf(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d) SELECT i FROM n`, count)
}

// readCounts reads every row of a one-column integer result.
func readCounts(c *qt.C, rows *sql.Rows) []int {
	c.Helper()
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var counts []int
	for rows.Next() {
		var count int
		c.Assert(rows.Scan(&count), qt.IsNil)
		counts = append(counts, count)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return counts
}

// A result of several pages arrives whole and in order: the page after the
// first starts at the row that follows it.
func TestProviderStatementResultOfSeveralPages(t *testing.T) {
	c := qt.New(t)
	operator, _ := argumentStatements(c, "devdb")
	const count = 2500
	want := make([]int, count)
	for i := range want {
		want[i] = i + 1
	}

	rows, err := operator.QueryContext(c.Context(), countedRows(count))

	c.Assert(err, qt.IsNil)
	c.Assert(readCounts(c, rows), qt.DeepEquals, want)
}

// A result the caller stops reading is released at the provider, which here
// runs no statement while its session holds an open result.
func TestProviderStatementResultIsReleased(t *testing.T) {
	t.Run("a result closed before its end", func(t *testing.T) {
		c := qt.New(t)
		operator, _ := faultyStatements(c, "devdb", "one-open-result")
		rows, err := operator.QueryContext(c.Context(), countedRows(2500))
		c.Assert(err, qt.IsNil)
		c.Assert(rows.Next(), qt.IsTrue)
		c.Assert(rows.Close(), qt.IsNil)
		c.Assert(rows.Err(), qt.IsNil)

		next, err := operator.QueryContext(c.Context(), countedRows(2))

		c.Assert(err, qt.IsNil)
		c.Assert(readCounts(c, next), qt.DeepEquals, []int{1, 2})
	})
	t.Run("a query run for its effect", func(t *testing.T) {
		c := qt.New(t)
		operator, path := faultyStatements(c, "devdb", "one-open-result")
		_, err := operator.ExecContext(c.Context(), countedRows(2500))
		c.Assert(err, qt.IsNil)

		_, err = operator.ExecContext(c.Context(), `INSERT INTO "arguments" ("value") VALUES (1)`)

		c.Assert(err, qt.IsNil)
		c.Assert(storedArguments(c, path), qt.HasLen, 1)
	})
}

// A statement whose reply is lost may have run or not, so its transaction is
// rolled back instead of committed, and the handle stays usable.
func TestProviderStatementUnknownOutcomeBlocksTheCommit(t *testing.T) {
	c := qt.New(t)
	operator, path := faultyStatements(c, "devdb", "lost-insert")
	tx, err := operator.BeginTx(c.Context(), nil)
	c.Assert(err, qt.IsNil)
	_, err = tx.ExecContext(c.Context(), `INSERT INTO "arguments" ("value") VALUES (1)`)
	c.Assert(err, qt.ErrorIs, provider.ErrOutcomeUnknown)

	err = tx.Commit()

	c.Assert(err, qt.ErrorMatches, `(?s)provider transaction cannot commit after failed execution: .*`)
	c.Assert(storedArguments(c, path), qt.HasLen, 0)
	rows, err := operator.QueryContext(c.Context(), countedRows(1))
	c.Assert(err, qt.IsNil)
	c.Assert(readCounts(c, rows), qt.DeepEquals, []int{1})
}

// A transaction that the provider can serialize commits. The fixture refuses a
// serializable transaction on a connection that reads uncommitted rows, so the
// refusal says that the isolation the caller asked for reached it.
func TestProviderStatementTransactionIsolation_HappyPath(t *testing.T) {
	for _, test := range []struct {
		name      string
		isolation sql.IsolationLevel
	}{
		{name: "the engine's default", isolation: sql.LevelDefault},
		{name: "serializable", isolation: sql.LevelSerializable},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			operator, path := argumentStatements(c, "devdb")
			tx, err := operator.BeginTx(c.Context(), &sql.TxOptions{Isolation: test.isolation})
			c.Assert(err, qt.IsNil)
			_, err = tx.ExecContext(c.Context(), `INSERT INTO "arguments" ("value") VALUES (1)`)
			c.Assert(err, qt.IsNil)
			c.Assert(tx.Commit(), qt.IsNil)
			c.Assert(storedArguments(c, path), qt.HasLen, 1)
		})
	}
}

func TestProviderStatementTransactionIsolation_FailurePath(t *testing.T) {
	t.Run("a serializable transaction the provider cannot establish", func(t *testing.T) {
		c := qt.New(t)
		operator, _ := argumentStatements(c, "devdb")
		_, err := operator.ExecContext(c.Context(), "PRAGMA read_uncommitted=1")
		c.Assert(err, qt.IsNil)

		_, err = operator.BeginTx(c.Context(), &sql.TxOptions{Isolation: sql.LevelSerializable})

		c.Assert(err, qt.ErrorMatches, `provider begin transaction failed \(Unknown\)`)
		// The same connection begins one with the engine's default isolation.
		tx, err := operator.BeginTx(c.Context(), nil)
		c.Assert(err, qt.IsNil)
		c.Assert(tx.Rollback(), qt.IsNil)
	})
	for _, test := range []struct {
		name    string
		options sql.TxOptions
		wantErr string
	}{
		{name: "an isolation level the contract does not carry", options: sql.TxOptions{Isolation: sql.LevelRepeatableRead}, wantErr: ".*the Repeatable Read isolation level"},
		{name: "a read-only transaction", options: sql.TxOptions{ReadOnly: true}, wantErr: ".*a read-only transaction for statements the operator wrote"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			operator, _ := argumentStatements(c, "devdb")

			_, err := operator.BeginTx(c.Context(), &test.options)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
		})
	}
}
