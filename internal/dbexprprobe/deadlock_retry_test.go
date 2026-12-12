package dbexprprobe_test

import (
	"context"
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/dbexprprobe"
)

// numberedServerError is a server's answer carrying an error number, as the
// SQL Server driver's error does.
type numberedServerError struct{ number int32 }

func (e numberedServerError) Error() string         { return "server error" }
func (e numberedServerError) SQLErrorNumber() int32 { return e.number }

// deadlockingSession ends the probes' transaction with refusal for the first
// victims attempts and runs them after that. Its probes answer without a
// statement, so the body needs no transaction.
type deadlockingSession struct {
	dialect string
	victims int
	refusal error
	calls   *int
}

func (s deadlockingSession) Info() catalog.ServerInfo { return catalog.ServerInfo{Dialect: s.dialect} }

func (s deadlockingSession) WithRolledBackTransaction(ctx context.Context, _ string, body func(context.Context, *sql.Tx) error) (bool, error) {
	*s.calls++
	if *s.calls <= s.victims {
		return true, s.refusal
	}
	return true, body(ctx, nil)
}

// noStatementProbes answer without a statement: the CHECK has no live
// columns.
var noStatementProbes = []dbexprprobe.CheckExpressionProbe{{Key: "ck", Expression: "n > 0", Object: "CHECK ck on t"}}

// TestResolveCheckExpressions_RunsADeadlockVictimAgain_HappyPath runs the
// probes again when SQL Server ends their transaction as a deadlock victim,
// error 1205, which rolls back everything the probes did. Probes of two runs
// on one server read tempdb's catalog, which every database shares, and the
// server ends one of them so (stokaro/ptah#7392).
func TestResolveCheckExpressions_RunsADeadlockVictimAgain_HappyPath(t *testing.T) {
	c := qt.New(t)
	calls := 0
	session := deadlockingSession{dialect: platform.SQLServer, victims: 2, refusal: numberedServerError{number: 1205}, calls: &calls}

	got, err := dbexprprobe.ResolveCheckExpressions(context.Background(), session, noStatementProbes)

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.HasLen, 1)
	c.Assert(calls, qt.Equals, 3)
}

// TestResolveCheckExpressions_RunsADeadlockVictimAgain_FailurePath holds the
// controls: a server that keeps choosing the probes as its victim is asked
// five times and the error is returned, and another error, or 1205 from an
// engine where the number means something else, is returned at once.
func TestResolveCheckExpressions_RunsADeadlockVictimAgain_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		refusal error
		calls   int
	}{
		{name: "a victim every time", dialect: platform.SQLServer, refusal: numberedServerError{number: 1205}, calls: 5},
		{name: "another SQL Server error", dialect: platform.SQLServer, refusal: numberedServerError{number: 1222}, calls: 1},
		{name: "1205 from another engine", dialect: platform.Postgres, refusal: numberedServerError{number: 1205}, calls: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			calls := 0
			session := deadlockingSession{dialect: test.dialect, victims: 10, refusal: test.refusal, calls: &calls}

			got, err := dbexprprobe.ResolveCheckExpressions(context.Background(), session, noStatementProbes)

			c.Assert(err, qt.ErrorIs, test.refusal)
			c.Assert(got, qt.IsNil)
			c.Assert(calls, qt.Equals, test.calls)
		})
	}
}
