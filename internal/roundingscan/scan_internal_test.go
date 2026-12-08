package roundingscan

// White-box testing required: the query the scan composes, and how it tells a
// stored value's conversion error from any other failure of a provider's read,
// are reached only through Refuse, which needs a live connection whose engine
// states rounding conditions. The e2e tests under integration/ drive that path
// on real engines; these pin the spelling and the decision offline, on a
// reader that answers each query as the test says.

import (
	"context"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/planrefusal"
)

// answeredRows reads every count as 0 and fails each query failures names
// with its error, keeping the queries it was asked in order.
type answeredRows struct {
	failures map[string]error
	asked    []string
}

func (r *answeredRows) read(_ context.Context, query string, targets ...any) error {
	r.asked = append(r.asked, query)
	for _, target := range targets {
		*target.(*int64) = 0
	}
	return r.failures[query]
}

// scannedAmount is a decimal given a lower scale, which PostgreSQL's
// condition reads.
var scannedAmount = Change{Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)"}

const (
	amountCount = `COUNT(CASE WHEN CAST("amount" AS numeric) IS DISTINCT FROM CAST("amount" AS numeric(8,1)) THEN 1 ELSE NULL END)`
	amountQuery = `SELECT ` + amountCount + ` FROM "prices"`
)

// TestScanTableCount_HappyPath counts the rows of every change of a table in
// one query, whose CASE writes ELSE NULL: YQL refuses a CASE without ELSE,
// which a fixture over SQLite cannot show, since SQLite reads both.
func TestScanTableCount_HappyPath(t *testing.T) {
	c := qt.New(t)
	ratio := Change{Table: "prices", Column: "ratio", HeldType: "double precision", DeclaredType: "real"}
	rows := &answeredRows{}

	refused, err := scanTable(c.Context(), rows.read, "postgres", []Change{scannedAmount, ratio}, storedValueRefusal)

	c.Assert(err, qt.IsNil)
	c.Assert(refused, qt.IsNil)
	c.Assert(rows.asked, qt.DeepEquals, []string{`SELECT ` + amountCount +
		`, COUNT(CASE WHEN CAST("ratio" AS double precision) IS DISTINCT FROM CAST(CAST("ratio" AS real) AS double precision) ` +
		`THEN 1 ELSE NULL END) FROM "prices"`})
}

// TestScanTableStoredValue_HappyPath refuses a column whose count fails on a
// provider's engine while the same count over no row runs: the failure needs
// a stored value, so it is the conversion's, and the refusal names it with
// the server's words, as Spanner's "int64 out of range" reaches the host under
// the code PGAdapter gives any error Spanner raises.
func TestScanTableStoredValue_HappyPath(t *testing.T) {
	c := qt.New(t)
	rows := &answeredRows{failures: map[string]error{amountQuery: errors.New("int64 out of range: 9.22337e+18")}}

	refused, err := scanTable(c.Context(), rows.read, "postgres", []Change{scannedAmount}, storedValueRefusal)

	c.Assert(err, qt.IsNil)
	c.Assert(refused, qt.DeepEquals, []planrefusal.RoundedValue{{
		Table: "prices", Column: "amount", HeldType: "numeric(8,3)", DeclaredType: "numeric(8,1)",
		Unconvertible: "int64 out of range: 9.22337e+18",
	}})
	c.Assert(rows.asked, qt.DeepEquals, []string{amountQuery, `SELECT COUNT(*) FROM "prices"`, amountQuery, amountQuery + ` WHERE 1 = 0`})
}

// TestScanTableStoredValue_FailurePath keeps the read error of a count that
// fails over no row as well: the engine refuses the condition itself, here a
// function it lacks, whatever the rows hold.
func TestScanTableStoredValue_FailurePath(t *testing.T) {
	c := qt.New(t)
	refusedCondition := errors.New("function nosuchfn(bigint) does not exist")
	rows := &answeredRows{failures: map[string]error{amountQuery: refusedCondition, amountQuery + ` WHERE 1 = 0`: refusedCondition}}

	refused, err := scanTable(c.Context(), rows.read, "postgres", []Change{scannedAmount}, storedValueRefusal)

	c.Assert(err, qt.ErrorIs, refusedCondition)
	c.Assert(err, qt.ErrorMatches, `read the values of column "amount" of table "prices": function nosuchfn\(bigint\) does not exist`)
	c.Assert(refused, qt.IsNil)
}
