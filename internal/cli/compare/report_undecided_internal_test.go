package compare

// White-box testing required: the report is written by the unexported
// writeComparison. The exported command reaches an undecided object only when a
// live server refuses a catalog read, which the e2e suite measures once; the
// layout of the report beside a difference, and its order, are asserted here
// where the input can be stated directly.

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/migration/schemadiff"
)

// An empty diff beside a withheld object is not "No schema differences
// detected.": the comparison planned nothing for the object because it could
// not look, and saying the schemas agree would claim a check that never ran
// (stokaro/ptah#3834).
func TestWriteComparisonReportsUndecidedWithoutDifferences(t *testing.T) {
	c := qt.New(t)
	stdout := &bytes.Buffer{}
	stderr := &bytes.Buffer{}

	writeComparison(c.Context(), stdout, stderr, &difftypes.SchemaDiff{}, schemadiff.Diagnostics{Common: []coverage.Object{undecidedRole("reporter")}}, nil, nil, nil, "mysql")

	c.Assert(stdout.String(), qt.Equals, `No differences planned, but 1 declared object could not be decided:
  role "reporter"
`)
	c.Assert(stderr.String(), qt.Equals, `warning: role "reporter" is declared by the desired schema`+
		` but no change was planned for it: the database does not describe role objects because`+
		` the read was refused the catalog that would have listed them, so this comparison`+
		` cannot tell it apart from one that already exists, and the creation Ptah renders`+
		` for it cannot safely converge from an unknown current state
`)
}

// The withheld objects follow the differences, and they are listed in one
// order whatever order the comparator found them in: two objects given in
// reverse name order come out sorted.
func TestWriteComparisonReportsUndecidedBesideDifferences(t *testing.T) {
	c := qt.New(t)
	diff := &difftypes.SchemaDiff{TablesAdded: difftypes.TableChanges{{Name: "users"}}}
	stdout := &bytes.Buffer{}
	stderr := &bytes.Buffer{}

	writeComparison(c.Context(), stdout, stderr, diff,
		schemadiff.Diagnostics{Common: []coverage.Object{undecidedRole("reporter"), undecidedRole("auditor")}}, nil,
		[]string{"CREATE TABLE users (id INT);\n"}, nil, "mysql")

	c.Assert(stdout.String(), qt.Equals, `Differences detected (1 category):
  tables_added (1): users

Reconciling SQL:
CREATE TABLE users (id INT);

Undecided (2):
  role "auditor"
  role "reporter"
`)
	c.Assert(stderr.String(), qt.Contains, `warning: role "reporter" is declared by the desired schema`)
	c.Assert(stderr.String(), qt.Contains, `warning: role "auditor" is declared by the desired schema`)
}

// An expression the comparison could not decide is named in the report and on
// standard error, and --exit-code counts it as it counts a withheld object: the
// database may hold another expression than the declared one.
func TestWriteComparisonReportsAnUndecidedExpression(t *testing.T) {
	c := qt.New(t)
	stdout, stderr := &bytes.Buffer{}, &bytes.Buffer{}
	diff := &difftypes.SchemaDiff{UndecidedExpressions: []difftypes.UndecidedExpression{{Name: "items.total"}}}

	writeComparison(c.Context(), stdout, stderr, diff, schemadiff.Diagnostics{}, nil, nil, nil, "oracle")

	c.Assert(stdout.String(), qt.Equals, `No differences planned, but 1 expression could not be compared:
  generated column items.total
`)
	c.Assert(stderr.String(), qt.Contains, "warning: expression not compared: generated column items.total;")
	c.Assert(nonEmptyDiffExitCode(diff, schemadiff.Diagnostics{}), qt.ErrorMatches, "1 expression could not be compared")
	c.Assert(nonEmptyDiffExitCode(&difftypes.SchemaDiff{}, schemadiff.Diagnostics{}), qt.IsNil)
}

// An index whose expression nobody could decide is named, and --exit-code does
// not count it: nothing says that it changed, and no dev database can say so.
func TestWriteComparisonReportsAnUndecidedIndex(t *testing.T) {
	c := qt.New(t)
	stdout, stderr := &bytes.Buffer{}, &bytes.Buffer{}
	diff := &difftypes.SchemaDiff{UndecidedExpressions: []difftypes.UndecidedExpression{{Index: true, Name: "IX on ITEMS"}}}

	writeComparison(c.Context(), stdout, stderr, diff, schemadiff.Diagnostics{}, nil, nil, nil, "oracle")

	c.Assert(stdout.String(), qt.Equals, `No schema differences detected, but 1 expression could not be compared:
  index IX on ITEMS
`)
	c.Assert(stderr.String(), qt.Contains, "warning: expression not compared: index IX on ITEMS;")
	c.Assert(nonEmptyDiffExitCode(diff, schemadiff.Diagnostics{}), qt.IsNil)
}

// Beside a difference and a withheld object, each limit has its own list.
func TestWriteComparisonReportsUndecidedExpressionsBesideTheRest(t *testing.T) {
	c := qt.New(t)
	stdout, stderr := &bytes.Buffer{}, &bytes.Buffer{}
	withheld := schemadiff.Diagnostics{Common: []coverage.Object{undecidedRole("reporter")}}
	diff := &difftypes.SchemaDiff{
		TablesAdded:          difftypes.TableChanges{{Name: "users"}},
		UndecidedExpressions: []difftypes.UndecidedExpression{{Name: "items.total"}, {Index: true, Name: "IX on ITEMS"}},
	}

	writeComparison(c.Context(), stdout, stderr, diff, withheld, nil, []string{"CREATE TABLE users (id INT);\n"}, nil, "oracle")

	c.Assert(stdout.String(), qt.Contains, `Undecided (1):
  role "reporter"

Expressions not compared (2):
  generated column items.total
  index IX on ITEMS
`)
	c.Assert(undecidedSummary(diff, withheld), qt.Equals,
		"1 declared object could not be decided, and 2 expressions could not be compared")
}
