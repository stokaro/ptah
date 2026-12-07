package oraclephysical_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/internal/oraclephysical"
	"ptah.run/internal/parser"
)

// parseOracle parses sql as an Oracle document with the owner's syntax.
func parseOracle(sql string) (*ast.StatementList, error) {
	owners := must.Must(sqlext.NewSet(oraclephysical.SQL()))
	return parser.NewParser(sql, parser.WithDialect(platform.Oracle), parser.WithSQL(owners)).Parse()
}

// TestSQL_HappyPath reads the attributes a table and an index write, in either
// order, around a TABLESPACE the shared grammar reads, and fills in the
// server's default for the one a statement leaves out.
func TestSQL_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		sql       string
		table     oraclephysical.Attributes
		index     oraclephysical.Attributes
		tableHeld bool
	}{
		{
			name:  "both attributes on a table and an index",
			sql:   "CREATE TABLE pa (id NUMBER) PCTFREE 20 INITRANS 4; CREATE INDEX pa_i ON pa (id) PCTFREE 15 INITRANS 3;",
			table: oraclephysical.Attributes{PctFree: 20, IniTrans: 4}, index: oraclephysical.Attributes{PctFree: 15, IniTrans: 3}, tableHeld: true,
		},
		{
			name:  "the other order, in lower case",
			sql:   "CREATE TABLE pa (id NUMBER) initrans 4 pctfree 20; CREATE INDEX pa_i ON pa (id) initrans 3 pctfree 15;",
			table: oraclephysical.Attributes{PctFree: 20, IniTrans: 4}, index: oraclephysical.Attributes{PctFree: 15, IniTrans: 3}, tableHeld: true,
		},
		{
			name:  "one attribute each, the other the default",
			sql:   "CREATE TABLE pa (id NUMBER) INITRANS 4; CREATE INDEX pa_i ON pa (id) PCTFREE 0;",
			table: oraclephysical.Attributes{PctFree: 10, IniTrans: 4}, index: oraclephysical.Attributes{PctFree: 0, IniTrans: 2}, tableHeld: true,
		},
		{
			name:  "a TABLESPACE between the attributes",
			sql:   "CREATE TABLE pa (id NUMBER) PCTFREE 20 TABLESPACE users INITRANS 4; CREATE INDEX pa_i ON pa (id) INITRANS 3;",
			table: oraclephysical.Attributes{PctFree: 20, IniTrans: 4}, index: oraclephysical.Attributes{PctFree: 10, IniTrans: 3}, tableHeld: true,
		},
		{
			name:  "the defaults written out add nothing",
			sql:   "CREATE TABLE pa (id NUMBER) PCTFREE 10 INITRANS 1; CREATE INDEX pa_i ON pa (id) PCTFREE 10 INITRANS 2;",
			table: oraclephysical.Attributes{PctFree: 10, IniTrans: 1}, index: oraclephysical.Attributes{PctFree: 10, IniTrans: 2},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			parsed, err := parseOracle(test.sql)
			c.Assert(err, qt.IsNil)
			table, tableHeld, err := oraclephysical.Of(parsed.Statements[0].(*ast.CreateTableNode).Facets, objectidentity.KindTable)
			c.Assert(err, qt.IsNil)
			c.Assert(table, qt.Equals, test.table)
			c.Assert(tableHeld, qt.Equals, test.tableHeld)
			index, _, err := oraclephysical.Of(parsed.Statements[1].(*ast.IndexNode).Facets, objectidentity.KindIndex)
			c.Assert(err, qt.IsNil)
			c.Assert(index, qt.Equals, test.index)
		})
	}
}

// TestSQL_FailurePath refuses by name each attribute of the clause Ptah does
// not model, on a table and on an index, and refuses what Oracle refuses: a
// value out of range, an attribute written twice, and attributes right after
// the parts of a key in a CREATE TABLE, which Oracle 23.26.3 answers with
// ORA-03075.
func TestSQL_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{name: "PCTUSED on a table", sql: "CREATE TABLE t (id NUMBER) PCTFREE 20 PCTUSED 40;",
			want: `.*PCTUSED on table t: Ptah models PCTFREE and INITRANS, not PCTUSED; declare the table without it`},
		{name: "MAXTRANS on a table", sql: "CREATE TABLE t (id NUMBER) MAXTRANS 255;",
			want: `.*MAXTRANS on table t: Ptah models PCTFREE and INITRANS, not MAXTRANS; declare the table without it`},
		{name: "STORAGE on a table", sql: "CREATE TABLE t (id NUMBER) STORAGE (INITIAL 64K);",
			want: `.*STORAGE on table t: Ptah models PCTFREE and INITRANS, not STORAGE; declare the table without it`},
		{name: "PCTUSED on an index", sql: "CREATE TABLE t (id NUMBER); CREATE INDEX i ON t (id) PCTUSED 10;",
			want: `.*PCTUSED on index i: Ptah models PCTFREE and INITRANS, not PCTUSED; declare the index without it`},
		{name: "STORAGE after PCTFREE on an index", sql: "CREATE TABLE t (id NUMBER); CREATE INDEX i ON t (id) PCTFREE 10 STORAGE (INITIAL 64K);",
			want: `.*STORAGE on index i: Ptah models PCTFREE and INITRANS, not STORAGE; declare the index without it`},
		{name: "another option among them", sql: "CREATE TABLE t (id NUMBER) PCTFREE 20 LOGGING;",
			want: `.*unsupported table option: LOGGING`},
		{name: "PCTFREE above 99", sql: "CREATE TABLE t (id NUMBER) PCTFREE 100;",
			want: `.*table t: invalid feature value: Oracle PCTFREE 100 is outside 0 to 99`},
		{name: "INITRANS 0 on a table", sql: "CREATE TABLE t (id NUMBER) INITRANS 0;",
			want: `.*table t: invalid feature value: Oracle INITRANS 0 is outside 1 to 255`},
		{name: "INITRANS 1 on an index", sql: "CREATE TABLE t (id NUMBER); CREATE INDEX i ON t (id) INITRANS 1;",
			want: `.*index i: invalid feature value: Oracle INITRANS 1 on an index is outside 2 to 255`},
		{name: "written twice", sql: "CREATE TABLE t (id NUMBER) PCTFREE 10 PCTFREE 20;",
			want: `.*PCTFREE is written twice for table t`},
		{name: "no value", sql: "CREATE TABLE t (id NUMBER) PCTFREE;",
			want: `.*PCTFREE: expected an integer`},
		{name: "after the parts of a unique key", sql: "CREATE TABLE t (id NUMBER, CONSTRAINT u UNIQUE (id) PCTFREE 10);",
			want: `.*PCTFREE after the parts of key u: Oracle reads a key's physical attributes only in a USING INDEX clause, which Ptah does not model; write them on a CREATE INDEX`},
		{name: "after the parts of a primary key", sql: "CREATE TABLE t (id NUMBER, CONSTRAINT p PRIMARY KEY (id) INITRANS 4);",
			want: `.*INITRANS after the parts of key p: .*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			parsed, err := parseOracle(test.sql)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(parsed, qt.IsNil)
		})
	}
}

// TestSQL_RefusalIsACapabilityError lets a caller tell a refused attribute
// from a malformed document.
func TestSQL_RefusalIsACapabilityError(t *testing.T) {
	c := qt.New(t)
	_, err := parseOracle("CREATE TABLE t (id NUMBER) PCTUSED 40;")
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
}

// TestSQL_ClaimsCompleteCoverage pins the claim that makes an Oracle
// document's table without attributes one holding the defaults.
func TestSQL_ClaimsCompleteCoverage(t *testing.T) {
	c := qt.New(t)
	claim, err := oraclephysical.SQL().Coverage(sqlext.CoverageRequest{})
	c.Assert(err, qt.IsNil)
	table := objectidentity.ID{Kind: objectidentity.KindTable, Name: objectidentity.Part{Source: "t", Normalized: "T"}}
	c.Assert(claim.Lookup(oraclephysical.Kind, table).State, qt.Equals, schemaext.Complete)
}
