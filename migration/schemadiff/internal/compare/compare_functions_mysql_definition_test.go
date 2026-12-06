package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/migration/schemadiff/internal/compare"
)

// TestFunctionDefinitions_MySQLComparesTheRoutineComment pins that a MySQL or
// MariaDB routine whose comment differs is a changed routine. The comment is a
// characteristic of CREATE FUNCTION there, so the plan creates the routine
// again to change it; compared nowhere, a declared comment was never written.
// PostgreSQL keeps its comment in a statement of its own and is the control.
func TestFunctionDefinitions_MySQLComparesTheRoutineComment(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		want    map[string]string
	}{
		{name: "mysql", dialect: "mysql", want: map[string]string{"comment": "old note -> new note"}},
		{name: "mariadb", dialect: "mariadb", want: map[string]string{"comment": "old note -> new note"}},
		{name: "postgres", dialect: "postgres", want: make(map[string]string)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := compare.FunctionDefinitionsWithDialect(
				schemamodel.Function{Name: "f", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 1", Comment: "new note"},
				catalog.Function{Name: "f", Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 1", Comment: "old note"},
				test.dialect,
			)
			c.Assert(diff.Changes, qt.DeepEquals, test.want)
		})
	}
}

// TestFunctionDefinitions_MySQLReadsAParameterNameWrittenEitherWay pins that
// a parameter the reader writes between backquotes, because its name needs
// them, matches the declaration that wrote it so, and that a needless quote in
// a declaration matches the bare name the reader writes.
func TestFunctionDefinitions_MySQLReadsAParameterNameWrittenEitherWay(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		read     string
	}{
		{name: "a needed quote", declared: "`p``q` INT, `select` INT", read: "`p``q` int, `select` int"},
		{name: "a needless quote", declared: "`a` INT", read: "a int"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := compare.FunctionDefinitionsWithDialect(
				schemamodel.Function{Name: "f", Parameters: test.declared, Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 1"},
				catalog.Function{Name: "f", Parameters: test.read, Returns: "int", Volatility: "IMMUTABLE", Body: "RETURN 1"},
				"mysql",
			)
			c.Assert(diff.Changes, qt.DeepEquals, make(map[string]string))
		})
	}
}

// TestFunctionDefinitions_MySQLComparesTheReturnedCharacterSet pins that the
// character set a declared result names is compared with the one the reader
// writes after the type, so a function returning latin1 is not read as one
// returning the database's character set, and CHARACTER SET and CHARSET are
// one clause.
func TestFunctionDefinitions_MySQLComparesTheReturnedCharacterSet(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		read     string
		want     map[string]string
	}{
		{name: "the same character set", declared: "VARCHAR(10) CHARACTER SET latin1", read: "varchar(10) charset latin1", want: make(map[string]string)},
		{
			name: "the database's character set read", declared: "varchar(10) charset latin1", read: "varchar(10)",
			want: map[string]string{"returns": "varchar(10) -> varchar(10) charset latin1"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := compare.FunctionDefinitionsWithDialect(
				schemamodel.Function{Name: "f", Returns: test.declared, Volatility: "IMMUTABLE", Body: "RETURN 'a'"},
				catalog.Function{Name: "f", Returns: test.read, Volatility: "IMMUTABLE", Body: "RETURN 'a'"},
				"mysql",
			)
			c.Assert(diff.Changes, qt.DeepEquals, test.want)
		})
	}
}

// TestFunctionDefinitions_MySQLComparesTheDataAccess pins that a routine whose
// data access differs, where the volatility does not imply it, is a changed
// routine, and that a declaration spelling it in another case or spacing is
// the same routine. Compared nowhere, a procedure declared MODIFIES SQL DATA
// stayed READS SQL DATA.
func TestFunctionDefinitions_MySQLComparesTheDataAccess(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		read     string
		want     map[string]string
	}{
		{name: "the same", declared: "modifies  sql data", read: "MODIFIES SQL DATA", want: make(map[string]string)},
		{name: "declared", declared: "MODIFIES SQL DATA", read: "", want: map[string]string{"data_access": " -> MODIFIES SQL DATA"}},
		{name: "read", declared: "", read: "CONTAINS SQL", want: map[string]string{"data_access": "CONTAINS SQL -> "}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := compare.FunctionDefinitionsWithDialect(
				schemamodel.Function{Name: "p", Kind: "procedure", Volatility: "VOLATILE", DataAccess: test.declared, Body: "SELECT 1"},
				catalog.Function{Name: "p", Kind: "procedure", Volatility: "VOLATILE", DataAccess: test.read, Body: "SELECT 1"},
				"mysql",
			)
			c.Assert(diff.Changes, qt.DeepEquals, test.want)
		})
	}
}
