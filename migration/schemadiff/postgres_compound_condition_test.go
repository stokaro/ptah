package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// accountsDeclared declares public.accounts with the columns id, n, a, s and
// f, the default default on d where it is not empty, and checks.
func accountsDeclared(defaultExpr string, checks ...schemamodel.Constraint) *schemamodel.Database {
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "accounts", Name: "accounts"}},
		Fields: []schemamodel.Field{
			{StructName: "accounts", Name: "id", Type: "INTEGER", Primary: true},
			{StructName: "accounts", Name: "n", Type: "INTEGER", Nullable: true},
			{StructName: "accounts", Name: "a", Type: "INTEGER", Nullable: true},
			{StructName: "accounts", Name: "s", Type: "TEXT", Nullable: true},
			{StructName: "accounts", Name: "f", Type: "BOOLEAN", Nullable: true},
		},
		Constraints: checks,
	}
	if defaultExpr != "" {
		desired.Fields = append(desired.Fields, schemamodel.Field{
			StructName: "accounts", Name: "d", Type: "INTEGER", Nullable: true, DefaultExpr: defaultExpr,
		})
	}
	return desired
}

// accountsHeld is the read of public.accounts on PostgreSQL 18, with the
// default stored on d where it is not empty, and checks.
func accountsHeld(storedDefault string, checks ...catalog.Constraint) *catalog.Database {
	column := func(name, dataType string) catalog.Column {
		return catalog.Column{Name: name, DataType: dataType, UDTName: dataType, IsNullable: "YES"}
	}
	table := catalog.Table{Name: "accounts", Schema: "public", Type: "BASE TABLE", Columns: []catalog.Column{
		{Name: "id", DataType: "integer", UDTName: "int4", IsNullable: "NO", IsPrimaryKey: true},
		column("n", "integer"), column("a", "integer"), column("s", "text"), column("f", "boolean"),
	}}
	if storedDefault != "" {
		held := column("d", "integer")
		held.ColumnDefault = new(storedDefault)
		table.Columns = append(table.Columns, held)
	}
	for i := range checks {
		checks[i].TableName, checks[i].Schema, checks[i].Type = "accounts", "public", "CHECK"
	}
	return &catalog.Database{Tables: []catalog.Table{table}, Constraints: checks}
}

// postgresCompoundConditions are CHECK conditions declared as an author
// writes them, beside the condition PostgreSQL 18 stores for each and the
// name it gives the CHECK when the declaration names none.
var postgresCompoundConditions = []struct {
	name     string
	declared string
	stored   string
	held     string
}{
	{name: "AND", declared: "n > 0 AND n < 100", stored: "((n > 0) AND (n < 100))", held: "accounts_n_check"},
	{
		name: "AND inside OR", declared: "n > 0 OR n IS NULL AND n <> 5",
		stored: "((n > 0) OR ((n IS NULL) AND (n <> 5)))", held: "accounts_n_check",
	},
	{name: "NOT", declared: "NOT n = 5 AND a > 0", stored: "((NOT (n = 5)) AND (a > 0))", held: "accounts_check"},
	{name: "IS NULL", declared: "n IS NULL OR n > 1", stored: "((n IS NULL) OR (n > 1))", held: "accounts_n_check"},
	{
		name: "BETWEEN", declared: "n BETWEEN 1 AND 10 OR n IS NULL",
		stored: "(((n >= 1) AND (n <= 10)) OR (n IS NULL))", held: "accounts_n_check",
	},
	{
		name: "IN", declared: "n IN (1, 2, 3) OR a > 0",
		stored: "((n = ANY (ARRAY[1, 2, 3])) OR (a > 0))", held: "accounts_check",
	},
	{
		name: "LIKE", declared: "s LIKE 'a%' OR s IS NULL",
		stored: "((s ~~ 'a%'::text) OR (s IS NULL))", held: "accounts_s_check",
	},
	{
		name: "a cast", declared: "n::text <> '' AND a > 0",
		stored: "(((n)::text <> ''::text) AND (a > 0))", held: "accounts_check",
	},
}

// TestCompare_PostgreSQLCompoundCheck_HappyPath compares each declared CHECK
// with the CHECK PostgreSQL 18 stores for it, with no server to ask: named,
// and unnamed in the file, with a name Ptah derived that no held CHECK has,
// against the name the server gave it. Nothing is planned. Compared as text,
// every one is dropped and added again on every run (stokaro/ptah#7357).
func TestCompare_PostgreSQLCompoundCheck_HappyPath(t *testing.T) {
	for _, test := range postgresCompoundConditions {
		t.Run(test.name+", named", func(t *testing.T) {
			c := qt.New(t)
			declared := accountsDeclared("", schemamodel.Constraint{
				StructName: "accounts", Name: "ck", Type: "CHECK", Table: "accounts", CheckExpression: test.declared,
			})

			diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), declared,
				accountsHeld("", catalog.Constraint{Name: "ck", CheckClause: new(test.stored)}),
				postgresInfo(), nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
			c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
		})
		t.Run(test.name+", unnamed", func(t *testing.T) {
			c := qt.New(t)
			declared := accountsDeclared("", schemamodel.Constraint{
				StructName: "accounts", Name: "accounts_check_2", NameDerived: true, Type: "CHECK", Table: "accounts",
				CheckExpression: test.declared,
			})

			diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), declared,
				accountsHeld("", catalog.Constraint{Name: test.held, CheckClause: new(test.stored)}),
				postgresInfo(), nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
			c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
		})
	}
}

// TestCompare_PostgreSQLCompoundCheck_AnotherCondition is the control: a
// condition that differs from the stored one in a bound, or in its grouping,
// plans the CHECK added and the held one dropped.
func TestCompare_PostgreSQLCompoundCheck_AnotherCondition(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		stored   string
	}{
		{name: "another bound", declared: "n > 0 AND n < 101", stored: "((n > 0) AND (n < 100))"},
		{name: "another grouping", declared: "(n > 0 OR n IS NULL) AND n <> 5", stored: "((n > 0) OR ((n IS NULL) AND (n <> 5)))"},
		{name: "another list", declared: "n IN (1, 2, 4) OR a > 0", stored: "((n = ANY (ARRAY[1, 2, 3])) OR (a > 0))"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := accountsDeclared("", schemamodel.Constraint{
				StructName: "accounts", Name: "ck", Type: "CHECK", Table: "accounts", CheckExpression: test.declared,
			})

			diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), declared,
				accountsHeld("", catalog.Constraint{Name: "ck", CheckClause: new(test.stored)}),
				postgresInfo(), nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded.Names(), qt.DeepEquals, []string{"ck"})
			c.Assert(diff.ConstraintsRemoved.Names(), qt.DeepEquals, []string{"ck"})
		})
	}
}

// TestCompare_PostgreSQLListOverCastElements_HappyPath compares a declared IN
// with what PostgreSQL 18.1 stores for it on a column whose type makes the
// server cast each element, or the column, measured with pg_get_constraintdef.
// The cast is not in the declaration, and taking it away to call two lists one
// would read i IN (1.5::int, 2.5::int) as i IN (1.5, 2.5), so a pair whose
// lists are one without the casts is not compared and nothing is planned.
// Compared with the casts, the CHECK is dropped and added again on every run
// (stokaro/ptah#7357).
func TestCompare_PostgreSQLListOverCastElements_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		declaredType string
		heldType     string
		udt          string
		declared     string
		stored       string
	}{
		{
			name: "numeric", declaredType: "NUMERIC", heldType: "numeric", udt: "numeric",
			declared: "x IN (1, 2)", stored: "(x = ANY (ARRAY[(1)::numeric, (2)::numeric]))",
		},
		{
			name: "char(n)", declaredType: "CHAR(3)", heldType: "character", udt: "bpchar",
			declared: "x IN ('a', 'b')", stored: "(x = ANY (ARRAY['a'::bpchar, 'b'::bpchar]))",
		},
		{
			name: "varchar", declaredType: "VARCHAR(5)", heldType: "character varying", udt: "varchar",
			declared: "x IN ('a', 'b')",
			stored:   "((x)::text = ANY ((ARRAY['a'::character varying, 'b'::character varying])::text[]))",
		},
		{
			name: "an enum", declaredType: "mood", heldType: "USER-DEFINED", udt: "mood",
			declared: "x IN ('a', 'b')", stored: "(x = ANY (ARRAY['a'::mood, 'b'::mood]))",
		},
		{
			name: "a domain over integer", declaredType: "dn", heldType: "integer", udt: "int4",
			declared: "x IN (1, 2)", stored: "((x)::integer = ANY (ARRAY[1, 2]))",
		},
		{
			name: "elements the declaration casts", declaredType: "INTEGER", heldType: "integer", udt: "int4",
			declared: "x IN (1.5::int, 2.5::int)", stored: "(x = ANY (ARRAY[(1.5)::integer, (2.5)::integer]))",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "typed", Name: "typed"}},
				Fields: []schemamodel.Field{
					{StructName: "typed", Name: "id", Type: "INTEGER", Primary: true},
					{StructName: "typed", Name: "x", Type: test.declaredType, Nullable: true},
				},
				Constraints: []schemamodel.Constraint{{
					StructName: "typed", Name: "ck", Type: "CHECK", Table: "typed", CheckExpression: test.declared,
				}},
			}
			held := &catalog.Database{
				Tables: []catalog.Table{{Name: "typed", Schema: "public", Type: "BASE TABLE", Columns: []catalog.Column{
					{Name: "id", DataType: "integer", UDTName: "int4", IsNullable: "NO", IsPrimaryKey: true},
					{Name: "x", DataType: test.heldType, UDTName: test.udt, IsNullable: "YES"},
				}}},
				Constraints: []catalog.Constraint{{
					Name: "ck", TableName: "typed", Schema: "public", Type: "CHECK", CheckClause: new(test.stored),
				}},
			}

			diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), declared, held, postgresInfo(), nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
			c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
		})
	}
}

// TestCompare_PostgreSQLListOverCastElements_AnotherList is the control of
// [TestCompare_PostgreSQLListOverCastElements_HappyPath]: a declared list that
// differs from the stored one in an element, with the casts PostgreSQL 18 and
// CockroachDB 26.4 add to each element or to the column, plans the CHECK
// again. Read with the casts, the two lists said nothing about each other,
// and the change was not planned (stokaro/ptah#7435).
func TestCompare_PostgreSQLListOverCastElements_AnotherList(t *testing.T) {
	tests := []struct {
		name         string
		declaredType string
		heldType     string
		udt          string
		declared     string
		stored       string
	}{
		{
			name: "numeric", declaredType: "NUMERIC", heldType: "numeric", udt: "numeric",
			declared: "x IN (1, 3)", stored: "(x = ANY (ARRAY[(1)::numeric, (2)::numeric]))",
		},
		{
			name: "char(n)", declaredType: "CHAR(3)", heldType: "character", udt: "bpchar",
			declared: "x IN ('a', 'c')", stored: "(x = ANY (ARRAY['a'::bpchar, 'b'::bpchar]))",
		},
		{
			name: "varchar", declaredType: "VARCHAR(5)", heldType: "character varying", udt: "varchar",
			declared: "x IN ('a', 'c')",
			stored:   "((x)::text = ANY ((ARRAY['a'::character varying, 'b'::character varying])::text[]))",
		},
		{
			name: "an enum", declaredType: "mood", heldType: "USER-DEFINED", udt: "mood",
			declared: "x IN ('a', 'c')", stored: "(x = ANY (ARRAY['a'::mood, 'b'::mood]))",
		},
		{
			name: "an enum on CockroachDB", declaredType: "mood", heldType: "USER-DEFINED", udt: "mood",
			declared: "x IN ('a', 'c')", stored: "(x IN ('a'::public.mood, 'b'::public.mood))",
		},
		{
			name: "char(n) on CockroachDB", declaredType: "CHAR(3)", heldType: "character", udt: "bpchar",
			declared: "x IN ('a', 'c')", stored: "(x IN ('a'::text, 'b'::text))",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "typed", Name: "typed"}},
				Fields: []schemamodel.Field{
					{StructName: "typed", Name: "id", Type: "INTEGER", Primary: true},
					{StructName: "typed", Name: "x", Type: test.declaredType, Nullable: true},
				},
				Constraints: []schemamodel.Constraint{{
					StructName: "typed", Name: "ck", Type: "CHECK", Table: "typed", CheckExpression: test.declared,
				}},
			}
			held := &catalog.Database{
				Tables: []catalog.Table{{Name: "typed", Schema: "public", Type: "BASE TABLE", Columns: []catalog.Column{
					{Name: "id", DataType: "integer", UDTName: "int4", IsNullable: "NO", IsPrimaryKey: true},
					{Name: "x", DataType: test.heldType, UDTName: test.udt, IsNullable: "YES"},
				}}},
				Constraints: []catalog.Constraint{{
					Name: "ck", TableName: "typed", Schema: "public", Type: "CHECK", CheckClause: new(test.stored),
				}},
			}

			diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), declared, held, postgresInfo(), nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded, qt.HasLen, 1)
			c.Assert(diff.ConstraintsRemoved, qt.HasLen, 1)
		})
	}
}

// TestCompare_PostgreSQLDerivedNameMeetsAnotherCondition declares two
// unlabeled CHECKs: the first takes accounts_check, the name PostgreSQL 18
// gave the CHECK over n and a that the second declares. Each pairs with the
// CHECK of its condition, so nothing is planned. Paired by name, the plan
// drops accounts_check and adds both.
func TestCompare_PostgreSQLDerivedNameMeetsAnotherCondition(t *testing.T) {
	c := qt.New(t)
	declared := accountsDeclared("",
		schemamodel.Constraint{
			StructName: "accounts", Name: "accounts_check", NameDerived: true, Type: "CHECK", Table: "accounts",
			CheckExpression: "n > 0 AND n < 100",
		},
		schemamodel.Constraint{
			StructName: "accounts", Name: "accounts_check_2", NameDerived: true, Type: "CHECK", Table: "accounts",
			CheckExpression: "n IN (1, 2, 3) OR a > 0",
		},
	)

	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), declared,
		accountsHeld("",
			catalog.Constraint{Name: "accounts_check", CheckClause: new("((n = ANY (ARRAY[1, 2, 3])) OR (a > 0))")},
			catalog.Constraint{Name: "accounts_n_check", CheckClause: new("((n > 0) AND (n < 100))")},
		),
		postgresInfo(), nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ConstraintsAdded, qt.HasLen, 0)
	c.Assert(diff.ConstraintsRemoved, qt.HasLen, 0)
}

// TestCompare_PostgreSQLDerivedNameMeetsAnotherCondition_Replaced is the
// control: where no CHECK of the declared condition is held, the CHECK that
// met the derived name is dropped and the declared one added under it.
func TestCompare_PostgreSQLDerivedNameMeetsAnotherCondition_Replaced(t *testing.T) {
	c := qt.New(t)
	declared := accountsDeclared("", schemamodel.Constraint{
		StructName: "accounts", Name: "accounts_check", NameDerived: true, Type: "CHECK", Table: "accounts",
		CheckExpression: "n > 0 AND n < 100",
	})

	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), declared,
		accountsHeld("", catalog.Constraint{Name: "accounts_check", CheckClause: new("((n = ANY (ARRAY[1, 2, 3])) OR (a > 0))")}),
		postgresInfo(), nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.ConstraintsAdded.Names(), qt.DeepEquals, []string{"accounts_check"})
	c.Assert(diff.ConstraintsRemoved.Names(), qt.DeepEquals, []string{"accounts_check"})
}

// TestCompare_PostgreSQLCompoundDefault_HappyPath compares an expression
// default with the text PostgreSQL 18 stores for it: the same default.
func TestCompare_PostgreSQLCompoundDefault_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		stored   string
	}{
		{name: "a group the grouping needs", declared: "(1 + 2) * 3", stored: "((1 + 2) * 3)"},
		{name: "a group PostgreSQL adds", declared: "1 + 2 * 3", stored: "(1 + (2 * 3))"},
		{name: "a sequence read", declared: "nextval('s')", stored: "nextval('s'::regclass)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), accountsDeclared(test.declared),
				accountsHeld(test.stored), postgresInfo(), nil, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 0)
		})
	}
}

// TestCompare_PostgreSQLCompoundDefault_AnotherDefault is the control: a
// default grouped another way is another default.
func TestCompare_PostgreSQLCompoundDefault_AnotherDefault(t *testing.T) {
	c := qt.New(t)

	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), accountsDeclared("(1 + 2) * 3"),
		accountsHeld("(1 + (2 * 3))"), postgresInfo(), nil, must.Must(builtin.New()))

	c.Assert(err, qt.IsNil)
	c.Assert(diff.TablesModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
	c.Assert(diff.TablesModified[0].ColumnsModified[0].Changes, qt.DeepEquals,
		map[string]string{"default_expr": "(1 + (2 * 3)) -> (1 + 2) * 3"})
}
