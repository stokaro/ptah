package foreignkeyscope_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/foreignkeyscope"
)

// described holds orders, unqualified, and accounts in the schema audit, and
// declares the schema ledger, which holds no table. AUDIT is an Oracle keyword,
// so Ptah writes the schema audit quoted as "audit", the lower-case account,
// and ledger bare, which Oracle stores as LEDGER.
func described() schemamodel.Database {
	return schemamodel.Database{
		Schemas: []schemamodel.Schema{{Name: "ledger"}},
		Tables: []schemamodel.Table{
			{StructName: "Orders", Name: "orders"},
			{StructName: "Accounts", Name: "accounts", Schema: "audit"},
		},
	}
}

// TestOutside_HappyPath names the schema of a reference into a schema the
// description holds nothing of, on each dialect that accepts such a key. A
// session's default schema, where one is given, is where a table declared
// without a schema is, so the dialect's default schema is then one the
// description holds nothing of; MySQL's description names no database, so a
// session's database changes nothing there.
func TestOutside_HappyPath(t *testing.T) {
	tests := []struct {
		name          string
		dialect       string
		reference     string
		defaultSchema string
		schema        string
	}{
		{name: "mysql", dialect: "mysql", reference: "crm.customers", schema: "crm"},
		{name: "mariadb", dialect: "mariadb", reference: "crm.customers", schema: "crm"},
		{name: "postgres", dialect: "postgres", reference: "crm.customers", schema: "crm"},
		{name: "cockroachdb", dialect: "cockroachdb", reference: "crm.customers", schema: "crm"},
		{name: "oracle", dialect: "oracle", reference: "crm.customers", schema: "crm"},
		{name: "sqlserver", dialect: "sqlserver", reference: "crm.customers", schema: "crm"},
		{name: "sqlserver, a bracketed schema", dialect: "sqlserver", reference: "[crm].customers", schema: "crm"},
		{name: "mysql, public is a database like any other", dialect: "mysql", reference: "public.customers", schema: "public"},
		{name: "mysql compares a database name exactly", dialect: "mysql", reference: "AUDIT.customers", schema: "AUDIT"},
		// Oracle Free 23.26.4, with an account created as "audit": "AUDIT".t
		// answers ORA-00942, so it names another account. AUDIT.t written
		// bare answers ORA-00903, and Ptah quotes a keyword as it is
		// spelled, so it writes this reference "AUDIT".
		{name: "oracle, a keyword schema in upper case", dialect: "oracle", reference: "AUDIT.customers", schema: "AUDIT"},
		{name: "oracle, a keyword schema quoted in upper case", dialect: "oracle", reference: `"AUDIT".customers`, schema: "AUDIT"},
		{name: "oracle, a quoted lower-case account", dialect: "oracle", reference: `"ledger".entries`, schema: "ledger"},
		{name: "postgres, public beside a table the session creates in s2", dialect: "postgres", reference: "public.customers", defaultSchema: "s2", schema: "public"},
		{name: "sqlserver, dbo beside a table the session creates in app", dialect: "sqlserver", reference: "dbo.customers", defaultSchema: "app", schema: "dbo"},
		{name: "mysql, the session's database", dialect: "mysql", reference: "app.customers", defaultSchema: "app", schema: "app"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			schema, outside := foreignkeyscope.Outside(described(), test.dialect, test.reference, test.defaultSchema)

			c.Assert(outside, qt.IsTrue)
			c.Assert(schema, qt.Equals, test.schema)
		})
	}
}

// TestOutside_FailurePath keeps a reference inside the description: an
// unqualified one, one into a schema the description holds a table of, one
// into public on PostgreSQL beside an unqualified table, or into the schema a
// session creates that table in, and any reference on a dialect that does not
// accept a key out of its description.
func TestOutside_FailurePath(t *testing.T) {
	tests := []struct {
		name          string
		dialect       string
		reference     string
		defaultSchema string
	}{
		{name: "unqualified", dialect: "postgres", reference: "customers"},
		{name: "a described schema", dialect: "mysql", reference: "audit.customers"},
		// Oracle Free 23.26.4 reaches an account created as "audit" by
		// "audit".t alone.
		{name: "oracle, a described keyword schema quoted as written", dialect: "oracle", reference: `"audit".customers`},
		{name: "oracle, a declared schema in upper case", dialect: "oracle", reference: "LEDGER.entries"},
		{name: "oracle, a declared schema quoted in upper case", dialect: "oracle", reference: `"LEDGER".entries`},
		{name: "public beside an unqualified table", dialect: "postgres", reference: "public.customers"},
		{name: "public beside an unqualified table on cockroachdb", dialect: "cockroachdb", reference: "public.customers"},
		{name: "yugabytedb", dialect: "yugabytedb", reference: "crm.customers"},
		{name: "sqlserver, a described schema", dialect: "sqlserver", reference: "audit.customers"},
		{name: "sqlserver, dbo beside an unqualified table", dialect: "sqlserver", reference: "dbo.customers"},
		{name: "postgres, s2 beside a table the session creates there", dialect: "postgres", reference: "s2.customers", defaultSchema: "s2"},
		{name: "sqlserver, app beside a table the session creates there", dialect: "sqlserver", reference: "app.customers", defaultSchema: "app"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			schema, outside := foreignkeyscope.Outside(described(), test.dialect, test.reference, test.defaultSchema)

			c.Assert(outside, qt.IsFalse)
			c.Assert(schema, qt.Equals, "")
		})
	}
}

// TestReferences_HappyPath lists a description's keys, the column-declared ones
// before the table constraints, and leaves out every other constraint.
func TestReferences_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := schemamodel.Database{
		Fields: []schemamodel.Field{
			{StructName: "Orders", Name: "id"},
			{StructName: "Orders", Name: "customer_id", Foreign: "crm.customers(id)"},
		},
		Constraints: []schemamodel.Constraint{
			{Name: "orders_total", Type: "CHECK"},
			{Name: "orders_line", Type: "FOREIGN KEY", ForeignTable: "lines"},
		},
	}

	c.Assert(foreignkeyscope.References(database), qt.DeepEquals, []foreignkeyscope.Reference{
		{Declaration: `field "customer_id"`, Table: "crm.customers"},
		{Declaration: `constraint "orders_line"`, Table: "lines"},
	})
}

// TestIntoSchema_HappyPath asks whether a key names a table of the Oracle
// account APP, read as the connection's schema, and whether the description
// declares that table. Every spelling Oracle takes for APP names it, and a
// quoted lower-case "app" is another account.
func TestIntoSchema_HappyPath(t *testing.T) {
	database := schemamodel.Database{Tables: []schemamodel.Table{
		{StructName: "Orders", Name: "orders"},
		{StructName: "Ledger", Name: "ledger", Schema: "APP"},
	}}
	semantics := identifier.ForDialect("oracle")
	own := foreignkeyscope.StoredSchemaKey(semantics, "oracle", "APP")
	tests := []struct {
		name      string
		reference string
		schema    string
		into      bool
		declared  bool
	}{
		{name: "lower case, declared unqualified", reference: "app.orders", schema: own, into: true, declared: true},
		{name: "upper case, declared unqualified", reference: "APP.ORDERS", schema: own, into: true, declared: true},
		{name: "quoted, declared unqualified", reference: `"APP".orders`, schema: own, into: true, declared: true},
		{name: "declared in the schema", reference: "app.ledger", schema: own, into: true, declared: true},
		{name: "not declared", reference: "APP.customers", schema: own, into: true, declared: false},
		{name: "a quoted lower-case account", reference: `"app".orders`, schema: own},
		{name: "a quoted table the fold keeps apart", reference: `APP."orders"`, schema: own, into: true, declared: false},
		{name: "another account", reference: "crm.orders", schema: own},
		{name: "unqualified", reference: "orders", schema: own},
		{name: "no connection schema", reference: "app.orders", schema: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			into, declared := foreignkeyscope.IntoSchema(database, semantics, test.reference, test.schema)

			c.Assert(into, qt.Equals, test.into)
			c.Assert(declared, qt.Equals, test.declared)
		})
	}
}

// TestReferencedSchemaKey_HappyPath keys the schema a reference names as the
// stored account of that spelling keys: on Oracle crm, CRM and "CRM" are one
// account, "crm" another, and on PostgreSQL a schema compares exactly.
func TestReferencedSchemaKey_HappyPath(t *testing.T) {
	tests := []struct {
		name      string
		dialect   string
		reference string
		stored    string
		same      bool
	}{
		{name: "oracle, lower case", dialect: "oracle", reference: "crm.t", stored: "CRM", same: true},
		{name: "oracle, upper case", dialect: "oracle", reference: "CRM.t", stored: "CRM", same: true},
		{name: "oracle, quoted", dialect: "oracle", reference: `"CRM".t`, stored: "CRM", same: true},
		{name: "oracle, quoted lower case", dialect: "oracle", reference: `"crm".t`, stored: "CRM", same: false},
		{name: "oracle, a stored lower-case account", dialect: "oracle", reference: `"crm".t`, stored: "crm", same: true},
		{name: "postgres", dialect: "postgres", reference: "crm.t", stored: "crm", same: true},
		{name: "postgres compares exactly", dialect: "postgres", reference: "CRM.t", stored: "crm", same: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			semantics := identifier.ForDialect(test.dialect)

			got := foreignkeyscope.ReferencedSchemaKey(semantics, test.reference)

			c.Assert(got == foreignkeyscope.StoredSchemaKey(semantics, test.dialect, test.stored), qt.Equals, test.same)
		})
	}
}

// TestReferencedSchemaKey_FailurePath answers no schema for a reference that
// names none.
func TestReferencedSchemaKey_FailurePath(t *testing.T) {
	c := qt.New(t)

	got := foreignkeyscope.ReferencedSchemaKey(identifier.ForDialect("oracle"), "orders")

	c.Assert(got, qt.Equals, "")
}

// TestIntoTableOf_NamesATableOutOfScope finds the table a reference names
// among the tables a read holds out of scope, with an unqualified name in the
// connection's schema.
func TestIntoTableOf_NamesATableOutOfScope(t *testing.T) {
	tests := []struct {
		name, dialect, reference, current string
		tables                            []string
	}{
		{name: "unqualified, in the connection's schema", dialect: "mysql", reference: "t1", current: "app", tables: []string{"app.t1"}},
		{name: "qualified", dialect: "mysql", reference: "app.t1", current: "app", tables: []string{"app.t1"}},
		{name: "qualified, read with no schema", dialect: "mysql", reference: "app.t1", current: "app", tables: []string{"t1"}},
		{name: "another schema the read holds", dialect: "postgres", reference: "crm.customers", current: "public", tables: []string{"crm.customers"}},
		{name: "oracle folds an unquoted name", dialect: "oracle", reference: "app.t1", current: "APP", tables: []string{"APP.T1"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(foreignkeyscope.IntoTableOf(test.dialect, test.reference, test.current, test.tables), qt.IsTrue)
		})
	}
}

// TestIntoTableOf_NamesNoTableOutOfScope leaves a reference to any other table
// to the refusals, including an unqualified one on a connection that names no
// schema, where the read cannot say which schema it is in.
func TestIntoTableOf_NamesNoTableOutOfScope(t *testing.T) {
	tests := []struct {
		name, dialect, reference, current string
		tables                            []string
	}{
		{name: "nothing out of scope", dialect: "mysql", reference: "t1", current: "app"},
		{name: "another table", dialect: "mysql", reference: "t2", current: "app", tables: []string{"app.t1"}},
		{name: "another schema", dialect: "mysql", reference: "crm.t1", current: "app", tables: []string{"app.t1"}},
		{name: "unqualified on a whole server", dialect: "mysql", reference: "t1", tables: []string{"app.t1"}},
		{name: "unqualified, where neither side names a schema", dialect: "mysql", reference: "t1", tables: []string{"t1"}},
		{name: "mysql compares a table name exactly", dialect: "mysql", reference: "T1", current: "app", tables: []string{"app.t1"}},
		{name: "oracle keeps a quoted name apart", dialect: "oracle", reference: `app."t1"`, current: "APP", tables: []string{"APP.T1"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(foreignkeyscope.IntoTableOf(test.dialect, test.reference, test.current, test.tables), qt.IsFalse)
		})
	}
}

// TestHeldTarget_HappyPath names the table a key the database holds
// references. A SQL Server read that covers no particular schema writes dbo.u
// as u, and a lookup or an add-back that resolves a bare u in the session's
// default schema finds app.u for a user whose default schema is app, so the
// target is qualified with dbo. A target the read qualified keeps its schema.
// A dialect with no default schema, one whose read leaves out the
// connection's schema rather than the default one (PostgreSQL), and one that
// takes no schema in a reference (SQLite) keep the bare name. A constraint
// that is not a foreign key has no target.
func TestHeldTarget_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		held    catalog.Constraint
		dialect string
		want    string
	}{
		{
			name:    "a bare target on SQL Server",
			held:    catalog.Constraint{Type: "FOREIGN KEY", ForeignTable: new("u")},
			dialect: "sqlserver",
			want:    "dbo.u",
		},
		{
			name:    "a target the read qualified",
			held:    catalog.Constraint{Type: "FOREIGN KEY", ForeignTable: new("u"), ForeignSchema: "s1"},
			dialect: "sqlserver",
			want:    "s1.u",
		},
		{
			name:    "a dialect with no default schema",
			held:    catalog.Constraint{Type: "FOREIGN KEY", ForeignTable: new("u")},
			dialect: "mysql",
			want:    "u",
		},
		{
			name:    "a dialect whose read leaves out the connection's schema",
			held:    catalog.Constraint{Type: "FOREIGN KEY", ForeignTable: new("u")},
			dialect: "postgres",
			want:    "u",
		},
		{
			name:    "a dialect that cannot qualify a reference",
			held:    catalog.Constraint{Type: "FOREIGN KEY", ForeignTable: new("u")},
			dialect: "sqlite",
			want:    "u",
		},
		{
			name:    "a constraint that is not a foreign key",
			held:    catalog.Constraint{Type: "CHECK"},
			dialect: "sqlserver",
			want:    "",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(foreignkeyscope.HeldTarget(test.held, test.dialect, identifier.ForDialect(test.dialect)), qt.Equals, test.want)
		})
	}
}

// TestHeldTargets_HappyPath qualifies the table each foreign key of a SQL
// Server read references, in a copy: the read the caller holds keeps the
// names it was read with. A read whose dialect leaves out another schema is
// returned as it is.
func TestHeldTargets_HappyPath(t *testing.T) {
	read := func() *catalog.Database {
		return &catalog.Database{Constraints: []catalog.Constraint{
			{Name: "pk_t", Type: "PRIMARY KEY"},
			{Name: "fk_u", Type: "FOREIGN KEY", ForeignTable: new("u")},
			{Name: "fk_s1", Type: "FOREIGN KEY", ForeignTable: new("u"), ForeignSchema: "s1"},
		}}
	}
	t.Run("SQL Server", func(t *testing.T) {
		c := qt.New(t)
		held := read()

		qualified := foreignkeyscope.HeldTargets(held, "sqlserver", identifier.ForDialect("sqlserver"))

		c.Assert(foreignTargets(qualified), qt.DeepEquals, []string{"", "dbo.u", "s1.u"})
		c.Assert(foreignTargets(held), qt.DeepEquals, []string{"", "u", "s1.u"})
	})
	t.Run("PostgreSQL", func(t *testing.T) {
		c := qt.New(t)
		held := read()

		c.Assert(foreignkeyscope.HeldTargets(held, "postgres", identifier.ForDialect("postgres")), qt.Equals, held)
	})
}

// foreignTargets is the table each constraint of database references, "" for
// one that references none.
func foreignTargets(database *catalog.Database) []string {
	targets := make([]string, 0, len(database.Constraints))
	for _, constraint := range database.Constraints {
		targets = append(targets, constraint.QualifiedForeignTableName())
	}
	return targets
}
