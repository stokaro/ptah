package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/mssql/mssqlproperty"
	"ptah.run/engine/builtin"
	"ptah.run/feature/synonym"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// holderStatements lists the column changes of nodes as
// [columnChangeStatements] does, each table created or dropped as `create
// table <name>` or `drop table <name>`, each synonym statement as `<action>
// synonym <schema>.<name>`, and each extended property statement as `<action>
// property <label>`, in plan order.
func holderStatements(nodes []ast.Node) []string {
	var statements []string
	for _, node := range nodes {
		statements = append(statements, columnChangeStatements([]ast.Node{node})...)
		switch node := node.(type) {
		case *ast.CreateTableNode:
			statements = append(statements, "create table "+node.Name)
		case *ast.DropTableNode:
			statements = append(statements, "drop table "+node.Name)
		case *ast.ExtensionStatement:
			switch operation := node.Payload.(type) {
			case *synonym.Operation:
				statements = append(statements, string(operation.Action)+" synonym "+operation.Synonym.Schema+"."+operation.Synonym.Name)
			case *mssqlproperty.Operation:
				statements = append(statements, string(operation.Action)+" property "+operation.Property.Label())
			}
		}
	}
	return statements
}

// synonymFixture is a synonym dbo.t_n_check for dbo.t.
func synonymFixture() synonym.Synonym {
	return synonym.Synonym{Schema: "dbo", Name: "t_n_check", Target: "dbo.t"}
}

// observedSynonyms is the database's synonym of each schema.name for dbo.t.
func observedSynonyms(names ...[2]string) []schemaext.Object {
	objects := make([]schemaext.Object, 0, len(names))
	for _, name := range names {
		objects = append(objects, synonym.ObservedObject(synonym.ObservedSynonym{Synonym: synonym.Synonym{Schema: name[0], Name: name[1], Target: "dbo.t"}}))
	}
	return objects
}

// TestSQLServerCheckBesideASynonymThePlanDrops_HappyPath changes the type of
// n under a CHECK the server named while the schema holds a synonym
// t_n_check, which a declaration that describes every synonym leaves out
// (zsyn4). SQL Server keeps the synonym in the namespace of the schema beside
// the constraints. The plan drops the synonym ahead of the column change, so
// the CHECK takes the plain name, and the rollback creates it again after
// its own column change has dropped t_n_check. Counted as a holder the plan
// keeps, the CHECK is t_n_check1 and the next plan renames it; dropped after
// the column change, the synonym still has the name when the CHECK is added,
// and the ADD fails with error 2714.
//
// Only that synonym moves: the plan drops s2.t_n_check, whose name the CHECK
// does not take in its own schema, and dbo.t_other with the other feature
// removals, after the column change.
func TestSQLServerCheckBesideASynonymThePlanDrops_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := serverNamedCheck("n > 0", false)
	current.FeatureObjects = must.Must(schemaext.NewObjects(observedSynonyms([2]string{"dbo", "t_n_check"}, [2]string{"s2", "t_n_check"}, [2]string{"dbo", "t_other"})...))
	current.FeatureCoverage = must.Must(synonym.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil))
	desired := widenedTable()
	desired.Fields[1].Check = "n > 0"
	desired.FeatureCoverage = must.Must(synonym.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(holderStatements(plan.Forward.Nodes), qt.DeepEquals,
		[]string{"drop synonym dbo.t_n_check", "drop CK__t__n__4AB81AF0", "alter n", "add t_n_check", "drop synonym dbo.t_other", "drop synonym s2.t_n_check"},
	)
	c.Assert(holderStatements(plan.Reverse.Nodes), qt.DeepEquals,
		[]string{"drop t_n_check", "alter n", "add (unnamed)", "create synonym dbo.t_n_check", "create synonym dbo.t_other", "create synonym s2.t_n_check"},
	)
}

// TestSQLServerCheckBesideASynonymThePlanKeeps_HappyPath is the control: the
// declaration keeps the synonym, or does not describe synonyms and leaves it
// to the database, so the synonym holds its name past the plan and the CHECK
// is t_n_check1.
func TestSQLServerCheckBesideASynonymThePlanKeeps_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		objects  []schemaext.Object
		coverage schemaext.Coverage
	}{
		{
			name:     "a declared synonym",
			objects:  []schemaext.Object{synonym.DeclaredObject(synonym.DesiredSynonym{Synonym: synonymFixture()})},
			coverage: must.Must(synonym.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)),
		},
		{name: "a declaration that does not describe synonyms"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := serverNamedCheck("n > 0", false)
			current.FeatureObjects = must.Must(schemaext.NewObjects(synonym.ObservedObject(synonym.ObservedSynonym{Synonym: synonymFixture()})))
			current.FeatureCoverage = must.Must(synonym.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil))
			desired := widenedTable()
			desired.Fields[1].Check = "n > 0"
			desired.FeatureObjects = must.Must(schemaext.NewObjects(test.objects...))
			desired.FeatureCoverage = test.coverage

			plan := planBothWays(c, platform.SQLServer, desired, current)

			c.Assert(holderStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop CK__t__n__4AB81AF0", "alter n", "add t_n_check1"})
			c.Assert(holderStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop t_n_check1", "alter n", "add (unnamed)"})
		})
	}
}

// TestSQLServerCheckBesideAnExtendedPropertyThePlanDrops_HappyPath changes the
// type of n under a CHECK the server named while the schema dbo carries an
// extended property named t_n_check, which a declaration that describes
// every extended property leaves out. A property is not an object of the
// schema and holds no name beside the constraints, though its identity has no
// table parent, so its drop keeps the dependent window, after the column
// change, and the CHECK takes t_n_check.
func TestSQLServerCheckBesideAnExtendedPropertyThePlanDrops_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := serverNamedCheck("n > 0", false)
	current.FeatureObjects = must.Must(schemaext.NewObjects(mssqlproperty.ObservedObject(mssqlproperty.ObservedProperty{
		Property: mssqlproperty.Property{Schema: "dbo", Name: "t_n_check", Value: "held"}, ValueType: "nvarchar",
	})))
	current.FeatureCoverage = must.Must(mssqlproperty.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil))
	desired := widenedTable()
	desired.Fields[1].Check = "n > 0"
	desired.FeatureCoverage = must.Must(mssqlproperty.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(holderStatements(plan.Forward.Nodes), qt.DeepEquals,
		[]string{"drop CK__t__n__4AB81AF0", "alter n", "add t_n_check", "drop property dbo/t_n_check"},
	)
}

// newTableBesideASynonym is a database that holds u and a synonym dbo.name
// for dbo.u, and a declaration that adds a table nt with a CHECK nobody named
// on n, t with a column n_check that references u, or nt with a primary key
// nobody named, and leaves the synonym out of a description of every
// synonym.
func newTableBesideASynonym(name string, table schemamodel.Table, fields ...schemamodel.Field) (*schemamodel.Database, *catalog.Database) {
	current := &catalog.Database{
		Tables: []catalog.Table{{Name: "u", Columns: []catalog.Column{{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true}}}},
		Constraints: []catalog.Constraint{
			{Name: "PK__u__3213E83F", TableName: "u", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}, GeneratedName: true},
		},
		FeatureObjects:  must.Must(schemaext.NewObjects(observedSynonyms([2]string{"dbo", name})...)),
		FeatureCoverage: must.Must(synonym.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}
	desired := &schemamodel.Database{
		Tables:          []schemamodel.Table{{StructName: "U", Name: "u", PrimaryKey: []string{"id"}}, table},
		Fields:          append([]schemamodel.Field{{StructName: "U", Name: "id", Type: "int", Primary: true}}, fields...),
		FeatureCoverage: must.Must(synonym.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}
	return desired, current
}

// TestSQLServerNewTableBesideASynonymThePlanDrops_HappyPath adds a table whose
// constraint takes the name of a synonym the plan drops: the CHECK of nt
// (zsyn5u), the foreign key of t (zfksd), the DEFAULT of nt.n named df_x
// (zdf), or the primary key of nt, under the name the render writes for it
// (zsyn5p). A SQL schema file carries a key
// nobody named on its column, and the rollback's removal of such a table
// lists no constraint, so the name the render derives frees the synonym's. The plan drops the synonym ahead
// of the table, and the rollback creates it again after it drops the table.
// Created in the dependent window, ahead of the table removals, the synonym
// meets the constraint that still holds its name, and the rollback fails with
// error 2714.
func TestSQLServerNewTableBesideASynonymThePlanDrops_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		synonym  string
		table    schemamodel.Table
		fields   []schemamodel.Field
		forward  []string
		rollback []string
	}{
		{
			name: "zsyn5u: a CHECK", synonym: "nt_n_check",
			table: schemamodel.Table{StructName: "N", Name: "nt", PrimaryKey: []string{"id"}},
			fields: []schemamodel.Field{
				{StructName: "N", Name: "id", Type: "int", Primary: true},
				{StructName: "N", Name: "n", Type: "int", Nullable: true, Check: "n > 0"},
			},
			forward:  []string{"drop synonym dbo.nt_n_check", "create table nt"},
			rollback: []string{"drop table nt", "create synonym dbo.nt_n_check"},
		},
		{
			name: "zfksd: a foreign key", synonym: "fk_t_n_check",
			table: schemamodel.Table{StructName: "T", Name: "t", PrimaryKey: []string{"id"}},
			fields: []schemamodel.Field{
				{StructName: "T", Name: "id", Type: "int", Primary: true},
				{StructName: "T", Name: "n_check", Type: "int", Nullable: true, Foreign: "u(id)"},
			},
			forward:  []string{"drop synonym dbo.fk_t_n_check", "create table t", "add fk_t_n_check"},
			rollback: []string{"drop fk_t_n_check", "drop table t", "create synonym dbo.fk_t_n_check"},
		},
		{
			name: "zdf: a DEFAULT named as the synonym", synonym: "df_x",
			table: schemamodel.Table{StructName: "N", Name: "nt", PrimaryKey: []string{"id"}},
			fields: []schemamodel.Field{
				{StructName: "N", Name: "id", Type: "int", Primary: true},
				{StructName: "N", Name: "n", Type: "int", Nullable: true, Default: "0", DefaultSet: true, DefaultConstraintName: "df_x"},
			},
			forward:  []string{"drop synonym dbo.df_x", "create table nt"},
			rollback: []string{"drop table nt", "create synonym dbo.df_x"},
		},
		{
			name: "zsyn5p: a primary key nobody named", synonym: "nt_pkey",
			table:    schemamodel.Table{StructName: "N", Name: "nt", PrimaryKey: []string{"id"}},
			fields:   []schemamodel.Field{{StructName: "N", Name: "id", Type: "int", Primary: true}},
			forward:  []string{"drop synonym dbo.nt_pkey", "create table nt"},
			rollback: []string{"drop table nt", "create synonym dbo.nt_pkey"},
		},
		{
			name: "zsyn5p: a primary key nobody named on its column", synonym: "nt_pkey",
			table:    schemamodel.Table{StructName: "N", Name: "nt"},
			fields:   []schemamodel.Field{{StructName: "N", Name: "id", Type: "int", Primary: true}},
			forward:  []string{"drop synonym dbo.nt_pkey", "create table nt"},
			rollback: []string{"drop table nt", "create synonym dbo.nt_pkey"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := newTableBesideASynonym(test.synonym, test.table, test.fields...)

			plan := planBothWays(c, platform.SQLServer, desired, current)

			c.Assert(holderStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(holderStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}

// holderAndViewStatements is [holderStatements] with each view created or
// dropped as `create view <name>` or `drop view <name>`, in plan order.
func holderAndViewStatements(nodes []ast.Node) []string {
	var statements []string
	for _, node := range nodes {
		statements = append(statements, holderStatements([]ast.Node{node})...)
		switch node := node.(type) {
		case *ast.CreateViewNode:
			statements = append(statements, "create view "+node.Name)
		case *ast.DropViewNode:
			statements = append(statements, "drop view "+node.Name)
		}
	}
	return statements
}

// TestSQLServerSynonymOfADerivedKeyNameTheServerNeverGave_HappyPath drops nt,
// whose primary key the server named PK__nt__3213E83FD94F154F, and adds a
// synonym nt_pkey that a new view v reads (r19). The read lists the key under
// the server's name, so nothing holds nt_pkey: the plan creates the synonym
// ahead of the view and drops the table after it, and the rollback creates
// the table again and drops the synonym in the dependent window. Freed with the
// table, the derived name would hold the synonym's create after the table
// drop, past the view that reads it, and the plan is refused with "create
// after read".
func TestSQLServerSynonymOfADerivedKeyNameTheServerNeverGave_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "u", Columns: []catalog.Column{{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true}}},
			{Name: "nt", Columns: []catalog.Column{{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true}}},
		},
		Constraints: []catalog.Constraint{
			{Name: "PK__u__3213E83F", TableName: "u", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}, GeneratedName: true},
			{Name: "PK__nt__3213E83FD94F154F", TableName: "nt", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}, GeneratedName: true},
		},
		FeatureCoverage: must.Must(synonym.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "U", Name: "u", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{{StructName: "U", Name: "id", Type: "int", Primary: true}},
		Views:  []schemamodel.View{{Name: "v", Body: "SELECT id FROM dbo.nt_pkey"}},
		FeatureObjects: must.Must(schemaext.NewObjects(synonym.DeclaredObject(synonym.DesiredSynonym{
			Synonym: synonym.Synonym{Schema: "dbo", Name: "nt_pkey", Target: "dbo.u"},
		}))),
		FeatureCoverage: must.Must(synonym.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(holderAndViewStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"create synonym dbo.nt_pkey", "create view v", "drop table nt"})
	c.Assert(holderAndViewStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"create table nt", "drop synonym dbo.nt_pkey", "drop view v"})
}

// TestSQLServerKeyAddedBesideASynonymThePlanKeeps_HappyPath adds a primary
// key nobody named to nt, which the database holds without one, beside a
// synonym nt_pkey the declaration keeps (r18). The key takes nt_pkey1, as the
// key of a created table does, and the rollback drops it under that name.
// Under nt_pkey the ADD fails with error 2714 and the migration is left
// dirty.
func TestSQLServerKeyAddedBesideASynonymThePlanKeeps_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{
		Tables: []catalog.Table{
			{Name: "u", Columns: []catalog.Column{{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true}}},
			{Name: "nt", Columns: []catalog.Column{{Name: "id", DataType: "int", IsNullable: "NO"}, {Name: "n", DataType: "int", IsNullable: "YES"}}},
		},
		Constraints: []catalog.Constraint{
			{Name: "PK__u__3213E83F", TableName: "u", Type: "PRIMARY KEY", ColumnName: "id", ColumnNames: []string{"id"}, GeneratedName: true},
		},
		FeatureObjects:  must.Must(schemaext.NewObjects(observedSynonyms([2]string{"dbo", "nt_pkey"})...)),
		FeatureCoverage: must.Must(synonym.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "U", Name: "u", PrimaryKey: []string{"id"}}, {StructName: "N", Name: "nt", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{
			{StructName: "U", Name: "id", Type: "int", Primary: true},
			{StructName: "N", Name: "id", Type: "int", Primary: true},
			{StructName: "N", Name: "n", Type: "int", Nullable: true},
		},
		FeatureObjects: must.Must(schemaext.NewObjects(synonym.DeclaredObject(synonym.DesiredSynonym{
			Synonym: synonym.Synonym{Schema: "dbo", Name: "nt_pkey", Target: "dbo.t"},
		}))),
		FeatureCoverage: must.Must(synonym.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(holderStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"add nt_pkey1"})
	c.Assert(holderStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop nt_pkey1"})
}

// TestSQLServerForeignKeyBesideASynonymThePlanKeeps_HappyPath adds t, whose
// column n_check references u, beside a synonym fk_t_n_check the declaration
// keeps (zfks). The foreign key passes over the synonym's name with a hashed
// suffix, and the rollback drops it under the name its creation carries.
// Dropped under the name the rollback's declaration derives, fk_t_n_check, the
// drop names the synonym and fails.
func TestSQLServerForeignKeyBesideASynonymThePlanKeeps_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, current := newTableBesideASynonym("fk_t_n_check", schemamodel.Table{StructName: "T", Name: "t", PrimaryKey: []string{"id"}},
		schemamodel.Field{StructName: "T", Name: "id", Type: "int", Primary: true},
		schemamodel.Field{StructName: "T", Name: "n_check", Type: "int", Nullable: true, Foreign: "u(id)"},
	)
	desired.FeatureObjects = must.Must(schemaext.NewObjects(synonym.DeclaredObject(synonym.DesiredSynonym{
		Synonym: synonym.Synonym{Schema: "dbo", Name: "fk_t_n_check", Target: "dbo.t"},
	})))

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(holderStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"create table t", "add fk_t_n_check_c4743e2c"})
	c.Assert(holderStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop fk_t_n_check_c4743e2c", "drop table t"})
}

// synonymsOf declares a synonym of each name for dbo.u, in a declaration that
// describes every synonym. The declaration names no schema, as a schema file
// that writes CREATE SYNONYM s does not, so each is in the default one.
func synonymsOf(desired *schemamodel.Database, names ...string) *schemamodel.Database {
	objects := make([]schemaext.Object, 0, len(names))
	for _, name := range names {
		objects = append(objects, synonym.DeclaredObject(synonym.DesiredSynonym{Synonym: synonym.Synonym{Name: name, Target: "dbo.u"}}))
	}
	desired.FeatureObjects = must.Must(schemaext.NewObjects(objects...))
	desired.FeatureCoverage = must.Must(synonym.Coverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil))
	return desired
}

// keyedTables is the catalog of the tables of each name, each with a key id.
func keyedTables(names ...string) *catalog.Database {
	current := &catalog.Database{
		FeatureCoverage: must.Must(synonym.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}
	for _, name := range names {
		current.Tables = append(current.Tables, catalog.Table{Name: name, Columns: []catalog.Column{
			{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "n", DataType: "int", IsNullable: "YES"},
		}})
	}
	return current
}

// keyedDeclaration declares the tables of each name, each with a key id and
// a column n.
func keyedDeclaration(names ...string) *schemamodel.Database {
	desired := &schemamodel.Database{}
	for _, name := range names {
		desired.Tables = append(desired.Tables, schemamodel.Table{StructName: name, Name: name, PrimaryKey: []string{"id"}})
		desired.Fields = append(desired.Fields,
			schemamodel.Field{StructName: name, Name: "id", Type: "int", Primary: true},
			schemamodel.Field{StructName: name, Name: "n", Type: "int", Nullable: true},
		)
	}
	return desired
}

// TestSQLServerSynonymReplacingATableOfItsName_HappyPath drops a table s and
// creates a synonym s, which SQL Server keeps in one namespace of the schema
// (r20). The up drops the table before it creates the synonym, and the down,
// which replaces the synonym with the table, drops the synonym before it
// creates the table. Created first, either fails with error 2714.
func TestSQLServerSynonymReplacingATableOfItsName_HappyPath(t *testing.T) {
	c := qt.New(t)

	plan := planBothWays(c, platform.SQLServer, synonymsOf(keyedDeclaration("u"), "s"), keyedTables("u", "s"))

	c.Assert(holderStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop table s", "create synonym .s"})
	c.Assert(holderStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop synonym .s", "create table s"})
}

// TestSQLServerSynonymReadByAViewTakingTheNameOfACheck_HappyPath drops the
// CHECK s of t and creates a synonym s that a new view v reads (r1). SQL
// Server resolves the names of a view when it creates it, so the synonym has
// to exist before v, and it can exist only once the CHECK is gone. A CHECK has
// no dependents, so the plan drops it ahead of the views. The down drops the
// synonym, which SQL Server lets go while a view reads it, ahead of the CHECK
// that takes its name back, and the view after. Dropped with the other
// constraint removals, after the views, the CHECK holds the name the synonym
// takes, and the plan is refused with "create after read".
func TestSQLServerSynonymReadByAViewTakingTheNameOfACheck_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := keyedTables("u", "t")
	current.Constraints = append(current.Constraints, catalog.Constraint{Name: "s", TableName: "t", Type: "CHECK", ColumnName: "n", ColumnNames: []string{"n"}, CheckClause: new("([n]>(0))")})
	desired := synonymsOf(keyedDeclaration("u", "t"), "s")
	desired.Views = []schemamodel.View{{Name: "v", Body: "SELECT id FROM dbo.s"}}

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(holderAndViewStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop s", "create synonym .s", "create view v"})
	c.Assert(holderAndViewStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop synonym .s", "add s", "drop view v"})
}

// TestSQLServerCheckGivingUpItsNameToASynonymAViewReads_HappyPath is the
// rollback shape (r2): the database holds a synonym t_n_check that a view v
// reads, and the declaration drops both and adds a CHECK t_n_check on t, the
// name the reader of a schema file gives an unnamed CHECK on n. The down
// drops the CHECK ahead of the views, creates the synonym, and then the view.
func TestSQLServerCheckGivingUpItsNameToASynonymAViewReads_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := keyedTables("u", "t")
	current.FeatureObjects = must.Must(schemaext.NewObjects(synonym.ObservedObject(synonym.ObservedSynonym{
		Synonym: synonym.Synonym{Schema: "dbo", Name: "t_n_check", Target: "dbo.u"},
	})))
	current.Views = []catalog.View{{Name: "v", Schema: "dbo", Body: "SELECT id FROM dbo.t_n_check"}}
	desired := synonymsOf(keyedDeclaration("u", "t"))
	desired.Constraints = []schemamodel.Constraint{{StructName: "t", Table: "t", Type: "CHECK", Name: "t_n_check", CheckExpression: "n > 0"}}

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(holderAndViewStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop synonym dbo.t_n_check", "add t_n_check", "drop view dbo.v"})
	c.Assert(holderAndViewStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop t_n_check", "create synonym dbo.t_n_check", "create view dbo.v"})
}

// TestSQLServerSynonymReadByAViewTakingTheNameOfATable_FailurePath replaces a
// table s with a synonym s that a new view v reads (r24). The view has to
// follow the synonym, and the synonym the drop of the table, which runs after
// the views; the plan refuses, names the view and says to make the change in
// two steps, rather than reporting the contradiction it cannot schedule.
func TestSQLServerSynonymReadByAViewTakingTheNameOfATable_FailurePath(t *testing.T) {
	c := qt.New(t)
	desired := synonymsOf(keyedDeclaration("u"), "s")
	desired.Views = []schemamodel.View{{Name: "v", Body: "SELECT id FROM dbo.s"}}
	current := keyedTables("u", "s")
	runtime := must.Must(builtin.New())
	caps := capability.ForDialect(platform.SQLServer)
	diff := must.Must(schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
		catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: caps}, nil, runtime))

	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
	})

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `error planning forward migration: invalid schema diff: the plan creates synonym dbo\.s, which view dbo\.v reads, `+
		`but frees its name only after view dbo\.v is in place, so no order creates synonym dbo\.s before its reader; `+
		`make the change in two steps, two migrations or two applies, the first removing what holds the name and the second creating synonym dbo\.s`)
	c.Assert(plan, qt.IsNil)
}

// TestSQLServerCheckDroppedAheadOnceUnderATypeChange_HappyPath widens n under
// the CHECK s, which the declaration drops for a synonym s that a new view v
// reads. The column change drops the CHECK ahead of itself, ahead of the
// views, so the plan drops it once. Dropped again ahead of the views, it ran a
// second ALTER TABLE [dbo].[t] DROP CONSTRAINT IF EXISTS [s], harmless only
// because of IF EXISTS (stokaro/ptah#7465).
func TestSQLServerCheckDroppedAheadOnceUnderATypeChange_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := keyedTables("u", "t")
	current.Constraints = append(current.Constraints, catalog.Constraint{Name: "s", TableName: "t", Type: "CHECK", ColumnName: "n", ColumnNames: []string{"n"}, CheckClause: new("([n]>(0))")})
	desired := synonymsOf(keyedDeclaration("u", "t"), "s")
	desired.Fields[3].Type = "bigint"
	desired.Views = []schemamodel.View{{Name: "v", Body: "SELECT id FROM dbo.s"}}

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(desired.Fields[3].StructName+"."+desired.Fields[3].Name, qt.Equals, "t.n")
	c.Assert(holderAndViewStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop s", "alter n", "create synonym .s", "create view v"})
	c.Assert(holderAndViewStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop synonym .s", "alter n", "add s", "drop view v"})
}

// TestSQLServerCheckOfADroppedTableGoesWithItsTable_HappyPath drops the table
// x, whose CHECK s gives up its name to a declared synonym s. The comparison
// lists the CHECK among the removals, but it goes with its table, and the
// synonym follows the table's drop. Dropped ahead of the views, as a CHECK of
// a kept table is, it would add an ALTER TABLE [x] DROP CONSTRAINT [s] that
// the DROP TABLE makes needless.
func TestSQLServerCheckOfADroppedTableGoesWithItsTable_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := keyedTables("u", "x")
	current.Constraints = append(current.Constraints, catalog.Constraint{Name: "s", TableName: "x", Type: "CHECK", ColumnName: "n", ColumnNames: []string{"n"}, CheckClause: new("([n]>(0))")})

	plan := planBothWays(c, platform.SQLServer, synonymsOf(keyedDeclaration("u"), "s"), current)

	c.Assert(holderAndViewStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop table x", "create synonym .s"})
	c.Assert(holderAndViewStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop synonym .s", "create table x", "add s"})
}

// TestSQLServerRollbackOfASynonymReplacedByATable_FailurePath replaces a
// synonym s that a view v reads with a table s and drops the view. The
// forward plan applies; its rollback has to create the synonym again ahead
// of the view, while the table holds the name until the removals, after the
// views. The refusal says the rollback cannot be planned and words the change
// as the user wrote it, a removal of the synonym, with a remedy whose steps
// each have a rollback: worded for a forward plan, it named the creation of
// the synonym the change drops and asked for migrations that `schema apply`
// does not write, behind a feature step identifier (stokaro/ptah#7463).
func TestSQLServerRollbackOfASynonymReplacedByATable_FailurePath(t *testing.T) {
	c := qt.New(t)
	current := keyedTables("u")
	current.FeatureObjects = must.Must(schemaext.NewObjects(synonym.ObservedObject(synonym.ObservedSynonym{
		Synonym: synonym.Synonym{Schema: "dbo", Name: "s", Target: "dbo.u"},
	})))
	current.Views = []catalog.View{{Name: "v", Schema: "dbo", Body: "SELECT id FROM dbo.s"}}
	desired := synonymsOf(keyedDeclaration("u", "s"))
	runtime := must.Must(builtin.New())
	caps := capability.ForDialect(platform.SQLServer)
	diff := must.Must(schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
		catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: caps}, nil, runtime))

	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.SQLServer, Capabilities: caps,
	})

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
	c.Assert(err, qt.ErrorMatches, `error planning reverse migration: invalid schema diff: the change removes synonym dbo\.s, and its rollback cannot be planned: `+
		`the rollback creates synonym dbo\.s again, which view dbo\.v reads, but frees its name only after view dbo\.v is in place, `+
		`so no order creates synonym dbo\.s before its reader; make the change in two steps, two migrations or two applies, `+
		`the first changing or removing view dbo\.v and the second removing synonym dbo\.s`)
	c.Assert(plan, qt.IsNil)
}

// heldForeignKeyS holds u, and t with a column uid and the foreign key s over
// it to u.
func heldForeignKeyS() *catalog.Database {
	current := keyedTables("u", "t")
	current.Tables[1].Columns = append(current.Tables[1].Columns, catalog.Column{Name: "uid", DataType: "int", IsNullable: "YES"})
	current.Constraints = []catalog.Constraint{{
		Name: "s", TableName: "t", Type: "FOREIGN KEY", ColumnName: "uid", ColumnNames: []string{"uid"},
		ForeignTable: new("u"), ForeignColumn: new("id"), ForeignColumns: []string{"id"},
	}}
	return current
}

// TestSQLServerForeignKeyGivingUpItsNameToASynonymAViewReads_HappyPath drops
// the foreign key s of t and creates a synonym s that a new view v reads. A
// foreign key has no dependents, so the up drops it ahead of the views,
// creates the synonym, and then the view; the rollback drops the synonym and
// adds the key back. Dropped with the other constraint removals, after the
// views, the key held the name until after the view, and the plan was refused
// with "no order creates synonym dbo.s before its reader" (stokaro/ptah#7462).
// Where the column under the key changes its type too, the key is dropped
// once, ahead of the column change.
func TestSQLServerForeignKeyGivingUpItsNameToASynonymAViewReads_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		uidType  string
		forward  []string
		rollback []string
	}{
		{
			name:     "the column kept",
			uidType:  "int",
			forward:  []string{"drop s", "create synonym .s", "create view v"},
			rollback: []string{"drop synonym .s", "add s", "drop view v"},
		},
		{
			name:     "the column widened",
			uidType:  "bigint",
			forward:  []string{"drop s", "alter uid", "create synonym .s", "create view v"},
			rollback: []string{"drop synonym .s", "alter uid", "add s", "drop view v"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := synonymsOf(keyedDeclaration("u", "t"), "s")
			desired.Fields = append(desired.Fields, schemamodel.Field{StructName: "t", Name: "uid", Type: test.uidType, Nullable: true})
			desired.Views = []schemamodel.View{{Name: "v", Body: "SELECT id FROM dbo.s"}}

			plan := planBothWays(c, platform.SQLServer, desired, heldForeignKeyS())

			c.Assert(holderAndViewStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(holderAndViewStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}

// TestSQLServerForeignKeyTakingTheNameOfASynonymAViewReads_HappyPath is the
// rollback shape: the database holds a synonym s that a view v reads, and the
// declaration drops both and adds a foreign key s on t. The down drops the key
// ahead of the views, creates the synonym, and then the view
// (stokaro/ptah#7462).
func TestSQLServerForeignKeyTakingTheNameOfASynonymAViewReads_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := keyedTables("u", "t")
	current.Tables[1].Columns = append(current.Tables[1].Columns, catalog.Column{Name: "uid", DataType: "int", IsNullable: "YES"})
	current.FeatureObjects = must.Must(schemaext.NewObjects(synonym.ObservedObject(synonym.ObservedSynonym{
		Synonym: synonym.Synonym{Schema: "dbo", Name: "s", Target: "dbo.u"},
	})))
	current.Views = []catalog.View{{Name: "v", Schema: "dbo", Body: "SELECT id FROM dbo.s"}}
	desired := synonymsOf(keyedDeclaration("u", "t"))
	desired.Fields = append(desired.Fields, schemamodel.Field{StructName: "t", Name: "uid", Type: "int", Nullable: true, Foreign: "u(id)", ForeignKeyName: "s"})

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(holderAndViewStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop synonym dbo.s", "add s", "drop view dbo.v"})
	c.Assert(holderAndViewStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop s", "create synonym dbo.s", "create view dbo.v"})
}
