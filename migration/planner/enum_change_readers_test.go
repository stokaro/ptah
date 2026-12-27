package planner_test

import (
	"cmp"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/pgtypeaccess"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// levelPolicy is a policy of the table t with the condition given.
func levelPolicy(using string) schemaext.Object {
	return must.Must(pgpolicy.ObservedPolicyObject(pgpolicy.PolicyRef("", "t", "visible"), pgpolicy.ObservedPolicy{
		Command: pgpolicy.CommandAll, Roles: []pgpolicy.RoleSelector{{Keyword: pgpolicy.Public}}, Using: &using, Composition: pgpolicy.Permissive,
	}))
}

// levelExclusion is an exclusion constraint of the table t with the predicate
// given.
func levelExclusion(where string) schemaext.Object {
	return schemaext.Object{Ref: pgtable.ExclusionRef("t", "apart", identifier.ForDialect("postgres")),
		Value: &pgtable.ObservedExclusion{UsingMethod: "btree", Elements: "id WITH =", WhereCondition: where}}
}

// levelTrigger is a trigger of the table t.
func levelTrigger(event, when string) catalog.Trigger {
	return catalog.Trigger{Name: "tr", Table: "t", Timing: "AFTER", Event: event, ForEach: "ROW", When: when, ExecuteFunction: "tf"}
}

// levelReader is an object of the table host the server recorded as a reader of
// columns of t.
func levelReader(kind catalog.ColumnDependentKind, host string, columns ...string) catalog.ColumnDependent {
	return catalog.ColumnDependent{Table: "t", Kind: kind, Name: "reader", Host: host, Columns: columns}
}

// readersOf is a database whose table t has a column of the enum level, with the
// facets, a further column and the objects given.
type readersOf struct {
	facets      []schemaext.Value
	column      []catalog.Column
	objects     []schemaext.Object
	triggers    []catalog.Trigger
	indexes     []catalog.Index
	constraints []catalog.Constraint
	// recorded reports a server that says what reads a column, and dependents are
	// its answer.
	recorded   bool
	dependents []catalog.ColumnDependent
}

// database is the database, with t1 as a partition of t where t is partitioned.
func (r readersOf) database() *catalog.Database {
	table := heldLevel("t", r.column...)
	table.Facets = must.Must(schemaext.NewFacets(r.facets...))
	partition := heldLevel("t1")
	partition.Facets = must.Must(schemaext.NewFacets(&pgtable.ObservedPartitionMember{Parent: "t", Bound: "FOR VALUES IN (1)"}))
	return &catalog.Database{
		Tables: []catalog.Table{table, partition}, Enums: []catalog.Enum{{Name: "level", Values: []string{"a", "b", "c"}}},
		FeatureObjects: must.Must(schemaext.NewObjects(r.objects...)), Triggers: r.triggers, Indexes: r.indexes, Constraints: r.constraints,
		ColumnDependents: r.dependents, ColumnReadersRead: r.recorded,
	}
}

// TestGenerateSchemaDiffSQL_RefusesAnEnumWhoseColumnIsRead_FailurePath pins the
// refusal for what stops the conversion of a column: PostgreSQL converts no
// column a policy, a trigger or a partition key names, takes no USING for a
// generated column, and creates an exclusion constraint again from a text that
// compares the old type. A reader of one partition is out of reach of a
// statement on the table.
func TestGenerateSchemaDiffSQL_RefusesAnEnumWhoseColumnIsRead_FailurePath(t *testing.T) {
	const compares = "(l = 'a'::level)"
	tests := []struct {
		name     string
		held     readersOf
		declared []schemamodel.Field
		want     string
	}{
		{name: "a policy the server recorded", held: readersOf{recorded: true, dependents: []catalog.ColumnDependent{levelReader(catalog.ColumnDependentPolicy, "t", "id", "l")}},
			want: "policy reader of table t"},
		{name: "a policy of another table", held: readersOf{recorded: true, dependents: []catalog.ColumnDependent{levelReader(catalog.ColumnDependentPolicy, "app.members", "l")}},
			want: "policy reader of table app.members"},
		{name: "a trigger the server recorded", held: readersOf{recorded: true, dependents: []catalog.ColumnDependent{levelReader(catalog.ColumnDependentTrigger, "t", "l")}},
			want: "trigger reader of table t"},
		{name: "a policy by its text alone", held: readersOf{objects: []schemaext.Object{levelPolicy(compares)}}, want: "policy visible of table t"},
		{name: "a trigger on the column by its text alone", held: readersOf{triggers: []catalog.Trigger{levelTrigger("INSERT OR UPDATE OF id, l", "")}}, want: "trigger tr of table t"},
		{name: "a partition key", held: readersOf{facets: []schemaext.Value{&pgtable.ObservedPartition{Type: "LIST", Parts: []pgtable.PartitionPart{{Name: "l"}}}}},
			want: "the partition key of table t"},
		{name: "an expression of a partition key", held: readersOf{facets: []schemaext.Value{&pgtable.ObservedPartition{Type: "RANGE", Parts: []pgtable.PartitionPart{{Expr: compares}}}}},
			want: "the partition key of table t"},
		{name: "an exclusion constraint", held: readersOf{objects: []schemaext.Object{levelExclusion(compares)}}, want: "exclusion constraint apart of table t"},
		{name: "an index of one partition", held: readersOf{indexes: []catalog.Index{levelIndex("t1", "alone", "", false)}}, want: "index alone of partition t1"},
		{name: "a CHECK of one partition", held: readersOf{constraints: []catalog.Constraint{{Name: "ck", TableName: "t1", Type: "CHECK", CheckClause: new(compares)}}},
			want: "CHECK constraint ck of partition t1"},
		{name: "a generated column", held: readersOf{column: []catalog.Column{{Name: "g", DataType: "USER-DEFINED", UDTName: "level", IsNullable: "YES", OrdinalPosition: 3,
			GeneratedExpression: new("'a'::level"), GeneratedKind: "STORED"}}}, want: "generated column g of table t",
			declared: []schemamodel.Field{{StructName: "T", Name: "g", Type: "level", Nullable: true, GeneratedExpression: "'a'::level", GeneratedKind: "STORED"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := enumPlan(c, declaredLevel([]string{"a", "b"}, test.declared...), test.held.database())

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*enum level loses 'c'.* stops it: `+test.want+`; take the enum .* --exclude 'level\[type=enum\]'`)
			c.Assert(got, qt.HasLen, 0)
		})
	}
}

// TestGenerateSchemaDiffSQL_ConvertsAColumnNothingReads_HappyPath is the control:
// the same objects over another column, and the index and the constraint a
// partition has from its parent, stop nothing.
func TestGenerateSchemaDiffSQL_ConvertsAColumnNothingReads_HappyPath(t *testing.T) {
	const compares = "(id > 0)"
	inherited := "(l = 'a'::level)"
	tests := []struct {
		name string
		held readersOf
	}{
		{name: "a policy and a trigger that read another column", held: readersOf{recorded: true, dependents: []catalog.ColumnDependent{
			levelReader(catalog.ColumnDependentPolicy, "t", "id"), levelReader(catalog.ColumnDependentTrigger, "t", "id"),
		}}},
		{name: "a policy whose text has the name and whose record has no column", held: readersOf{recorded: true, objects: []schemaext.Object{levelPolicy("(l = 'a'::level)")}}},
		{name: "a trigger whose text has the name and whose record has no column", held: readersOf{recorded: true, triggers: []catalog.Trigger{levelTrigger("INSERT", "l(new.id)")}}},
		{name: "a policy over a column of the name in another table", held: readersOf{objects: []schemaext.Object{levelPolicy("EXISTS (SELECT 1 FROM members m WHERE m.l = 'x')")}}},
		{name: "a policy that calls a function of the name", held: readersOf{objects: []schemaext.Object{levelPolicy("l(id)")}}},
		{name: "a policy", held: readersOf{objects: []schemaext.Object{levelPolicy(compares)}}},
		{name: "a trigger", held: readersOf{triggers: []catalog.Trigger{levelTrigger("INSERT OR UPDATE OF id", "(new.id > 0)")}}},
		{name: "a trigger on every update", held: readersOf{triggers: []catalog.Trigger{levelTrigger("UPDATE", "")}}},
		{name: "a partition key", held: readersOf{facets: []schemaext.Value{&pgtable.ObservedPartition{Type: "LIST", Parts: []pgtable.PartitionPart{{Name: "id"}}}}}},
		{name: "an exclusion constraint", held: readersOf{objects: []schemaext.Object{levelExclusion(compares)}}},
		{name: "what a partition has from its parent", held: readersOf{constraints: []catalog.Constraint{{Name: "ck", TableName: "t1", Type: "CHECK", CheckClause: &inherited, Inherited: true}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := enumPlan(c, declaredLevel([]string{"a", "b"}), test.held.database())

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Contains, convertLevel)
		})
	}
}

// TestGenerateSchemaDiffSQL_NamesADroppedRoutineByTheOldType_HappyPath pins the
// signature of a routine the plan drops behind the rename. The routine was
// created with the old type, and DROP FUNCTION f(level) finds none.
func TestGenerateSchemaDiffSQL_NamesADroppedRoutineByTheOldType_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := &catalog.Database{Tables: []catalog.Table{heldLevel("t")}, Enums: []catalog.Enum{{Name: "level", Values: []string{"a", "b", "c"}}},
		Functions: []catalog.Function{
			{Name: "f", Parameters: "x level, y integer, z level[]", IdentityArguments: new("x level, y integer, z level[]"), Returns: "integer", Language: "sql", Body: "SELECT 1", Kind: "FUNCTION"},
			{Name: "g", Parameters: "x other.level", IdentityArguments: new("x other.level"), Returns: "integer", Language: "sql", Body: "SELECT 1", Kind: "FUNCTION"},
		}}

	got, err := enumPlan(c, declaredLevel([]string{"a", "b"}), current)

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.Contains, `DROP FUNCTION IF EXISTS "f"(x level__ptah_old, y integer, z level__ptah_old[]);`)
	c.Assert(got, qt.Contains, `DROP FUNCTION IF EXISTS "g"(x other.level);`)
	c.Assert(got[len(got)-1], qt.Equals, dropLevel)
}

// TestGenerateSchemaDiffSQL_RefusesAKeyTheServerCannotConvert_FailurePath pins
// what the capabilities of a server decide. CockroachDB converts no column of
// the primary key, and a column of a secondary index from 26.4.
func TestGenerateSchemaDiffSQL_RefusesAKeyTheServerCannotConvert_FailurePath(t *testing.T) {
	tests := []struct {
		name  string
		caps  capability.Capabilities
		index catalog.Index
		want  string
	}{
		{name: "an index key on 25.4", caps: capability.CockroachDB25(), index: catalog.Index{Name: "by_l", TableName: "t", Columns: []string{"id", "l"}}, want: "index by_l of table t"},
		{name: "a stored column on 26.3", caps: capability.CockroachDB263(), index: catalog.Index{Name: "by_id", TableName: "t", Columns: []string{"id"}, IncludeColumns: []string{"l"}},
			want: "index by_id of table t"},
		{name: "the primary key on 26.4", caps: capability.CockroachDB264(), index: catalog.Index{Name: "t_pkey", TableName: "t", Columns: []string{"l"}, IsPrimary: true, IsUnique: true},
			want: "the primary key of table t"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := indexedLevelPlan(c, platform.CockroachDB, test.caps, test.index)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).* stops it: `+test.want+`; .*`)
		})
	}
}

// TestGenerateSchemaDiffSQL_ConvertsAKeyTheServerConverts_HappyPath is the
// control, with an index whose predicate compares the column beside them: it
// leaves before the conversion on every server.
func TestGenerateSchemaDiffSQL_ConvertsAKeyTheServerConverts_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect string
		caps          capability.Capabilities
		index         catalog.Index
	}{
		{name: "an index key on 26.4", caps: capability.CockroachDB264(), index: catalog.Index{Name: "by_l", TableName: "t", Columns: []string{"l"}}},
		{name: "a predicate on 25.4", caps: capability.CockroachDB25(), index: levelIndex("t", "open", "", false)},
		{name: "another column on 25.4", caps: capability.CockroachDB25(), index: catalog.Index{Name: "by_id", TableName: "t", Columns: []string{"id"}}},
		{name: "the primary key on PostgreSQL", dialect: platform.Postgres, caps: capability.Postgres16(),
			index: catalog.Index{Name: "t_pkey", TableName: "t", Columns: []string{"l"}, IsPrimary: true, IsUnique: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := indexedLevelPlan(c, cmp.Or(test.dialect, platform.CockroachDB), test.caps, test.index)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, convertLevel)
		})
	}
}

// indexedLevelPlan plans the loss of a value for a server with the capabilities
// given, whose table has the index.
func indexedLevelPlan(c *qt.C, dialect string, caps capability.Capabilities, index catalog.Index) (string, error) {
	c.Helper()
	runtime := must.Must(builtin.New())
	current := &catalog.Database{Tables: []catalog.Table{heldLevel("t")}, Enums: []catalog.Enum{{Name: "level", Values: []string{"a", "b", "c"}}}, Indexes: []catalog.Index{index}}
	diff, err := schemadiff.CompareWithDialect(c.Context(), declaredLevel([]string{"a", "b"}), current, dialect, runtime)
	c.Assert(err, qt.IsNil)
	return planner.GenerateSchemaDiffSQLWithOptions(c.Context(), runtime, diff, dialect, planext.Options{Capabilities: caps})
}

// levelAccess is the statement that runs steps on the enum level.
func levelAccess(steps ...pgtypeaccess.Step) string {
	return pgtypeaccess.Block(`"level"`, steps) + ";"
}

// typeUsage is a default privilege that lets role use a new type.
func typeUsage(role string) catalog.CreationPrivilege {
	return catalog.CreationPrivilege{ObjectType: "TYPE", Role: role, Privilege: "USAGE"}
}

// TestGenerateSchemaDiffSQL_RestoresWhoMayUseAnEnum_HappyPath pins what a rebuilt
// enum gets back from the old one. What names a role goes into the block that
// asks the server for the role, with the change of owner last: the role that
// runs the plan may lose its rights with it. What names none stays outside.
func TestGenerateSchemaDiffSQL_RestoresWhoMayUseAnEnum_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		access  *catalog.TypeAccess
		created []catalog.CreationPrivilege
		want    []string
	}{
		{name: "a reader that did not ask", want: []string{dropLevel}},
		{name: "the role that runs the plan", access: &catalog.TypeAccess{Owner: "deployer"}, want: []string{dropLevel}},
		{name: "another owner and changed privileges", access: &catalog.TypeAccess{Owner: "App", Changed: true, Usage: []catalog.TypeGrant{{Grantee: "web"}, {Grantee: "ops", Grantable: true}}},
			want: []string{dropLevel, `REVOKE USAGE ON TYPE "level" FROM PUBLIC;`, levelAccess(pgtypeaccess.Step{Action: pgtypeaccess.GrantUsage, Role: "web"},
				pgtypeaccess.Step{Action: pgtypeaccess.GrantUsageWithOption, Role: "ops"}, pgtypeaccess.Step{Action: pgtypeaccess.SetOwner, Role: "App"})}},
		{name: "an owner the role that runs the plan may not give the type to", access: &catalog.TypeAccess{Owner: "App", OwnerWithheld: true, Changed: true, Usage: []catalog.TypeGrant{{}, {Grantee: "web"}}},
			want: []string{dropLevel, levelAccess(pgtypeaccess.Step{Action: pgtypeaccess.GrantUsage, Role: "web"})}},
		{name: "a grant beside the one to every role", access: &catalog.TypeAccess{Owner: "deployer", Changed: true, Usage: []catalog.TypeGrant{{}, {Grantee: "web"}}},
			want: []string{dropLevel, levelAccess(pgtypeaccess.Step{Action: pgtypeaccess.GrantUsage, Role: "web"})}},
		{name: "default privileges for roles the old type did not name", access: &catalog.TypeAccess{Owner: "deployer"},
			created: []catalog.CreationPrivilege{typeUsage("ro"), typeUsage("deployer"), {ObjectType: "TABLE", Role: "web", Privilege: "SELECT"}},
			want:    []string{dropLevel, levelAccess(pgtypeaccess.Step{Action: pgtypeaccess.RevokeUsage, Role: "ro"})}},
		{name: "a default privilege with more than the old type gave",
			access:  &catalog.TypeAccess{Owner: "deployer", Changed: true, Usage: []catalog.TypeGrant{{}, {Grantee: "web"}}},
			created: []catalog.CreationPrivilege{{ObjectType: "TYPE", Role: "web", Privilege: "USAGE", WithOption: true}},
			want: []string{dropLevel, levelAccess(pgtypeaccess.Step{Action: pgtypeaccess.RevokeOption, Role: "web"},
				pgtypeaccess.Step{Action: pgtypeaccess.GrantUsage, Role: "web"})}},
		{name: "default privileges that withhold what the old type gave every role", access: &catalog.TypeAccess{Owner: "deployer"},
			created: []catalog.CreationPrivilege{{ObjectType: "TYPE", Role: "PUBLIC", Privilege: "USAGE", Withheld: true}},
			want:    []string{dropLevel, `GRANT USAGE ON TYPE "level" TO PUBLIC;`}},
		{name: "a server that lists no roles", access: &catalog.TypeAccess{Owner: "deployer", Unlisted: true},
			created: []catalog.CreationPrivilege{typeUsage("ro")}, want: []string{dropLevel}},
		{name: "a server that runs no such statement in a block", access: &catalog.TypeAccess{Owner: "App", Unlisted: true}, want: []string{dropLevel, `ALTER TYPE "level" OWNER TO "App";`}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			current := &catalog.Database{ConnectedRole: "deployer", CreationPrivileges: test.created, Tables: []catalog.Table{heldLevel("t")},
				Enums: []catalog.Enum{{Name: "level", Values: []string{"b", "a"}, Access: test.access}}}

			got, err := enumPlan(c, declaredLevel([]string{"a", "b"}), current)

			c.Assert(err, qt.IsNil)
			c.Assert(got[len(got)-len(test.want):], qt.DeepEquals, test.want)
		})
	}
}

// TestGenerateSchemaDiffSQL_NamesAnOwnerItCannotRestore_HappyPath pins that the
// plan says who owned an enum it cannot give back.
func TestGenerateSchemaDiffSQL_NamesAnOwnerItCannotRestore_HappyPath(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	current := &catalog.Database{ConnectedRole: "deployer", Tables: []catalog.Table{heldLevel("t")},
		Enums: []catalog.Enum{{Name: "level", Values: []string{"b", "a"}, Access: &catalog.TypeAccess{Owner: "App", OwnerWithheld: true}}}}
	diff := must.Must(schemadiff.CompareWithDialect(c.Context(), declaredLevel([]string{"a", "b"}), current, platform.Postgres, runtime))

	sql, err := planner.GenerateSchemaDiffSQL(c.Context(), runtime, diff, platform.Postgres)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, `-- WARNING: enum level belongs to role "App", and the role that runs this plan may not give it back: `)
	c.Assert(sql, qt.Not(qt.Contains), "OWNER TO")
}

// usedDomain is a declaration and a database with the domain d, which a column
// of t has through the array and the domain given as its type.
func usedDomain(declared *pgtype.DesiredDomain, columnType string) (*schemamodel.Database, *catalog.Database) {
	outer := &pgtype.ObservedDomain{BaseType: "d"}
	desired := &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "T", Name: "t"}}, Fields: []schemamodel.Field{{StructName: "T", Name: "x", Type: columnType, Nullable: true}},
		FeatureObjects: must.Must(schemaext.NewObjects(
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "d"), Value: declared},
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "outer_d"), Value: &pgtype.DesiredDomain{BaseType: "d"}},
		)),
	}
	current := &catalog.Database{
		Tables: []catalog.Table{{Name: "t", Type: "TABLE", Columns: []catalog.Column{{Name: "x", DataType: "text", FormattedType: columnType, UDTName: "text", IsNullable: "YES", OrdinalPosition: 1}}}},
		FeatureObjects: must.Must(schemaext.NewObjects(
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "d"), Value: &pgtype.ObservedDomain{BaseType: "text", Collate: "C", Collation: "C"}},
			schemaext.Object{Ref: pgtype.Ref(pgtype.DomainKind, "", "outer_d"), Value: outer},
		)),
	}
	return desired, current
}

// TestGenerateSchemaDiffSQL_RefusesARebuildOfAUsedType_FailurePath pins the
// refusal of a change ALTER DOMAIN has no form for while a column has the type,
// itself, as an array or through another domain. The server drops no such type.
func TestGenerateSchemaDiffSQL_RefusesARebuildOfAUsedType_FailurePath(t *testing.T) {
	tests := []struct {
		name, column, want string
		declared           *pgtype.DesiredDomain
	}{
		{name: "another collation", column: "d", declared: &pgtype.DesiredDomain{BaseType: "text", Collate: "POSIX"}, want: "domain d changes its COLLATE clause, "},
		{name: "another base type of an array's domain", column: "d[]", declared: &pgtype.DesiredDomain{BaseType: "varchar(3)", Collate: "C"}, want: "domain d changes its base type, "},
		{name: "a domain over the domain", column: "outer_d", declared: &pgtype.DesiredDomain{BaseType: "integer"}, want: "domain d changes its base type and its COLLATE clause, "},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := usedDomain(test.declared, test.column)

			got, err := enumPlan(c, desired, current)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `(?s).*`+test.want+`.* a column has: t\.x; .* --exclude 'd\[type=domain\]'`)
			c.Assert(got, qt.HasLen, 0)
		})
	}
}

// TestGenerateSchemaDiffSQL_PlansTheRebuildOfAnUnusedType_HappyPath is the
// control: no column has the domain, and it is dropped and created again.
func TestGenerateSchemaDiffSQL_PlansTheRebuildOfAnUnusedType_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, current := usedDomain(&pgtype.DesiredDomain{BaseType: "text", Collate: "POSIX"}, "text")

	got, err := enumPlan(c, desired, current)

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.Contains, `CREATE DOMAIN "d" AS text COLLATE "POSIX";`)
}
