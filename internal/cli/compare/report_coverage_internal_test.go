package compare

// White-box testing required: this file guards the compare command's own
// reporting path, and that path is the unexported writeComparison. Driving the
// exported command instead would need a live database carrying an instance of
// every schema difference category, and would still not prove that the
// reporting reads the diff rather than only the planner's SQL -- which is the
// property stokaro/ptah#1284 was filed about.

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/internal/cli/internal/diffreport"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/migration/schemadiff"
)

// nonCategoryFields names the SchemaDiff fields that carry no schema changes
// because of what they are, with the reason each is not reported as a
// difference: a field that is not a list, and a list the wire does not carry.
// This map is what forces that judgment to be made rather than assumed -- a
// field excluded from the report and missing from here fails
// TestSchemaDiffNonCategoryFieldsAreDocumented.
//
// A list that qualifies another list is NOT one of these. It says so at its own
// declaration, with a ptah:"supplement=..." tag the report reads, so its reason
// travels with the field: an entry here would be a second answer, and the two
// this replaces named fields that stokaro/ptah#2315 had already retired while
// the report went on printing the two it did name (stokaro/ptah#2476).
var nonCategoryFields = map[string]string{
	"RemovedTableNeeds":          "dependencies used to suppress drops when a table is retained",
	"RemovedColumnNeeds":         "dependencies used to suppress drops when a column is retained",
	"ConnectedRole":              "the role that read the live database, carried to prevent a REVOKE from silently leaving another grantor's privilege; it is planning context, not a schema change",
	"ConnectedRoleSuperuser":     "the PostgreSQL connection's privilege level decides whether it can revoke a grant made by the object's owner; it is planning context, not a schema change",
	"RolesNotInherited":          "the roles the PostgreSQL connection belongs to without their rights, which decide whether a statement on an object given to one runs under SET ROLE; it is planning context, not a schema change",
	"ConnectedAccount":           "the account that read the live database, which a replacement makes a MySQL view's definer; the planner refuses to hand a view to it from another definer, so it is planning context, not a schema change",
	"RenamesAfterChanges":        "orders inverse renames after the other rollback changes so those changes still address the forward destination names. The renames themselves are reported under Renames",
	"TablePreparation":           "source and prepared comparison provenance, not a schema change",
	"IdentifierSemantics":        "records the live catalog identifier rules the diff was produced under, not a difference between the two schemas",
	"NameFolding":                "how the MySQL or MariaDB server the comparison read compares database names, which decides whether the planner refuses a database created beside one dropped whose name differs only in case; it is planning context, not a schema change",
	"DeclaredTables":             "every table the declaration holds, carried so a foreign key can be resolved to the table it references; like the vocabulary below it is an input to rendering rather than a difference, and reporting it would print the whole document's tables as though they had changed (stokaro/ptah#2315)",
	"DeclaredUserTypes":          "the declaration's type vocabulary, carried so a planner can resolve a created column's type to the user type it names; it is an input to rendering rather than a difference between the two schemas, and reporting it would print the whole document's domains and enums as though they had changed (stokaro/ptah#2315)",
	"HeldSchemas":                "the schemas the read of the current database found, a planner input with no change of its own to report",
	"DeclaredSchemas":            "every schema the declaration holds, carried so a CREATE SCHEMA the plan emits can carry the comment, character set and collation the author wrote for it. Like the two above it is an input to rendering rather than a difference, and reporting it would print every schema in the document as though it had changed (stokaro/ptah#2618)",
	"DeclaredViewLikes":          "every declared view and materialized view, carried so a DROP that cascades can be resolved to the views it reaches -- usually views this diff does not touch. Like the two above it is an input to rendering rather than a difference, and reporting it would print the whole document's views as though they had changed (stokaro/ptah#2315)",
	"DeclaredForeignKeys":        "every foreign key the schema the plan runs against holds, carried so a column type change can drop its keys and put them back -- keys this diff does not touch, under a column it does. Like the three above it is an input to rendering rather than a difference, and reporting it would print the whole document's foreign keys as though they had changed (stokaro/ptah#2315)",
	"DeclaredConstraintHosts":    "the whole declaration of every table a constraint change names, carried so a target that rebuilds a table to change one of its constraints can render the table entire. Like the four above it is an input to rendering rather than a difference, and reporting it would print those tables as though they had changed (stokaro/ptah#2315)",
	"ObservedConstraintHosts":    "the observed operand for constraint-only rebuilds is planning context, not an additional change to report",
	"DeclaredTableDependencies":  "the table dependency graph of the schema the plan runs against, carried so the removals can be ordered child-before-parent. Like the four above it is an input to rendering rather than a difference, and reporting it would print an edge for every table in the document as though something had changed (stokaro/ptah#2315)",
	"DeclaredFunctions":          "the declaration order and call graph of the declared functions, carried so the ones this diff creates can be ordered caller-after-callee. Like the five above it is an input to rendering rather than a difference, and reporting it would print every function in the document as though it had changed (stokaro/ptah#2315)",
	"CurrentDatabasePath":        "where the database the read describes is, carried so a YDB plan can name a Serial column's sequence, and the objects GRANT takes only that way, by an absolute path. It is an input to planning rather than a difference: two databases at different paths holding the same tables are not different schemas",
	"Features":                   "every owned feature object on each side and the read's coverage, carried so a YDB plan can keep the replica tables a replication owns and the tables and topics a transfer depends on. It is an input to planning rather than a difference: the differences are FeatureChanges, which the report prints",
	"CurrentNotDescribed":        "what the read of the database declined to describe, carried so a planner that rebuilds a table can refuse to drop a setting nobody compared. It is an input to planning rather than a difference: a comparison concludes nothing about what was not described, and reporting it would print every undescribed setting as though it had changed",
	"CurrentRemovalBlockers":     "the objects outside the model the read found that block the drop of a table or a key, carried so a planner can refuse such a drop before anything runs. It is an input to planning rather than a difference: nothing about them changes",
	"CurrentTablesOutOfScope":    "names of excluded tables reserved during a rebuild. The comparison reports only selected tables",
	"CurrentOutOfScope":          "the parts of a kept table an exclude selector left out of scope, carried so a planner that rebuilds a table can write them into the new one. It is an input to planning rather than a difference: the selector asked for these parts to stay as they are, and reporting them would print what nobody asked to compare",
	"CurrentGrants":              "every grant the read of the database reported, carried so a plan that rebuilds a table can give the new table the grants the old one held. It is an input to planning rather than a difference: the grants that differ are the categories above, and reporting this would print every grant the database holds as though it had changed",
	"CurrentPartialRevokes":      "every DENY or partial revoke the read of the database reported, carried so a plan that replaces a routine can deny again what the old one denied. It is an input to planning rather than a difference: Ptah declares no such row, so no comparison plans one, and reporting this would print every DENY the database holds as though it had changed",
	"CurrentRoutinePrivileges":   "every privilege the read of a MySQL-family database found on a routine, carried so a plan that replaces a routine can grant them again. It is an input to planning rather than a difference: the comparison does not read routine privileges there, and reporting this would print every one the database holds as though it had changed",
	"CurrentOwners":              "the owner the read of the database reported for each view and materialized view, carried so a plan that rebuilds a view can give it back to that owner. It is an input to planning rather than a difference: an owner that differs from a declared one is the owner change of a modified view, and reporting this would print every owner the database holds as though it had changed",
	"CurrentViewParts":           "what the read of the database found on each view beside its definition, carried so a plan that drops a view and creates it again can put it back. It is an input to planning rather than a difference: reporting it would print every column comment and trigger of every view as though it had changed",
	"CurrentCreationPrivileges":  "what the default privileges of the connected role give an object it creates, carried so a plan that creates a view again can take back what the view did not hold. It is an input to planning rather than a difference: a changed default privilege is a change of its own feature object",
	"RebuiltTypeColumns":         "the columns of the database whose type a change creates again, carried so a plan can refuse the change. It is an input to planning: the change of the type is reported on its own",
	"DeclaredIndexes":            "every declared index, carried so a plan that drops a materialized view and creates it again can create its indexes again -- usually indexes this diff does not touch. It is an input to planning rather than a difference, and reporting it would print every index in the document as though it had changed",
	"DeclaredTriggers":           "every declared trigger, carried so a plan that drops a view and creates it again can create its triggers again. It is an input to planning rather than a difference, and reporting it would print every trigger in the document as though it had changed",
	"RoutinesKept":               "the declared routines the database holds unchanged, carried so a plan that drops a view and creates it again can do the same with a routine that uses the view's row type. They are what did not change, and reporting them would print them as though they had",
	"SkippedFeatures":            "the objects the comparison left out because the target does not serve their model and their owner skips them there. They are not differences: the report writes one line for each beside its result, and the diff does not count them as changes",
	"UnmanagedOwnerPrivileges":   "the declared objects whose owner lacks default privileges the desired state does not manage. Ptah plans nothing for them, so they are not differences: the report writes one UNMANAGED line for each beside its result, and the diff does not count them as changes (stokaro/ptah#5765)",
	"UnmanagedRoleMemberships":   "the memberships between two declared roles whose member states no member_of. Ptah plans nothing for them, so they are not differences: the report writes one UNMANAGED line for each beside its result, and the diff does not count them as changes",
	"UnmanagedFeatures":          "the feature objects the database holds that the desired state does not manage, such as a filegroup of a kind the schema declares nothing of. Ptah plans nothing for them, so they are not differences: the report writes one UNMANAGED line for each beside its result, and the diff does not count them as changes",
	"InvalidIndexesReplaced":     "the indexes of IndexesAdded and IndexesRemoved whose live copy the server does not use. It is the reason for those changes rather than a difference of its own: the report prints the replaced index under them, and writes one warning line for each beside its result",
	"KeptTablesDeclared":         "the declared tables the comparison left out because the server keeps each for another object. No difference can come from one: standard error names them",
	"UnmanagedDenies":            "the SQL Server DENY rows the database holds and the desired state does not declare, which the plan keeps. They are not differences: the report writes one UNMANAGED line for each beside its result, and the diff does not count them as changes",
	"UnvalidatedTarget":          "the target whose engine offers no schema validation service, so the comparison went without the engine's check of the declaration as a whole. It is a limit of the check rather than a difference: the report writes one warning line beside its result",
	"UndecidedExpressions":       "the generated columns whose expression no server spelled, so the comparison left it out. It is a limit of the check rather than a difference: the report names each beside its result",
	"GrantsDeniesTake":           "the declared column grants a DENY in DeniesAdded takes, which the plan grants again after the DENY. It is an input to planning rather than a difference: the grants match what the database holds, and the DENY that takes them is reported on its own",
	"GrantsReplaced":             "the grants a DENY in DeniesAdded takes the place of, which a reversal grants again. It is an input to a rollback rather than a difference: the DENY that replaces them is reported on its own",
	"DeniesReplaced":             "the DENY rows a grant in GrantsAdded or a DENY in DeniesAdded takes the place of, which a reversal denies again. It is an input to a rollback rather than a difference: the statement that replaces them is reported on its own",
	"Matched":                    "how many objects of each kind the comparison paired, whether or not they differ. It is a count of what both sides hold rather than a difference, and the drift report prints it as its inventory; reporting it here would print every paired object as though it had changed",
	"FeatureCounts":              "how many objects of each change kind the feature owners compared, whether or not they differ. Like Matched it is a count of what both sides hold rather than a difference, and the drift report prints it in its inventory; the changes among those objects are the feature changes this report already prints",
	"RLSPolicyIdentityConflicts": "two declared policies that resolve to one identity, which is a defect in the declaration rather than a difference between the two schemas; the planner refuses the diff on it, so reporting it as a change would tell the operator the databases differ when what differs is the document they wrote (stokaro/ptah#2440)",
}

// TestWriteComparisonReportsEveryDiffCategory is the guard for
// stokaro/ptah#1284. For every change category of SchemaDiff it asserts the
// three properties the issue found missing on RLSEnabledTablesAdded:
//
//   - the category appears in the report, so a difference is never printed as
//     an empty diff;
//   - a diff carrying only that category answers HasChanges, so --exit-code
//     fails a pipeline on it;
//   - a category the dialect planner rendered no SQL for is called out on
//     standard error instead of leaving the operator with an empty statement
//     list.
//
// The categories come from reflection over the struct, not from a list kept by
// hand here, so adding a field to SchemaDiff without teaching the report to
// read it fails this test rather than shipping a silently unreported category.
func TestWriteComparisonReportsEveryDiffCategory(t *testing.T) {
	c := qt.New(t)

	fields := diffCategoryFields()
	c.Assert(len(fields) > 20, qt.IsTrue, qt.Commentf("only %d categories discovered; reflection is not seeing SchemaDiff", len(fields)))

	for _, field := range fields {
		t.Run(field.Name, func(t *testing.T) {
			c := qt.New(t)
			diff := diffWithOnlyCategory(field)
			stdout := &bytes.Buffer{}
			stderr := &bytes.Buffer{}

			writeComparison(c.Context(), stdout, stderr, diff, schemadiff.Diagnostics{}, nil, nil, nil, "postgres")

			c.Assert(stdout.String(), qt.Contains, diffCategoryJSONName(field)+" (1):")
			c.Assert(stdout.String(), qt.Contains, "Reconciling SQL: none.")
			c.Assert(stderr.String(), qt.Contains, diffCategoryJSONName(field))
			c.Assert(exitcode.Code(nonEmptyDiffExitCode(diff, schemadiff.Diagnostics{}), 0), qt.Equals, 1)
		})
	}
}

// TestSchemaDiffNonCategoryFieldsAreDocumented keeps the exclusion from
// TestWriteComparisonReportsEveryDiffCategory honest: every SchemaDiff field
// that reflection does not treat as a category must carry a written reason.
func TestSchemaDiffNonCategoryFieldsAreDocumented(t *testing.T) {
	c := qt.New(t)

	names := diffNonCategoryFieldNames()
	c.Assert(names, qt.Not(qt.HasLen), 0)

	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(
				nonCategoryFields[name],
				qt.Not(qt.Equals),
				"",
				qt.Commentf("SchemaDiff.%s carries no list of changes; record here why it is not a reported difference", name),
			)
		})
	}
}

// TestSchemaDiffNonCategoryReasonsNameALiveField reads the map the other
// direction. Without it a reason can outlive the field it was written for: two
// did, naming routine lists stokaro/ptah#2315 had folded away, and nothing
// noticed because every assertion ran from the struct towards the map and a
// key nothing looks up is a key nothing checks (stokaro/ptah#2476).
func TestSchemaDiffNonCategoryReasonsNameALiveField(t *testing.T) {
	c := qt.New(t)

	declared := make(map[string]struct{})
	for field := range reflect.TypeFor[difftypes.SchemaDiff]().Fields() {
		declared[field.Name] = struct{}{}
	}
	c.Assert(nonCategoryFields, qt.Not(qt.HasLen), 0)

	for name := range nonCategoryFields {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			_, exists := declared[name]
			c.Assert(exists, qt.IsTrue, qt.Commentf("SchemaDiff has no field %s; the reason recorded for it outlived the field", name))
		})
	}
}

func TestWriteComparisonReportsNoDifferences(t *testing.T) {
	c := qt.New(t)

	stdout := &bytes.Buffer{}
	stderr := &bytes.Buffer{}

	writeComparison(c.Context(), stdout, stderr, &difftypes.SchemaDiff{}, schemadiff.Diagnostics{}, nil, nil, nil, "postgres")

	c.Assert(stdout.String(), qt.Equals, "No schema differences detected.\n")
	c.Assert(stderr.String(), qt.Equals, "")
}

func TestWriteComparisonPrintsCategoriesAndSQL(t *testing.T) {
	c := qt.New(t)

	diff := &difftypes.SchemaDiff{
		RLSEnabledTablesAdded: difftypes.RLSEnabledTableChanges{{Table: "other.secured"}},
		GrantsAdded: []difftypes.GrantRef{
			{Role: "app", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "other.granted"},
		},
	}
	stdout := &bytes.Buffer{}
	stderr := &bytes.Buffer{}

	writeComparison(c.Context(), stdout, stderr, diff, schemadiff.Diagnostics{}, nil, []string{"ALTER TABLE \"other\".\"secured\" ENABLE ROW LEVEL SECURITY;\n"}, nil, "postgres")

	c.Assert(stdout.String(), qt.Equals, `Differences detected (2 categories):
  rls_enabled_tables_added (1): other.secured
  grants_added (1): app SELECT TABLE other.granted

Reconciling SQL:
ALTER TABLE "other"."secured" ENABLE ROW LEVEL SECURITY;
`)
	c.Assert(stderr.String(), qt.Equals, "")
}

func TestWriteComparisonSeparatesPlannedStatements(t *testing.T) {
	c := qt.New(t)
	var stdout, stderr bytes.Buffer
	diff := &difftypes.SchemaDiff{TablesAdded: difftypes.TableChanges{{Name: "orders"}}}
	statements := []string{
		"CREATE TABLE `orders` (\n    `id` Int64 NOT NULL\n);",
		"ALTER TABLE `orders` ADD CHANGEFEED `feed`;",
		"ALTER TOPIC `orders/feed` ADD CONSUMER `archiver`;\n",
	}

	writeComparison(c.Context(), &stdout, &stderr, diff, schemadiff.Diagnostics{}, nil, statements, nil, "ydb")

	c.Assert(stdout.String(), qt.Equals, "Differences detected (1 category):\n"+
		"  tables_added (1): orders\n\n"+
		"Reconciling SQL:\n"+
		"CREATE TABLE `orders` (\n    `id` Int64 NOT NULL\n);\n"+
		"ALTER TABLE `orders` ADD CHANGEFEED `feed`;\n"+
		"ALTER TOPIC `orders/feed` ADD CONSUMER `archiver`;\n")
	c.Assert(stderr.String(), qt.Equals, "")
}

// The old and new values of a column go under the category that names its table, and
// the statements stay as the planner wrote them.
func TestWriteComparison_WritesAColumnsValuesUnderItsTable(t *testing.T) {
	c := qt.New(t)
	var stdout, stderr bytes.Buffer
	diff := &difftypes.SchemaDiff{
		TablesAdded: difftypes.TableChanges{{Name: "fresh"}},
		TablesModified: []difftypes.TableDiff{{
			TableName:       "t",
			ColumnsModified: []difftypes.ColumnDiff{{ColumnName: "k", Changes: map[string]string{"type": "int8 -> int4"}}},
		}},
	}

	writeComparison(c.Context(), &stdout, &stderr, diff, schemadiff.Diagnostics{}, nil, []string{"ALTER TABLE \"t\" ALTER COLUMN \"k\" TYPE int4;\n"}, nil, "postgres")

	c.Assert(stdout.String(), qt.Equals, `Differences detected (2 categories):
  tables_added (1): fresh
  tables_modified (1): t
    t.k: type: int8 -> int4

Reconciling SQL:
ALTER TABLE "t" ALTER COLUMN "k" TYPE int4;
`)
}

// diffCategoryFields returns the SchemaDiff fields that carry changes, asking
// the predicate the report itself applies rather than deciding again here. A
// guard with its own copy of the rule agrees with itself while the report
// diverges, which is how two lists came to be printed as categories under a map
// that said they would not be (stokaro/ptah#2476). It is a helper rather than
// an inline loop so the test bodies above stay free of control flow.
func diffCategoryFields() []reflect.StructField {
	structType := reflect.TypeFor[difftypes.SchemaDiff]()
	var fields []reflect.StructField
	for field := range structType.Fields() {
		if !diffreport.IsChangeCategory(field) {
			continue
		}
		fields = append(fields, field)
	}
	return fields
}

// diffNonCategoryFieldNames returns every SchemaDiff field the report guard
// above does not exercise and that does not state its own reason for it, which
// is exactly the set nonCategoryFields has to carry a written reason for. A
// supplement states its reason at its declaration, so it is excluded here
// rather than needing an entry that could outlive it.
func diffNonCategoryFieldNames() []string {
	categories := make(map[string]struct{})
	for _, field := range diffCategoryFields() {
		categories[field.Name] = struct{}{}
	}
	supplements := difftypes.SupplementLists()
	structType := reflect.TypeFor[difftypes.SchemaDiff]()
	var names []string
	for field := range structType.Fields() {
		// TestWriteComparisonReportsEveryFullTextChange checks the nested lists.
		if field.Type == reflect.TypeFor[*difftypes.FullTextChanges]() {
			continue
		}
		if _, isCategory := categories[field.Name]; isCategory {
			continue
		}
		if _, isSupplement := supplements[diffCategoryJSONName(field)]; isSupplement {
			continue
		}
		names = append(names, field.Name)
	}
	return names
}

// diffWithOnlyCategory builds a diff whose single non-empty category is field,
// holding one zero-valued object. The object's contents do not matter to the
// property under test -- that the category reaches the report at all -- and a
// zero value keeps the fixture from having to know each element type.
func diffWithOnlyCategory(field reflect.StructField) *difftypes.SchemaDiff {
	diff := &difftypes.SchemaDiff{}
	reflect.ValueOf(diff).Elem().FieldByIndex(field.Index).Set(reflect.MakeSlice(field.Type, 1, 1))
	return diff
}

func diffCategoryJSONName(field reflect.StructField) string {
	name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
	return name
}

// TestWriteComparisonWritesASkippedObjectBesideNoDifferences pins that an
// object the target skipped is reported, though it is not a difference: the
// result says the schemas agree, and the line saying what was skipped stands
// beside it.
func TestWriteComparisonWritesASkippedObjectBesideNoDifferences(t *testing.T) {
	c := qt.New(t)
	stdout, stderr := &bytes.Buffer{}, &bytes.Buffer{}
	diff := &difftypes.SchemaDiff{SkippedFeatures: []schemaext.SkippedObject{{
		Subject: objectidentity.ID{Kind: "example.org/extension", Name: objectidentity.Part{Source: "pg_trgm", Normalized: "pg_trgm"}},
		Label:   "PostgreSQL extension", Target: "mysql"}}}

	writeComparison(c.Context(), stdout, stderr, diff, schemadiff.Diagnostics{}, nil, nil, nil, "mysql")

	c.Assert(stdout.String(), qt.Equals, "No schema differences detected.\n")
	c.Assert(stderr.String(), qt.Equals, "MYSQL: PostgreSQL extension pg_trgm is not supported by this target; skipped.\n")
}

func TestWriteComparisonReportsEveryFullTextChange(t *testing.T) {
	c := qt.New(t)
	group := reflect.TypeFor[difftypes.FullTextChanges]()
	c.Assert(group.NumField() >= 4, qt.IsTrue)
	for field := range group.Fields() {
		t.Run(field.Name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(diffreport.IsChangeCategory(field), qt.IsTrue)
			diff := &difftypes.SchemaDiff{FullText: &difftypes.FullTextChanges{}}
			reflect.ValueOf(diff.FullText).Elem().FieldByIndex(field.Index).Set(reflect.MakeSlice(field.Type, 1, 1))
			var stdout, stderr bytes.Buffer
			writeComparison(c.Context(), &stdout, &stderr, diff, schemadiff.Diagnostics{}, nil, nil, nil, "sqlserver")
			name := "fulltext_" + diffCategoryJSONName(field)
			c.Assert(stdout.String(), qt.Contains, name+" (1):")
			c.Assert(stderr.String(), qt.Contains, name)
			c.Assert(exitcode.Code(nonEmptyDiffExitCode(diff, schemadiff.Diagnostics{}), 0), qt.Equals, 1)
		})
	}
}
