package schemaclean

// White-box testing required: the revision-table probe is only reachable
// through Inspect, which needs a live database of the right dialect. The
// exported API can therefore distinguish these cases on PostgreSQL alone — the
// one dialect with a live test — while the placeholder syntax that would break
// MySQL and SQL Server, and the coverage flag that keeps SQLite from planning a
// table it never destroys, are invisible to it. Every exported-API test on
// PostgreSQL passes whether or not the SQL Server placeholders are spelled for
// the right driver; only the unexported builder's output distinguishes them.
// The scoped execution order and PostgreSQL relation-lock statement are also
// deliberately hidden from the alphabetical report, so proving their exact
// order and quoting without database I/O needs access to unexported helpers.

import (
	"context"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/revisiontable"
)

func TestPlanExecutionOrdersKnownDependentsWithoutChangingReport(t *testing.T) {
	c := qt.New(t)
	plan := PlanFromObjects([]Object{
		{
			Type:     ObjectTypeSequence,
			Schema:   "public",
			Table:    "users",
			Name:     "users_id_seq",
			Implicit: true,
			Command:  `DROP SEQUENCE IF EXISTS "public"."users_id_seq" RESTRICT`,
		},
		{Type: ObjectTypeTable, Schema: "public", Name: "users"},
		{Type: ObjectTypeView, Schema: "public", Name: "active_users"},
		{Type: ObjectTypeForeignKey, Schema: "public", Table: "users", Name: "fk_users_team"},
		{Type: ObjectTypeFunction, Schema: "public", Name: "normalize", Parameters: "status"},
		{Type: ObjectTypeEnum, Schema: "public", Name: "status"},
	}, "postgres")

	c.Assert(changeTypes(plan.Changes), qt.DeepEquals, []string{
		ObjectTypeEnum,
		ObjectTypeForeignKey,
		ObjectTypeFunction,
		ObjectTypeSequence,
		ObjectTypeTable,
		ObjectTypeView,
	})
	c.Assert(changeTypes(plan.executionChanges), qt.DeepEquals, []string{
		ObjectTypeForeignKey,
		ObjectTypeView,
		ObjectTypeTable,
		ObjectTypeSequence,
		ObjectTypeFunction,
		ObjectTypeEnum,
	})
}

// TestPlanExecutionDropsAServerAfterItsCrossDatabaseKeys executes a whole
// server's cleanup with every foreign key between databases first and the
// databases last, whatever the alphabetical report says (stokaro/ptah#3789).
func TestPlanExecutionDropsAServerAfterItsCrossDatabaseKeys(t *testing.T) {
	c := qt.New(t)
	plan := PlanFromObjects([]Object{
		{Type: ObjectTypeSchema, Schema: "a", Name: "a"},
		{Type: ObjectTypeForeignKey, Schema: "z", Table: "t", Name: "fk"},
		{Type: ObjectTypeSchema, Schema: "z", Name: "z"},
	}, "mysql")

	c.Assert(changeTypes(plan.executionChanges), qt.DeepEquals, []string{
		ObjectTypeForeignKey,
		ObjectTypeSchema,
		ObjectTypeSchema,
	})
}

// TestPlanExecutionKeepsTheOracleWritersOrder pins that an Oracle plan runs
// in the order the writer listed it, with the writer's own statements, while
// the report stays ordered by kind and name. The writer drops a trigger before
// its table and a flexible domain before the domains it chooses from, and
// either the other way round answers an error.
func TestPlanExecutionKeepsTheOracleWritersOrder(t *testing.T) {
	c := qt.New(t)
	objects := []Object{
		{Type: ObjectTypeTrigger, Schema: "APP", Name: "T_TRG", Command: `DROP TRIGGER "T_TRG"`},
		{Type: ObjectTypeTable, Schema: "APP", Name: "T", Command: `DROP TABLE "T" CASCADE CONSTRAINTS PURGE`},
		{Type: ObjectTypeType, Schema: "APP", Name: "POINT", Command: `DROP TYPE "POINT" FORCE`},
		{Type: ObjectTypeDomain, Schema: "APP", Name: "Z_FLEX", Command: `DROP DOMAIN "Z_FLEX"`},
		{Type: ObjectTypeDomain, Schema: "APP", Name: "M1", Command: `DROP DOMAIN "M1"`},
	}
	depths := make(map[executionObjectIdentity]int, len(objects))
	for i, object := range objects {
		depths[objectExecutionIdentity(object)] = len(objects) - i
	}

	plan := planFromObjects(objects, "oracle", depths)

	c.Assert(changeNames(plan.executionChanges), qt.DeepEquals, []string{"T_TRG", "T", "POINT", "Z_FLEX", "M1"})
	c.Assert(changeNames(plan.Changes), qt.DeepEquals, []string{"M1", "Z_FLEX", "T", "T_TRG", "POINT"})
	c.Assert(plan.executionChanges[3].Cmd, qt.Equals, `DROP DOMAIN "Z_FLEX"`)
}

func TestPlanExecutionOrdersSameKindDependentsByCatalogDepth(t *testing.T) {
	c := qt.New(t)
	objects := []Object{
		{
			Type:   ObjectTypeView,
			Schema: "public",
			Name:   "a_base",
		},
		{
			Type:   ObjectTypeView,
			Schema: "public",
			Name:   "z_child",
		},
	}
	plan := planFromObjects(objects, "postgres", map[executionObjectIdentity]int{
		objectExecutionIdentity(objects[1]): 1,
	})

	c.Assert(changeNames(plan.Changes), qt.DeepEquals, []string{"a_base", "z_child"})
	c.Assert(changeNames(plan.executionChanges), qt.DeepEquals, []string{"z_child", "a_base"})
}

// Where the catalog gives every object a depth, as ClickHouse's loading
// dependencies do, the depths order the drops across kinds: the
// Dictionary-engine table before the dictionary it reads, though a
// dictionary's kind goes before a table's. ExecutionChanges, which db drop-all
// prints, returns the same order. A depth missing from one object leaves the
// kinds to order the plan, as on PostgreSQL.
func TestPlanExecutionOrdersEveryKindByDepthWhereEveryObjectHasOne(t *testing.T) {
	objects := []Object{
		{Type: ObjectTypeDictionary, Schema: "ptah_test", Name: "lookup"},
		{Type: ObjectTypeTable, Schema: "ptah_test", Name: "lookup_table"},
		{Type: ObjectTypeTable, Schema: "ptah_test", Name: "source"},
	}
	tests := []struct {
		name   string
		depths map[executionObjectIdentity]int
		want   []string
	}{
		{
			name: "every object has a depth",
			depths: map[executionObjectIdentity]int{
				objectExecutionIdentity(objects[0]): 2, objectExecutionIdentity(objects[1]): 3, objectExecutionIdentity(objects[2]): 1,
			},
			want: []string{"lookup_table", "lookup", "source"},
		},
		{
			name: "one object has none",
			depths: map[executionObjectIdentity]int{
				objectExecutionIdentity(objects[0]): 2, objectExecutionIdentity(objects[1]): 3,
			},
			want: []string{"lookup", "lookup_table", "source"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planFromObjects(objects, "clickhouse", test.depths)

			c.Assert(changeNames(plan.ExecutionChanges()), qt.DeepEquals, test.want)
			c.Assert(changeNames(plan.Changes), qt.DeepEquals, []string{"lookup", "lookup_table", "source"})
		})
	}
}

func TestPostgresFamilyScopedExecutionRetriesSelectedDependencies(t *testing.T) {
	c := qt.New(t)
	tx := &cleanupRetryTransaction{
		failQuery:         `DROP VIEW IF EXISTS "a_base" RESTRICT`,
		remainingFailures: 1,
	}
	changes := []Change{
		{Type: ObjectTypeView, Name: "a_base", Cmd: `DROP VIEW IF EXISTS "a_base" RESTRICT`},
		{Type: ObjectTypeView, Name: "z_child", Cmd: `DROP VIEW IF EXISTS "z_child" RESTRICT`},
	}

	err := applyScopedPlanChanges(t.Context(), tx, scopedSavepoint(describedOf("postgres")), changes)

	c.Assert(err, qt.IsNil)
	c.Assert(tx.queries, qt.DeepEquals, []string{
		"SAVEPOINT ptah_scoped_cleanup_object",
		`DROP VIEW IF EXISTS "a_base" RESTRICT`,
		"ROLLBACK TO SAVEPOINT ptah_scoped_cleanup_object",
		"RELEASE SAVEPOINT ptah_scoped_cleanup_object",
		"SAVEPOINT ptah_scoped_cleanup_object",
		`DROP VIEW IF EXISTS "z_child" RESTRICT`,
		"RELEASE SAVEPOINT ptah_scoped_cleanup_object",
		"SAVEPOINT ptah_scoped_cleanup_object",
		`DROP VIEW IF EXISTS "a_base" RESTRICT`,
		"RELEASE SAVEPOINT ptah_scoped_cleanup_object",
	})
}

// TestPlannedRelationsAreTheTablesAScopedPlanDrops pins what a scoped plan
// hands its engine's catalog to lock: its ordinary tables, in the
// plan's order, and nothing else it drops.
func TestPlannedRelationsAreTheTablesAScopedPlanDrops(t *testing.T) {
	c := qt.New(t)
	changes := []Change{
		{Type: ObjectTypeView, Schema: "public", Name: "active_users"},
		{Type: ObjectTypeTable, Schema: "tenant", Name: "users"},
		{Type: ObjectTypeForeignTable, Schema: "public", Name: "remote_users"},
		{Type: ObjectTypeTable, Name: "pg_settings"},
		{Type: ObjectTypeSequence, Schema: "public", Name: "users_id_seq"},
		{Type: ObjectTypeTable, Schema: "tenant", Name: "users"},
	}

	c.Assert(plannedRelations(changes, "public"), qt.DeepEquals, []dbreset.Relation{
		{Schema: "tenant", Name: "users"},
		{Schema: "public", Name: "pg_settings"},
		{Schema: "tenant", Name: "users"},
	})
}

func TestEmptyPlanStillRunsExecutionBoundaryValidation(t *testing.T) {
	c := qt.New(t)
	wantErr := errors.New("schema changed after confirmation")
	called := false

	err := ApplyPlanWithOptions(t.Context(), nil, Plan{}, ApplyPlanOptions{
		ValidateBeforeExecute: func(catalog.SchemaExecutor) error {
			called = true
			return wantErr
		},
	})

	c.Assert(err, qt.ErrorIs, wantErr)
	c.Assert(called, qt.IsTrue)
}

func TestPostgresFamilyClassificationKeepsCleanupSchemaScoped(t *testing.T) {
	for _, test := range []struct {
		dialect string
		want    bool
	}{
		{dialect: "postgres", want: true},
		{dialect: "postgresql", want: true},
		{dialect: "cockroachdb", want: true},
		{dialect: "yugabytedb", want: true},
		{dialect: "mysql", want: false},
	} {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(cleanupOf(test.dialect).SchemaScoped, qt.Equals, test.want)
		})
	}
}

type cleanupRetryTransaction struct {
	queries           []string
	failQuery         string
	remainingFailures int
}

func (tx *cleanupRetryTransaction) ExecuteSQL(_ context.Context, query string, _ ...any) error {
	tx.queries = append(tx.queries, query)
	if query == tx.failQuery && tx.remainingFailures > 0 {
		tx.remainingFailures--
		return errors.New("selected dependent still exists")
	}
	return nil
}

func (*cleanupRetryTransaction) IsDryRun() bool { return false }

func (*cleanupRetryTransaction) Commit() error { return nil }

func (*cleanupRetryTransaction) Rollback() error { return nil }

func changeTypes(changes []Change) []string {
	types := make([]string, 0, len(changes))
	for _, change := range changes {
		types = append(types, change.Type)
	}
	return types
}

func changeNames(changes []Change) []string {
	names := make([]string, 0, len(changes))
	for _, change := range changes {
		names = append(names, change.Name)
	}
	return names
}

// TestRevisionTableProbeBindsNamesInTheDialectsPlaceholderSyntax pins what the
// probe cannot get wrong without failing at runtime: the placeholder syntax,
// which differs per driver, and the scope argument, which must be the one the
// writer cleans.
//
// The names are bound as arguments rather than pasted into the SQL, so a
// dialect whose placeholders were spelled for a different driver shows up here
// as a wrong token rather than as a query the database rejects only when a
// cleanup is already under way.
func TestRevisionTableProbeBindsNamesInTheDialectsPlaceholderSyntax(t *testing.T) {
	names := revisiontable.DefaultNames()

	tests := []struct {
		name         string
		dialect      string
		schema       string
		wantScopeArg string
		wantTokens   []string
		wantCatalog  string
	}{
		{
			name:         "postgres numbers its placeholders and defaults to public",
			dialect:      "postgres",
			schema:       "",
			wantScopeArg: "public",
			wantTokens:   []string{"$1", "$2", "$3"},
			wantCatalog:  "pg_class",
		},
		{
			name:         "postgres honors a pinned schema",
			dialect:      "postgres",
			schema:       "tenant",
			wantScopeArg: "tenant",
			wantTokens:   []string{"$1", "$2", "$3"},
			wantCatalog:  "pg_class",
		},
		{
			name:         "cockroachdb shares the postgres catalog probe",
			dialect:      "cockroachdb",
			schema:       "",
			wantScopeArg: "public",
			wantTokens:   []string{"$1", "$2", "$3"},
			wantCatalog:  "pg_class",
		},
		{
			name:    "mysql passes an empty scope through to DATABASE()",
			dialect: "mysql",
			schema:  "",
			// Empty is deliberate: the query COALESCEs it to DATABASE(), which
			// is how the MySQL writer resolves its own cleanup scope.
			wantScopeArg: "",
			wantTokens:   []string{"?"},
			wantCatalog:  "information_schema.tables",
		},
		{
			name:         "mariadb shares the mysql probe",
			dialect:      "mariadb",
			schema:       "app",
			wantScopeArg: "app",
			wantTokens:   []string{"?"},
			wantCatalog:  "information_schema.tables",
		},
		{
			name:         "sqlserver names its placeholders and defaults to dbo",
			dialect:      "sqlserver",
			schema:       "",
			wantScopeArg: "dbo",
			wantTokens:   []string{"@p1", "@p2", "@p3", "@p4", "@p5", "@p6"},
			wantCatalog:  "sys.tables",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			query, args := revisionTableProbe(test.dialect, test.schema, names)

			c.Assert(args, qt.HasLen, len(names)+1)
			c.Assert(args[0], qt.Equals, test.wantScopeArg)
			c.Assert(args[1:], qt.DeepEquals,
				[]any{
					revisiontable.Atlas, revisiontable.Ptah, revisiontable.PtahLog, revisiontable.PtahRepeatable,
					revisiontable.Tags, revisiontable.ApplyLog, revisiontable.Seeds,
				})
			c.Assert(query, qt.Contains, test.wantCatalog)
			for _, token := range test.wantTokens {
				c.Assert(query, qt.Contains, token)
			}
			// No revision table name may be interpolated into the SQL; they are
			// bound, so a name carrying a quote cannot reshape the statement.
			c.Assert(query, qt.Not(qt.Contains), revisiontable.Ptah)
			c.Assert(query, qt.Not(qt.Contains), revisiontable.PtahLog)
			c.Assert(query, qt.Not(qt.Contains), revisiontable.PtahRepeatable)
			c.Assert(query, qt.Not(qt.Contains), revisiontable.Atlas)
			c.Assert(query, qt.Not(qt.Contains), revisiontable.Tags)
		})
	}
}

// TestRevisionTableProbeRefusesDialectsItCannotRead pins that an unrecognized
// dialect yields no query at all.
//
// The alternative — falling through to the PostgreSQL branch — would send a
// pg_class query to whatever database happened to be marked as covered, and the
// resulting error would name the wrong problem. Every dialect listed here is
// one that coverageFor already reports as not probing, so the two must be
// changed together.
func TestRevisionTableProbeRefusesDialectsItCannotRead(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
	}{
		{name: "sqlite has no probe", dialect: "sqlite"},
		{name: "clickhouse has no probe", dialect: "clickhouse"},
		{name: "a dialect no descriptor describes has no probe", dialect: "nonesuch"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			query, args := revisionTableProbe(test.dialect, "", revisiontable.DefaultNames())

			c.Assert(query, qt.Equals, "")
			c.Assert(args, qt.IsNil)
		})
	}
}

// TestUnlistedObjectsSkipsWhatThePlanAlreadyNames is the guard against the one
// way this change could make the report worse: listing the same destruction
// twice.
//
// PostgreSQL is the live case — its reader hides schema_migrations but surfaces
// atlas_schema_revisions, so the probe finds a table the plan already carries.
func TestUnlistedObjectsSkipsWhatThePlanAlreadyNames(t *testing.T) {
	tests := []struct {
		name       string
		listed     []Object
		candidates []Object
		want       []Object
	}{
		{
			name:       "adds a table the reader hid",
			listed:     []Object{{Type: ObjectTypeTable, Name: "users"}},
			candidates: []Object{{Type: ObjectTypeTable, Name: revisiontable.Ptah}},
			want:       []Object{{Type: ObjectTypeTable, Name: revisiontable.Ptah}},
		},
		{
			name: "skips a table the reader already surfaced",
			listed: []Object{
				{Type: ObjectTypeTable, Name: "users"},
				{Type: ObjectTypeTable, Name: revisiontable.Atlas},
			},
			candidates: []Object{{Type: ObjectTypeTable, Name: revisiontable.Atlas}},
			want:       make([]Object, 0),
		},
		{
			name: "skips on name alone, ignoring a schema the reader qualified",
			listed: []Object{
				{Type: ObjectTypeTable, Schema: "dbo", Name: revisiontable.Atlas},
			},
			candidates: []Object{{Type: ObjectTypeTable, Name: revisiontable.Atlas}},
			want:       make([]Object, 0),
		},
		{
			name:   "adds each distinct name once",
			listed: []Object{{Type: ObjectTypeTable, Name: "users"}},
			candidates: []Object{
				{Type: ObjectTypeTable, Name: revisiontable.Atlas},
				{Type: ObjectTypeTable, Name: revisiontable.Ptah},
				{Type: ObjectTypeTable, Name: revisiontable.Atlas},
			},
			want: []Object{
				{Type: ObjectTypeTable, Name: revisiontable.Atlas},
				{Type: ObjectTypeTable, Name: revisiontable.Ptah},
			},
		},
		{
			name:       "a same-named object of another kind is not a duplicate",
			listed:     []Object{{Type: ObjectTypeView, Name: revisiontable.Ptah}},
			candidates: []Object{{Type: ObjectTypeTable, Name: revisiontable.Ptah}},
			want:       []Object{{Type: ObjectTypeTable, Name: revisiontable.Ptah}},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(unlistedObjects(test.listed, test.candidates), qt.DeepEquals, test.want)
		})
	}
}

// TestRevisionTableCoverageMatchesWriterBehavior pins which dialects probe for
// bookkeeping tables at all.
//
// SQLite is the control that stops this from being a blanket "always probe":
// its reader hides schema_migrations and its writer deliberately keeps that
// table (dropAllTables passes includeRevisionTable=false), so probing would put
// a survivor on a destruction plan. ClickHouse is the other control — its
// reader hides nothing, so the plan already names both tables.
func TestRevisionTableCoverageMatchesWriterBehavior(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		want    bool
	}{
		{name: "postgres hides schema_migrations and drops it", dialect: "postgres", want: true},
		{name: "cockroachdb shares the postgres reader", dialect: "cockroachdb", want: true},
		{name: "yugabytedb shares the postgres reader", dialect: "yugabytedb", want: true},
		{name: "mysql hides schema_migrations and drops it", dialect: "mysql", want: true},
		{name: "mariadb shares the mysql reader", dialect: "mariadb", want: true},
		{name: "sqlserver hides both revision tables and drops them", dialect: "sqlserver", want: true},
		{name: "sqlite hides schema_migrations but keeps it", dialect: "sqlite", want: false},
		{name: "clickhouse hides nothing", dialect: "clickhouse", want: false},
		{name: "a dialect no descriptor describes probes nothing", dialect: "nonesuch", want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(coverageFor(test.dialect).revisionTables, qt.Equals, test.want)
		})
	}
}

// TestInConnectedSchema_HappyPath names, on ClickHouse, the objects the reader
// reports with no schema in the connection's database, as the cleanup
// catalog names the rest, and leaves an object that names its schema, or
// carries its own statement, as it is.
func TestInConnectedSchema_HappyPath(t *testing.T) {
	const tail = " SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"
	c := qt.New(t)

	objects := inConnectedSchema([]Object{
		{Type: ObjectTypeTable, Name: "src"},
		{Type: ObjectTypeMaterializedView, Name: "mv"},
		{Type: ObjectTypeView, Name: "v"},
		{Type: ObjectTypeTable, Schema: "other", Name: "kept"},
		{Type: ObjectTypeTable, Name: ".inner_id.u1", Command: "DROP TABLE IF EXISTS `analytics`.`.inner_id.u1`" + tail},
	}, "clickhouse", "analytics")

	commands := make([]string, 0, len(objects))
	for _, object := range objects {
		commands = append(commands, dropCommand("clickhouse", object))
	}
	c.Assert(commands, qt.DeepEquals, []string{
		"DROP TABLE IF EXISTS `analytics`.`src`" + tail,
		"DROP VIEW IF EXISTS `analytics`.`mv`" + tail,
		"DROP VIEW IF EXISTS `analytics`.`v`" + tail,
		"DROP TABLE IF EXISTS `other`.`kept`" + tail,
		"DROP TABLE IF EXISTS `analytics`.`.inner_id.u1`" + tail,
	})
	c.Assert(objects[0].Schema, qt.Equals, "")
}

// TestInConnectedSchema_HappyPathWithoutSchema leaves every object as it is
// when the connection names no schema.
func TestInConnectedSchema_HappyPathWithoutSchema(t *testing.T) {
	c := qt.New(t)

	objects := inConnectedSchema([]Object{{Type: ObjectTypeTable, Name: "src"}}, "clickhouse", "")

	c.Assert(objects, qt.DeepEquals, []Object{{Type: ObjectTypeTable, Name: "src"}})
}
