package atlascompatpolicy_test

import (
	"regexp"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config/projectconfig"
	"ptah.run/core/hclext"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/feature/pgextension"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgpublication"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/envbool/envbooltest"
	"ptah.run/internal/mssqlstorage"
	migrationlint "ptah.run/migration/lint"
)

func TestResolveDefaultsToFullCompatibility(t *testing.T) {
	c := qt.New(t)
	envbooltest.Unset(atlascompatpolicy.StrictCompatEnvVar)(t)

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsFalse)
}

func TestResolveSelectsStrictCECompatibility(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "true")

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsTrue)
}

func TestResolveRejectsMalformedStrictSelector(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "")

	_, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.ErrorMatches,
		`invalid boolean value "" for PTAH_ATLAS_STRICT_COMPAT`)
}

func TestResolveStrictCERejectsEnabledExtensionEnvironment(t *testing.T) {
	for _, name := range []string{"PTAH_ATLAS_INSPECT_ALL_BLOCKS", "PTAH_SKIP_CHECKS"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
			t.Setenv(name, "true")

			_, err := atlascompatpolicy.Resolve()

			c.Assert(err, qt.ErrorMatches,
				`PTAH_ATLAS_STRICT_COMPAT does not allow `+name)
		})
	}
}

func TestResolveStrictCEAllowsExplicitlyDisabledExtensionEnvironment(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
	t.Setenv("PTAH_ATLAS_INSPECT_ALL_BLOCKS", "false")

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsTrue)
}

func TestResolveStrictCERejectsMalformedExtensionEnvironment(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
	t.Setenv("PTAH_ATLAS_INSPECT_ALL_BLOCKS", "yes")

	_, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.ErrorMatches,
		`invalid boolean value "yes" for PTAH_ATLAS_INSPECT_ALL_BLOCKS`)
}

func TestResolveStrictCERejectsPtahLogEnvironment(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
	t.Setenv("PTAH_LOG_FORMAT", "")

	_, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.ErrorMatches,
		`PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_LOG_FORMAT`)
}

func TestResolveStrictCERejectsTheRegistryNamespace(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
	// The community binary has no registry namespace setting, so a strict run
	// that consumed this one would fetch from a backend the oracle never
	// reaches. Presence alone is the refusal; the value is not read.
	t.Setenv("PTAH_ATLAS_REGISTRY", "")

	_, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.ErrorMatches,
		`PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_ATLAS_REGISTRY`)
}

func TestResolveStrictCERejectsTheProviderManifestVariable_FailurePath(t *testing.T) {
	for _, value := range []string{"", "providers.json"} {
		t.Run("value "+value, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
			// The community binary has no provider concept. Presence alone is
			// the refusal; the value is not read and no file is opened.
			t.Setenv("PTAH_PROVIDER_CONFIG", value)

			_, err := atlascompatpolicy.Resolve()

			c.Assert(err, qt.ErrorMatches,
				`PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_PROVIDER_CONFIG`)
		})
	}
}

func TestResolveStrictCERejectsTheRunnerVariable_FailurePath(t *testing.T) {
	for _, value := range []string{"", "ptah", "golang-migrate"} {
		t.Run("value "+value, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
			// The community binary wraps every file in a transaction of its own
			// and has no runner to select. Presence alone is the refusal, so
			// the default runner's name is refused too.
			t.Setenv("PTAH_RUNNER", value)

			_, err := atlascompatpolicy.Resolve()

			c.Assert(err, qt.ErrorMatches,
				`PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_RUNNER`)
		})
	}
}

// TestResolveStrictCEDoesNotRefuseTheRunnerNameByPrefix is the control for the
// refusal above: the variable is refused by its name, so a longer PTAH_RUNNER_*
// name, which an atlas.hcl getenv may read, still resolves.
func TestResolveStrictCEDoesNotRefuseTheRunnerNameByPrefix_HappyPath(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
	t.Setenv("PTAH_RUNNER_POOL", "x")

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsTrue)
}

func TestResolveFullCompatibilityAcceptsTheRunnerVariable_HappyPath(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "false")
	t.Setenv("PTAH_RUNNER", "golang-migrate")

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsFalse)
}

func TestResolveStrictCERejectsTheMigrateDiffExcludeVariable_FailurePath(t *testing.T) {
	for _, value := range []string{"", "manual", "*[type=policy]"} {
		t.Run("value "+value, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
			// The community binary has no --exclude on `migrate diff` and no
			// variable standing in for one. Presence alone is the refusal, so
			// an empty value is refused too.
			t.Setenv("PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE", value)

			_, err := atlascompatpolicy.Resolve()

			c.Assert(err, qt.ErrorMatches,
				`PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE`)
		})
	}
}

func TestResolveFullCompatibilityAcceptsTheMigrateDiffExcludeVariable_HappyPath(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "false")
	t.Setenv("PTAH_ATLAS_MIGRATE_DIFF_EXCLUDE", "*[type=policy]")

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsFalse)
}

func TestResolveStrictCERejectsTheMigrateDiffIncludeVariable_FailurePath(t *testing.T) {
	for _, value := range []string{"", "widgets", "public.tasks,public.tasks_v"} {
		t.Run("value "+value, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
			// The community binary has no --include on `migrate diff` and no
			// variable standing in for one. Presence alone is the refusal.
			t.Setenv("PTAH_ATLAS_MIGRATE_DIFF_INCLUDE", value)

			_, err := atlascompatpolicy.Resolve()

			c.Assert(err, qt.ErrorMatches,
				`PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_ATLAS_MIGRATE_DIFF_INCLUDE`)
		})
	}
}

func TestResolveFullCompatibilityAcceptsTheMigrateDiffIncludeVariable_HappyPath(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "false")
	t.Setenv("PTAH_ATLAS_MIGRATE_DIFF_INCLUDE", "widgets")

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsFalse)
}

// TestResolveStrictCEDoesNotRefuseTheProviderNamespaceByPrefix is the control
// for the refusal above: the variable is refused by its name, so another
// PTAH_PROVIDER_* name, which an atlas.hcl getenv may read, still resolves.
func TestResolveStrictCEDoesNotRefuseTheProviderNamespaceByPrefix_HappyPath(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
	t.Setenv("PTAH_PROVIDER_CONFIGURED_BY_USER", "x")

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsTrue)
}

func TestResolveFullCompatibilityAcceptsTheProviderManifestVariable_HappyPath(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "false")
	t.Setenv("PTAH_PROVIDER_CONFIG", "providers.json")

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsFalse)
}

func TestResolveFullCompatibilityDoesNotInspectExtensionEnvironment(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "false")
	t.Setenv("PTAH_ATLAS_INSPECT_ALL_BLOCKS", "yes")

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsFalse)
}

func TestResolveStrictCEAllowsAtlasProjectInputEnvironment(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
	t.Setenv("PTAH_ATLAS_PROJECT_CONFIG_E2E_URL", "sqlite://project.db")

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsTrue)
}

func TestStrictCEValidatesBoundFlagEnvironment(t *testing.T) {
	c := qt.New(t)
	policy := atlascompatpolicy.StrictCE()

	c.Assert(policy.ValidateFlagEnvironment("PTAH_URL", "sqlite://db", "string"),
		qt.ErrorMatches, `PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_URL`)
	c.Assert(policy.ValidateFlagEnvironment("PTAH_DRY_RUN", "true", "bool"),
		qt.ErrorMatches, `PTAH_ATLAS_STRICT_COMPAT does not allow PTAH_DRY_RUN`)
	c.Assert(policy.ValidateFlagEnvironment("PTAH_DRY_RUN", "false", "bool"), qt.IsNil)
	c.Assert(policy.ValidateFlagEnvironment("PTAH_DRY_RUN", "", "bool"),
		qt.ErrorMatches, `invalid boolean value "" for PTAH_DRY_RUN`)
}

func TestResolveStrictCERetainsSafetyEnvironment(t *testing.T) {
	c := qt.New(t)
	t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
	t.Setenv("PTAH_ATLAS_ALLOW_UNMATCHED_EXCLUDE", "1")
	t.Setenv("PTAH_HCL_STRICT_REDECLARATIONS", "1")
	t.Setenv("PTAH_STRICT_DIR_QUERY", "1")
	t.Setenv("PTAH_ALLOW_NONINTERACTIVE_EDIT", "1")
	// Retained rather than gated: a true spelling restores the DROP TABLE the
	// pinned community binary plans for a SQLite virtual table anyway, so it
	// adds no Atlas capability for strict mode to refuse.
	t.Setenv("PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP", "1")
	// Same grounds: the refusal this lifts is Ptah's own, and the pinned
	// binary plans the drops regardless, so gating it would make strict mode
	// the one place Ptah is stricter than the binary it matches.
	t.Setenv("PTAH_SQLITE_ALLOW_UNREGISTERED_VIRTUAL_MODULE", "1")

	policy, err := atlascompatpolicy.Resolve()

	c.Assert(err, qt.IsNil)
	c.Assert(policy.IsStrictCE(), qt.IsTrue)
}

func TestResolveStrictCERejectsMalformedRetainedEnvironment(t *testing.T) {
	for _, name := range []string{
		"PTAH_ALLOW_NONINTERACTIVE_EDIT",
		"PTAH_ATLAS_ALLOW_UNMATCHED_EXCLUDE",
		"PTAH_HCL_STRICT_REDECLARATIONS",
		"PTAH_SQLITE_ALLOW_UNREGISTERED_VIRTUAL_MODULE",
		"PTAH_SQLITE_ALLOW_VIRTUAL_TABLE_DROP",
		"PTAH_STRICT_DIR_QUERY",
	} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			t.Setenv(atlascompatpolicy.StrictCompatEnvVar, "1")
			t.Setenv(name, "maybe")

			_, err := atlascompatpolicy.Resolve()

			c.Assert(err, qt.ErrorMatches,
				`invalid boolean value "maybe" for `+name)
		})
	}
}

func TestStrictCEValidatesDesiredSchemaExtensions(t *testing.T) {
	tests := []struct {
		name     string
		database *schemamodel.Database
	}{
		{name: "extensions", database: &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(
			must.Must(pgextension.DesiredObject(pgextension.Ref("pgcrypto"), pgextension.DesiredExtension{Schema: "extensions"}))))}},
		{name: "functions", database: &schemamodel.Database{Functions: []schemamodel.Function{{}}}},
		{name: "standalone sequences", database: &schemamodel.Database{Sequences: []schemamodel.Sequence{{}}}},
		{name: "domains", database: &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(
			must.Must(pgtype.DesiredObject(pgtype.Ref(pgtype.DomainKind, "", "email"), &pgtype.DesiredDomain{BaseType: "text"}))))}},
		{name: "composite types", database: &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(
			must.Must(pgtype.DesiredObject(pgtype.Ref(pgtype.CompositeKind, "", "addr"),
				&pgtype.DesiredComposite{Attributes: []pgtype.Attribute{{Name: "street", Type: "text"}}}))))}},
		{name: "range types", database: &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(
			must.Must(pgtype.DesiredObject(pgtype.Ref(pgtype.RangeKind, "", "span"), &pgtype.DesiredRange{Subtype: "int4"}))))}},
		{name: "views", database: &schemamodel.Database{Views: []schemamodel.View{{}}}},
		{name: "materialized views", database: &schemamodel.Database{MaterializedViews: []schemamodel.MaterializedView{{}}}},
		{name: "triggers", database: &schemamodel.Database{Triggers: []schemamodel.Trigger{{}}}},
		{name: "row-level security policies", database: &schemamodel.Database{RLSPolicies: []schemamodel.RLSPolicy{{}}}},
		{name: "row-level security settings", database: &schemamodel.Database{RLSEnabledTables: []schemamodel.RLSEnabledTable{{}}}},
		{name: "row-level security policies", database: &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(
			must.Must(pgpolicy.DesiredPolicyObject(pgpolicy.PolicyRef("", "users", "tenant"), pgpolicy.DesiredPolicy{}))))}},
		{name: "row-level security settings", database: &schemamodel.Database{Tables: []schemamodel.Table{{Name: "users",
			Facets: must.Must(schemaext.NewFacets(&pgpolicy.DesiredTableState{}))}}}},
		{name: "roles", database: &schemamodel.Database{Roles: []schemamodel.Role{{}}}},
		{name: "grants", database: &schemamodel.Database{Grants: []schemamodel.Grant{{}}}},
		{name: "default privileges", database: defaultPrivilegeSchema()},
		{name: "publications", database: &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(
			must.Must(pgpublication.DesiredObject(pgpublication.Ref("orders"), pgpublication.DesiredPublication{}))))}},
		{name: "managed data", database: &schemamodel.Database{ManagedData: []schemamodel.ManagedData{{}}}},
		{name: "API export metadata", database: &schemamodel.Database{Tables: []schemamodel.Table{{Name: "users", APIName: "Account"}}}},
		{name: "table partitioning", database: &schemamodel.Database{Tables: []schemamodel.Table{{Facets: must.Must(schemaext.NewFacets(&pgtable.DesiredPartition{}))}}}},
		{name: "table partitioning", database: &schemamodel.Database{Tables: []schemamodel.Table{{Facets: must.Must(schemaext.NewFacets(&pgtable.DesiredPartitionMember{}))}}}},
		{name: "platform overrides", database: &schemamodel.Database{Fields: []schemamodel.Field{{Overrides: map[string]map[string]string{"mysql": {"type": "bigint"}}}}}},
		{name: "enum comments", database: &schemamodel.Database{Enums: []schemamodel.Enum{{Name: "mood", Values: []string{"ok"}, Comment: "x"}}}},
		{name: "temporal keys", database: &schemamodel.Database{Tables: []schemamodel.Table{{
			Name: "rooms", PrimaryKey: []string{"id", "valid_at"}, PrimaryKeyWithoutOverlaps: true,
		}}}},
		{name: "temporal keys", database: &schemamodel.Database{Constraints: []schemamodel.Constraint{{
			Name: "rooms_uq", Type: "UNIQUE", Table: "rooms", Columns: []string{"id", "valid_at"}, WithoutOverlaps: true,
		}}}},
		{name: "temporal keys", database: &schemamodel.Database{Constraints: []schemamodel.Constraint{{
			Name: "bookings_fk", Type: "FOREIGN KEY", Table: "bookings", Columns: []string{"room_id", "valid_at"},
			ForeignTable: "rooms", ForeignColumns: []string{"id", "valid_at"}, Period: true,
		}}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			err := atlascompatpolicy.StrictCE().ValidateDesiredSchema(test.database)

			c.Assert(err, qt.ErrorMatches,
				`Atlas Community Edition strict compatibility does not support desired schema `+test.name)
		})
	}
}

// A facet bound to an engine the Community Edition has no driver for is
// refused as an object bound to it is, before a dev database of another
// dialect leaves it out. Full compatibility keeps it.
func TestStrictCEValidatesDesiredFacetTargets(t *testing.T) {
	codec := must.Must(must.Must(schemaext.NewFacets(&chschema.DesiredColumn{Codec: "ZSTD(3)"})).WithTargetScope(chschema.ColumnKind, "clickhouse"))
	tests := []struct {
		name     string
		database *schemamodel.Database
	}{
		{name: "a column", database: &schemamodel.Database{Fields: []schemamodel.Field{{Name: "body", Facets: codec}}}},
		{name: "a table", database: &schemamodel.Database{Tables: []schemamodel.Table{{Name: "t", Facets: codec}}}},
		{name: "a value the target left out", database: &schemamodel.Database{Fields: []schemamodel.Field{{Name: "body",
			Facets: must.Must(codec.ForTarget(must.Must(schemaext.NewTargetSelection("sqlite"))))}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := atlascompatpolicy.StrictCE().ValidateDesiredSchema(test.database)

			c.Assert(err, qt.ErrorMatches,
				`desired schema facet ptah.run/clickhouse/column: Atlas Community Edition strict compatibility does not support database dialect "clickhouse"`)
			c.Assert(atlascompatpolicy.Full().ValidateDesiredSchema(test.database), qt.IsNil)
		})
	}
}

func TestStrictCEValidatesInspectedSchemaExtensions(t *testing.T) {
	c := qt.New(t)
	err := atlascompatpolicy.StrictCE().ValidateInspectedSchema(&schemamodel.Database{
		Views: []schemamodel.View{{Name: "active_users"}},
	})

	c.Assert(err, qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support inspected schema views`)
	c.Assert(atlascompatpolicy.Full().ValidateInspectedSchema(&schemamodel.Database{
		Views: []schemamodel.View{{Name: "active_users"}},
	}),
		qt.IsNil,
	)
}

// temporalKeysDatabase holds a WITHOUT OVERLAPS primary key and a PERIOD
// foreign key onto it.
func temporalKeysDatabase() *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{
			{Name: "rooms", PrimaryKey: []string{"id", "valid_at"}, PrimaryKeyWithoutOverlaps: true},
			{Name: "bookings"},
		},
		Constraints: []schemamodel.Constraint{{
			Name: "bookings_fk", Type: "FOREIGN KEY", Table: "bookings", Columns: []string{"room_id", "valid_at"},
			ForeignTable: "rooms", ForeignColumns: []string{"id", "valid_at"}, Period: true,
		}},
	}
}

// TestStrictCERefusesInspectedTemporalKeys refuses temporal keys read from a
// database too. Measured on v1.4.0 against PostgreSQL 18.6, the pinned
// inspector describes a WITHOUT OVERLAPS key without the clause and fails on a
// database whose foreign key uses PERIOD. The default surface keeps both sides.
func TestStrictCERefusesInspectedTemporalKeys(t *testing.T) {
	c := qt.New(t)

	c.Assert(atlascompatpolicy.StrictCE().ValidateInspectedSchema(temporalKeysDatabase()), qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support inspected schema temporal keys`)
	c.Assert(atlascompatpolicy.Full().ValidateInspectedSchema(temporalKeysDatabase()), qt.IsNil)
	c.Assert(atlascompatpolicy.Full().ValidateDesiredSchema(temporalKeysDatabase()), qt.IsNil)
}

// TestStrictCEIgnoresOnlyInspectedSystemPlpgsqlExtension pins the carve-out
// strict mode makes for the server's procedural language: plpgsql read from a
// server passes, and any other extension, or a declared plpgsql, is refused.
func TestStrictCEIgnoresOnlyInspectedSystemPlpgsqlExtension(t *testing.T) {
	c := qt.New(t)
	policy := atlascompatpolicy.StrictCE()
	declared := func(names ...string) *schemamodel.Database {
		var objects []schemaext.Object
		for _, name := range names {
			objects = append(objects, must.Must(pgextension.DesiredObject(pgextension.Ref(name), pgextension.DesiredExtension{})))
		}
		return &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(objects...))}
	}

	c.Assert(policy.ValidateInspectedSchema(declared("plpgsql")), qt.IsNil)
	c.Assert(policy.ValidateSchemaCleanSnapshot(declared("plpgsql")), qt.IsNil)
	c.Assert(policy.ValidateInspectedSchema(declared("plpgsql", "citext")), qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support inspected schema extensions`)
	c.Assert(policy.ValidateSchemaCleanSnapshot(declared("citext")), qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support cleaning live schema extensions`)
	c.Assert(policy.ValidateDesiredSchema(declared("plpgsql")), qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support desired schema extensions`)
}

// TestPrepareInspectedSchemaRemovesTheOwnedPlpgsqlBaseline pins the read side:
// strict mode leaves the server's plpgsql out of an inspection read as the
// extension owner's object, and refuses one that holds another extension.
func TestPrepareInspectedSchemaRemovesTheOwnedPlpgsqlBaseline(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	read := func(names ...string) *catalog.Database {
		var objects []schemaext.Object
		for _, name := range names {
			objects = append(objects, must.Must(pgextension.ObservedObject(pgextension.Ref(name), pgextension.ObservedExtension{Schema: "pg_catalog", Version: "1.0"})))
		}
		return &catalog.Database{FeatureObjects: must.Must(schemaext.NewObjects(objects...)),
			FeatureCoverage: must.Must(pgextension.CompleteCoverage(schemaext.Observed))}
	}
	baseline := read("plpgsql")

	prepared, err := atlascompatpolicy.StrictCE().PrepareInspectedSchema(t.Context(), baseline, "postgres", runtime)

	c.Assert(err, qt.IsNil)
	c.Assert(prepared.FeatureObjects.Len(), qt.Equals, 0)
	c.Assert(baseline.FeatureObjects.Len(), qt.Equals, 1)
	_, err = atlascompatpolicy.StrictCE().PrepareInspectedSchema(t.Context(), read("plpgsql", "citext"), "postgres", runtime)
	c.Assert(err, qt.ErrorMatches, `Atlas Community Edition strict compatibility does not support inspected schema extensions`)
}

func TestStrictCEIgnoresOnlyInspectedPostgresPublicUsageBaseline(t *testing.T) {
	c := qt.New(t)
	policy := atlascompatpolicy.StrictCE()
	baseline := schemamodel.Grant{
		Role:       "PUBLIC",
		Privileges: []string{"USAGE"},
		OnSchema:   "public",
		GrantedBy:  "database_owner",
	}
	c.Assert(policy.ValidateInspectedSchema(&schemamodel.Database{
		Grants: []schemamodel.Grant{baseline},
	}), qt.IsNil)
	c.Assert(policy.ValidateSchemaCleanSnapshot(&schemamodel.Database{
		Grants: []schemamodel.Grant{baseline},
	}), qt.IsNil)

	for _, grant := range []schemamodel.Grant{
		{Role: "app", Privileges: []string{"USAGE"}, OnSchema: "public"},
		{Role: "PUBLIC", Privileges: []string{"CREATE"}, OnSchema: "public", WithOption: true},
		{Role: "app", Privileges: []string{"CREATE"}, OnSchema: "public"},
		{Role: "PUBLIC", Privileges: []string{"CREATE"}, OnSchema: "app"},
		{Role: "PUBLIC", Privileges: []string{"USAGE", "OTHER"}, OnSchema: "public"},
		{Role: "PUBLIC", Privileges: []string{"USAGE"}, OnSchema: "app"},
		{Role: "PUBLIC", Privileges: []string{"USAGE"}, OnSchema: " public"},
		{Role: "PUBLIC", Privileges: []string{"USAGE"}, OnSchema: "public "},
		{Role: "PUBLIC", Privileges: []string{"USAGE"}, OnSchema: "PUBLIC"},
		{Role: "PUBLIC", Privileges: []string{"USAGE"}, OnSchema: "public", WithOption: true},
	} {
		err := policy.ValidateInspectedSchema(&schemamodel.Database{
			Grants: []schemamodel.Grant{grant},
		})
		c.Assert(err, qt.ErrorMatches,
			`Atlas Community Edition strict compatibility does not support inspected schema grants`)
		err = policy.ValidateSchemaCleanSnapshot(&schemamodel.Database{
			Grants: []schemamodel.Grant{grant},
		})
		c.Assert(err, qt.ErrorMatches,
			`Atlas Community Edition strict compatibility does not support cleaning live schema grants`)
	}

	err := policy.ValidateDesiredSchema(&schemamodel.Database{
		Grants: []schemamodel.Grant{baseline},
	})
	c.Assert(err, qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support desired schema grants`)
}

func TestPrepareInspectedSchemaRemovesOnlyStrictPostgresBaselines(t *testing.T) {
	c := qt.New(t)
	runtime, err := builtin.New()
	c.Assert(err, qt.IsNil)
	baseline := &catalog.Database{
		FeatureObjects: must.Must(schemaext.NewObjects(must.Must(pgextension.ObservedObject(pgextension.Ref("plpgsql"),
			pgextension.ObservedExtension{Schema: "pg_catalog", Version: "1.0"})))),
		FeatureCoverage: must.Must(pgextension.CompleteCoverage(schemaext.Observed)),
		Grants: []catalog.Grant{{
			Role:       "PUBLIC",
			Privilege:  "USAGE",
			ObjectType: "SCHEMA",
			ObjectName: "public",
			GrantedBy:  "database_owner",
		}},
	}

	prepared, err := atlascompatpolicy.StrictCE().PrepareInspectedSchema(t.Context(), baseline, "postgres", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(prepared, qt.Not(qt.Equals), baseline)
	c.Assert(prepared.FeatureObjects.Len(), qt.Equals, 0)
	c.Assert(prepared.Grants, qt.HasLen, 0)
	c.Assert(baseline.FeatureObjects.Len(), qt.Equals, 1)
	c.Assert(baseline.Grants, qt.HasLen, 1)

	full, err := atlascompatpolicy.Full().PrepareInspectedSchema(t.Context(), baseline, "postgres", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(full, qt.Equals, baseline)
	c.Assert(full.FeatureObjects.Len(), qt.Equals, 1)
	c.Assert(full.Grants, qt.HasLen, 1)
}

// A grant on the schema " public" or "PUBLIC" is not the baseline PostgreSQL
// gives the schema public: the catalog holds them as other schemas, and the
// strict refusal has to see the grant an author issued on one.
func TestPrepareInspectedSchemaRefusesTheUsageOfAnotherPublicSchema(t *testing.T) {
	for _, schema := range []string{" public", "PUBLIC"} {
		t.Run(schema, func(t *testing.T) {
			c := qt.New(t)
			runtime, err := builtin.New()
			c.Assert(err, qt.IsNil)
			other := &catalog.Database{
				Grants: []catalog.Grant{{
					Role:       "PUBLIC",
					Privilege:  "USAGE",
					ObjectType: "SCHEMA",
					ObjectName: schema,
					GrantedBy:  "database_owner",
				}},
			}

			prepared, err := atlascompatpolicy.StrictCE().PrepareInspectedSchema(t.Context(), other, "postgres", runtime)

			c.Assert(err, qt.ErrorMatches, `Atlas Community Edition strict compatibility does not support inspected schema grants`)
			c.Assert(prepared, qt.IsNil)
		})
	}
}

func TestFullCompatibilityRetainsDesiredSchemaExtensions(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{
		FeatureObjects: must.Must(schemaext.NewObjects(must.Must(pgextension.DesiredObject(pgextension.Ref("citext"), pgextension.DesiredExtension{})))),
		Tables: []schemamodel.Table{{
			Facets: must.Must(schemaext.NewFacets(&pgtable.DesiredPartition{Type: "RANGE"})),
		}},
		Fields: []schemamodel.Field{{
			Overrides: map[string]map[string]string{"mysql": {"type": "bigint"}},
		}},
	}

	err := atlascompatpolicy.Full().ValidateDesiredSchema(database)

	c.Assert(err, qt.IsNil)
}

func TestStrictCEValidatesLiveSchemaCleanObjects(t *testing.T) {
	c := qt.New(t)
	policy := atlascompatpolicy.StrictCE()
	for _, kind := range []string{"table", "foreign_key", "enum"} {
		t.Run("accepts "+kind, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(policy.ValidateSchemaCleanObject(atlascompatpolicy.LiveSchemaObject{
				Kind: kind,
				Name: "kept",
			}), qt.IsNil)
		})
	}
	for _, kind := range []string{
		"aggregate",
		"collation",
		"composite",
		"default_privilege",
		"domain",
		"event",
		"foreign_table",
		"function",
		"materialized_view",
		"procedure",
		"range",
		"sequence",
		"view",
	} {
		t.Run("refuses "+kind, func(t *testing.T) {
			c := qt.New(t)
			err := policy.ValidateSchemaCleanObject(atlascompatpolicy.LiveSchemaObject{
				Kind: kind,
				Name: "pro_object",
			})

			c.Assert(err, qt.ErrorMatches,
				`Atlas Community Edition strict compatibility does not support cleaning live schema `+
					kind+` "pro_object"`)
		})
	}
	c.Assert(atlascompatpolicy.Full().ValidateSchemaCleanObject(atlascompatpolicy.LiveSchemaObject{
		Kind: "view",
		Name: "retained_by_full_mode",
	}),
		qt.IsNil,
	)
}

func TestStrictCEAcceptsImplicitSchemaCleanSequence(t *testing.T) {
	c := qt.New(t)
	c.Assert(atlascompatpolicy.StrictCE().ValidateSchemaCleanObject(atlascompatpolicy.LiveSchemaObject{
		Kind:             "sequence",
		Name:             "users_id_seq",
		ImplicitSequence: true,
	}),
		qt.IsNil,
	)
}

func TestStrictCEValidatesUnmodeledLiveSchemaInspectObjects(t *testing.T) {
	c := qt.New(t)
	policy := atlascompatpolicy.StrictCE()

	c.Assert(policy.ValidateLiveSchemaObject(atlascompatpolicy.LiveSchemaObject{
		Kind:             "sequence",
		Name:             "users_id_seq",
		ImplicitSequence: true,
	}), qt.IsNil)
	err := policy.ValidateLiveSchemaObject(atlascompatpolicy.LiveSchemaObject{
		Kind: "procedure",
		Name: "refresh_users()",
	})

	c.Assert(err, qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support inspecting live schema procedure "refresh_users\(\)"`)
	c.Assert(atlascompatpolicy.Full().ValidateLiveSchemaObject(atlascompatpolicy.LiveSchemaObject{
		Kind: "procedure",
		Name: "retained_by_full_mode()",
	}),
		qt.IsNil,
	)
}

func TestStrictCEValidatesUnlistedLiveSchemaCleanObjects(t *testing.T) {
	c := qt.New(t)
	database := &schemamodel.Database{Triggers: []schemamodel.Trigger{{Name: "users_audit"}}}

	err := atlascompatpolicy.StrictCE().ValidateSchemaCleanSnapshot(database)

	c.Assert(err, qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support cleaning live schema triggers`)
	c.Assert(atlascompatpolicy.Full().ValidateSchemaCleanSnapshot(database), qt.IsNil)
}

// TestStrictCERefusesCleaningLiveDefaultPrivileges covers the cleanup-snapshot
// list, which the desired-schema table above cannot reach. A default privilege
// is not one of the named objects a cleanup plan lists, so a desired-schema
// entry on its own would leave strict `schema clean` destroying an object
// strict mode says it does not model.
func TestStrictCERefusesCleaningLiveDefaultPrivileges(t *testing.T) {
	c := qt.New(t)
	database := defaultPrivilegeSchema()

	err := atlascompatpolicy.StrictCE().ValidateSchemaCleanSnapshot(database)

	c.Assert(err, qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support cleaning live schema default privileges`)
	c.Assert(atlascompatpolicy.Full().ValidateSchemaCleanSnapshot(database), qt.IsNil)
	// The inspected path shares the desired-schema list and no baseline filter
	// touches it: a carve-out added by analogy with plpgsql or the PUBLIC USAGE
	// grant would drop the authored row and redden this assertion.
	c.Assert(atlascompatpolicy.StrictCE().ValidateInspectedSchema(database), qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support inspected schema default privileges`)
	// A stock PostgreSQL database carries no pg_default_acl rows, so strict mode
	// accepts an ordinary cleanup snapshot without a carve-out.
	c.Assert(atlascompatpolicy.StrictCE().ValidateSchemaCleanSnapshot(&schemamodel.Database{}), qt.IsNil)
}

func TestStrictCEUnknownHCLPolicy(t *testing.T) {
	c := qt.New(t)
	c.Assert(atlascompatpolicy.StrictCE().IgnoreUnknownHCLNames(), qt.IsFalse)
	c.Assert(atlascompatpolicy.Full().IgnoreUnknownHCLNames(), qt.IsTrue)
}

// The full surface keeps the PostgreSQL fill from a column's declared default
// before SET NOT NULL; strict CE mode plans without it, as Atlas CE
// does.
func TestStrictCENullBackfillPolicy(t *testing.T) {
	c := qt.New(t)
	c.Assert(atlascompatpolicy.StrictCE().FillsNullRowsWithDefault(), qt.IsFalse)
	c.Assert(atlascompatpolicy.Full().FillsNullRowsWithDefault(), qt.IsTrue)
}

// Both policies count the `migrate lint` summary the way the community binary
// does; strict CE mode also leaves out the kinds of object it does not read.
func TestLintChangeCountPolicy(t *testing.T) {
	c := qt.New(t)
	c.Assert(atlascompatpolicy.StrictCE().LintChangeCount(), qt.Equals, migrationlint.ChangeCountAtlasCommunity)
	c.Assert(atlascompatpolicy.Full().LintChangeCount(), qt.Equals, migrationlint.ChangeCountAtlas)
}

func TestStrictCERejectsProSchemaInspectTemplateFunctions(t *testing.T) {
	for _, name := range []string{"hcl", "split", "write"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			err := atlascompatpolicy.StrictCE().ValidateSchemaInspectFormat(
				`{{ sql . | ` + name + ` }}`,
			)

			c.Assert(err, qt.ErrorMatches,
				`Atlas Community Edition strict compatibility does not support schema inspect template function "`+name+`"`)
		})
	}
}

func TestSchemaInspectTemplatePolicyPreservesLiteralsAndFullHelpers(t *testing.T) {
	c := qt.New(t)
	c.Assert(atlascompatpolicy.StrictCE().ValidateSchemaInspectFormat(`{{ "hcl split write" }}`),
		qt.IsNil,
	)
	c.Assert(atlascompatpolicy.Full().ValidateSchemaInspectFormat(`{{ hcl . | split | write "out" }}`),
		qt.IsNil,
	)
}

func TestStrictCERefusesIgnoredProjectConfigConstructs(t *testing.T) {
	c := qt.New(t)
	config := projectconfig.Config{IgnoredConstructs: []projectconfig.IgnoredAtlasConstruct{{
		Name:     "pro_option",
		Kind:     "attribute",
		Filename: "atlas.hcl",
		Line:     7,
	}}}

	err := atlascompatpolicy.StrictCE().ValidateProjectConfig(config)

	c.Assert(err, qt.ErrorMatches,
		`Atlas Community Edition strict compatibility refuses ignored atlas.hcl attribute "pro_option" at atlas.hcl:7`)
	c.Assert(atlascompatpolicy.Full().ValidateProjectConfig(config), qt.IsNil)
}

// TestStrictCERefusesEnvInclude keeps strict mode refusing env.include, which
// the pinned binary copies into --include and then refuses on schema apply. Full
// mode honors the list.
func TestStrictCERefusesEnvInclude(t *testing.T) {
	c := qt.New(t)
	config := projectconfig.Config{Include: []string{"users"}, IncludeOrigin: "atlas.hcl"}

	err := atlascompatpolicy.StrictCE().ValidateProjectConfig(config)

	c.Assert(err, qt.ErrorMatches,
		`Atlas Community Edition strict compatibility refuses the env include in atlas\.hcl`)
	c.Assert(atlascompatpolicy.Full().ValidateProjectConfig(config), qt.IsNil)
}

// TestStrictCERefusesThePreApplyDriftCheck pins the refusal of the drift
// block: the pinned binary has no drift check, so strict mode cannot run one,
// and it says so rather than calling the block ignored. Full mode runs it.
func TestStrictCERefusesThePreApplyDriftCheck(t *testing.T) {
	c := qt.New(t)
	config := projectconfig.Config{PreApplyDrift: &projectconfig.PreApplyDrift{
		OnError:  projectconfig.DriftOnErrorFail,
		Filename: "atlas.hcl",
		Line:     8,
	}}

	err := atlascompatpolicy.StrictCE().ValidateProjectConfig(config)

	c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(`Atlas Community Edition strict compatibility refuses atlas.hcl check "migrate_apply" drift at atlas.hcl:8: `+
		`the pre-apply drift check is a capability Community Edition lacks`))
	c.Assert(atlascompatpolicy.Full().ValidateProjectConfig(config), qt.IsNil)
}

func TestStrictCERefusesUnenforceableSchemaApplyLintPolicy(t *testing.T) {
	c := qt.New(t)
	config := projectconfig.Config{Lint: projectconfig.LintConfig{
		RuleConfigs: map[string]projectconfig.LintRuleConfig{
			"DS": {Severity: "error"},
		},
	}}

	err := atlascompatpolicy.StrictCE().ValidateSchemaApplyConfig(config)

	c.Assert(err, qt.ErrorMatches,
		`Atlas Community Edition strict compatibility cannot enforce atlas.hcl lint policy during schema apply`)
	c.Assert(atlascompatpolicy.Full().ValidateSchemaApplyConfig(config), qt.IsNil)
	c.Assert(atlascompatpolicy.StrictCE().ValidateSchemaApplyConfig(projectconfig.Config{}),
		qt.IsNil,
	)
}

func TestStrictCEDatabaseDialectPolicy(t *testing.T) {
	for _, rawURL := range []string{
		"clickhouse://localhost/app",
		"cockroachdb://localhost/app",
		"yugabytedb://localhost/app",
		"sqlserver://localhost/app",
		// A docker URL is judged by the engine it would start.
		"docker+sqlserver://_/mssql:2022/dev",
		"docker+clickhouse://_/clickhouse:24/dev",
	} {
		t.Run(rawURL, func(t *testing.T) {
			c := qt.New(t)
			err := atlascompatpolicy.StrictCE().ValidateURL(rawURL)

			c.Assert(err, qt.ErrorMatches,
				`Atlas Community Edition strict compatibility does not support database dialect ".+"`)
			c.Assert(atlascompatpolicy.Full().ValidateURL(rawURL), qt.IsNil)
		})
	}

	for _, rawURL := range []string{
		"postgres://localhost/app",
		"mysql://localhost/app",
		"mariadb://localhost/app",
		"sqlite://app.db",
		"file://schema.hcl",
		"env://schema.src",
		"docker+postgres://_/postgres:17/dev",
	} {
		t.Run(rawURL, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(atlascompatpolicy.StrictCE().ValidateURL(rawURL), qt.IsNil)
		})
	}
}

// The pinned binary does not apply ssl-ca, so strict mode refuses a
// URL that relies on it, in every MySQL-family form. The default profile keeps
// it, and a URL without it stays accepted.
func TestStrictCERefusesTheCABundleParameter(t *testing.T) {
	t.Run("a client identity without a private CA", func(t *testing.T) {
		c := qt.New(t)
		const raw = "maria://app@tcp(localhost:3306)/shop?SSL_CERT=cert.pem&ssl-key=key.pem"
		c.Assert(atlascompatpolicy.StrictCE().ValidateURL(raw), qt.ErrorMatches, `.*does not support ssl-cert and ssl-key`)
		c.Assert(atlascompatpolicy.Full().ValidateURL(raw), qt.IsNil)
	})
	t.Run("a mode without a private CA", func(t *testing.T) {
		c := qt.New(t)
		const raw = "mysql://app@localhost:3306/shop?ssl_mode=VERIFY_IDENTITY"
		c.Assert(atlascompatpolicy.StrictCE().ValidateURL(raw), qt.ErrorMatches,
			`Atlas Community Edition strict compatibility does not support the ssl-mode URL parameter`)
		c.Assert(atlascompatpolicy.Full().ValidateURL(raw), qt.IsNil)
	})
	for _, rawURL := range []string{
		"mysql://app@localhost:3306/shop?ssl-ca=/etc/mysql/ca.pem",
		"mysql://app@localhost:3306/shop?ssl-ca=/etc/mysql/ca.pem&ssl-mode=VERIFY_CA",
		" mariadb://app@localhost:3306/shop?tls=true&ssl-ca=ca.pem ",
		"maria://app@tcp(localhost:3306)/shop?ssl-ca=/etc/mysql/ca.pem",
		"mysql://app@localhost:3306/shop?SSL_CA=/etc/mysql/ca.pem",
		// The parser refuses this one for tls=false; strict mode names the
		// parameter CE lacks rather than the contradiction.
		"mysql://app@localhost:3306/shop?ssl-ca=/etc/mysql/ca.pem&tls=false",
	} {
		t.Run(rawURL, func(t *testing.T) {
			c := qt.New(t)

			err := atlascompatpolicy.StrictCE().ValidateURL(rawURL)

			c.Assert(err, qt.ErrorMatches, `Atlas Community Edition strict compatibility does not support the ssl-ca URL parameter`)
			c.Assert(atlascompatpolicy.Full().ValidateURL(rawURL), qt.IsNil)
		})
	}
	t.Run("a URL with tls=true alone", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(atlascompatpolicy.StrictCE().ValidateURL("mysql://app@localhost:3306/shop?tls=true"), qt.IsNil)
	})
}

// A docker engine Ptah starts and the pinned binary does not is refused in
// that binary's words, and only in strict mode.
func TestStrictCEDockerExtensionEnginePolicy(t *testing.T) {
	for _, row := range []struct{ rawURL, image string }{
		{"docker://ydb/26.2.1.14/local", "ydb"},
		{"docker://ydb", "ydb"},
		// An engine only a provider serves has no descriptor to say so; the
		// provider catalog does.
		{"docker://duckdb/1/dev", "duckdb"},
	} {
		t.Run(row.rawURL, func(t *testing.T) {
			c := qt.New(t)

			err := atlascompatpolicy.StrictCE().ValidateURL(row.rawURL)

			c.Assert(err, qt.ErrorMatches, `unsupported docker image "`+row.image+`"`)
			c.Assert(atlascompatpolicy.Full().ValidateURL(row.rawURL), qt.IsNil)
		})
	}
}

// No Atlas edition has a YDB driver, so the strict profile answers a YDB URL
// the way the pinned community binary answers it: `sql/sqlclient: unknown
// driver`, with the scheme as the URL spells it. The default profile keeps it.
func TestStrictCERefusesAYDBURLInTheBinarysWords(t *testing.T) {
	tests := []struct {
		name   string
		rawURL string
		want   string
	}{
		{name: "plaintext", rawURL: "ydb://localhost:2136/local",
			want: `sql/sqlclient: unknown driver "ydb". See: https://atlasgo.io/url`},
		{name: "TLS, spaced", rawURL: " ydbs://localhost:2135/local ",
			want: `sql/sqlclient: unknown driver "ydbs". See: https://atlasgo.io/url`},
		{name: "an engine only a provider serves", rawURL: "duckdb:///tmp/app.db",
			want: `sql/sqlclient: unknown driver "duckdb". See: https://atlasgo.io/url`},
		{name: "Spanner, which only its provider serves", rawURL: "spanner://localhost:5432/app",
			want: `sql/sqlclient: unknown driver "spanner". See: https://atlasgo.io/url`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(atlascompatpolicy.StrictCE().ValidateURL(test.rawURL), qt.ErrorMatches, regexp.QuoteMeta(test.want))
			c.Assert(atlascompatpolicy.Full().ValidateURL(test.rawURL), qt.IsNil)
		})
	}
}

// A connection's resolved dialect and a project env's URL meet the same
// refusal, so a YDB URL that reaches strict mode by either path reads alike.
func TestStrictCERefusesAProviderOnlyDialectInTheBinarysWords(t *testing.T) {
	c := qt.New(t)
	const want = `sql/sqlclient: unknown driver "duckdb". See: https://atlasgo.io/url`

	c.Assert(atlascompatpolicy.StrictCE().ValidateDialect(" DuckDB "), qt.ErrorMatches, regexp.QuoteMeta(want))
	c.Assert(atlascompatpolicy.Full().ValidateDialect("duckdb"), qt.IsNil)
	// A name the pinned binary and the catalog both do not know stays the
	// owning command's to report.
	c.Assert(atlascompatpolicy.StrictCE().ValidateDialect("nosuch"), qt.IsNil)
	c.Assert(atlascompatpolicy.StrictCE().ValidateURL("nosuch://host/db"), qt.IsNil)
}

func TestStrictCERefusesYDBFromEveryCheck(t *testing.T) {
	c := qt.New(t)
	const want = `sql/sqlclient: unknown driver "ydb". See: https://atlasgo.io/url`
	project := projectconfig.Config{DevURL: "ydb://localhost:2136/local"}

	c.Assert(atlascompatpolicy.StrictCE().ValidateDialect("ydb"), qt.ErrorMatches, regexp.QuoteMeta(want))
	c.Assert(atlascompatpolicy.StrictCE().ValidateProjectConfig(project), qt.ErrorMatches, regexp.QuoteMeta(want))
	c.Assert(atlascompatpolicy.Full().ValidateDialect("ydb"), qt.IsNil)
	c.Assert(atlascompatpolicy.Full().ValidateProjectConfig(project), qt.IsNil)
}

func TestStrictCEValidatesProjectConfigDatabaseURLs(t *testing.T) {
	c := qt.New(t)
	err := atlascompatpolicy.StrictCE().ValidateProjectConfig(projectconfig.Config{
		DevURL: "clickhouse://localhost/dev",
	})

	c.Assert(err, qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support database dialect "clickhouse"`)
}

func TestStrictCEValidatesLocalSchemaSourceFormats(t *testing.T) {
	policy := atlascompatpolicy.StrictCE()
	for _, source := range []string{
		"schema.yaml",
		"schema.YML",
		"file://schema.yaml",
		"file:///tmp/schema.yml?mode=inspect",
	} {
		t.Run(source, func(t *testing.T) {
			c := qt.New(t)
			err := policy.ValidateLocalSchemaSource(source)

			c.Assert(err, qt.ErrorMatches,
				`Atlas Community Edition strict compatibility does not support YAML schema source ".+"`)
			c.Assert(atlascompatpolicy.Full().ValidateLocalSchemaSource(source), qt.IsNil)
		})
	}

	for _, source := range []string{
		"schema.hcl",
		"file://schema.sql",
		"env://schema.src",
		"sqlite://schema.yaml",
	} {
		t.Run("accepts "+source, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(policy.ValidateLocalSchemaSource(source), qt.IsNil)
		})
	}
}

func TestStrictCEValidatesProjectConfigSchemaSourceFormats(t *testing.T) {
	c := qt.New(t)
	err := atlascompatpolicy.StrictCE().ValidateProjectConfig(projectconfig.Config{
		SchemaSources: []string{"file://schema.yaml"},
	})

	c.Assert(err, qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support YAML schema source "schema.yaml"`)
}

// strictCEMigrationContentExtensions are migration contents strict mode
// refuses, each with its refusal.
var strictCEMigrationContentExtensions = []struct {
	name    string
	content string
	wantErr string
}{
	{
		name:    "Atlas txtar",
		content: "-- atlas:txtar\n\n-- migration.sql --\nCREATE TABLE users (id integer);\n",
		wantErr: `Atlas Community Edition strict compatibility does not support Atlas txtar migration 1_users.sql`,
	},
	{
		name:    "Ptah check",
		content: `-- +ptah check name="ready" assert="SELECT 1"` + "\nSELECT 1;\n",
		wantErr: `Atlas Community Edition strict compatibility does not support Ptah pre-migration checks in 1_users.sql`,
	},
	{
		name:    "Ptah file directive",
		content: "-- +ptah no_transaction\nCREATE INDEX users_name_idx ON users (name);\n",
		wantErr: `Atlas Community Edition strict compatibility does not support Ptah migration directives in 1_users.sql`,
	},
	{
		name:    "bare Ptah directive marker",
		content: "-- +ptah\nSELECT 1;\n",
		wantErr: `Atlas Community Edition strict compatibility does not support Ptah migration directives in 1_users.sql`,
	},
	{
		name:    "unknown Ptah directive marker",
		content: "-- +ptah future_directive\nSELECT 1;\n",
		wantErr: `Atlas Community Edition strict compatibility does not support Ptah migration directives in 1_users.sql`,
	},
	{
		name:    "Atlas SQL template",
		content: "{{ if eq .Env \"production\" }}\nCREATE TABLE users (id integer);\n{{ end }}\n",
		wantErr: `Atlas Community Edition strict compatibility does not support SQL template migration 1_users.sql`,
	},
}

func TestStrictCERefusesMigrationContentExtensions(t *testing.T) {
	for _, test := range strictCEMigrationContentExtensions {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := fstest.MapFS{"1_users.sql": {Data: []byte(test.content)}}

			err := atlascompatpolicy.StrictCE().ValidateMigrationSource(fsys)

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(atlascompatpolicy.Full().ValidateMigrationSource(fsys), qt.IsNil)
		})
	}
}

// The migrator removes a byte order mark at the start of a file and then runs
// what follows it, so the gate refuses each construct behind the mark too,
// with and without a target dialect.
func TestStrictCERefusesMigrationContentExtensionsBehindAByteOrderMark(t *testing.T) {
	targets := []struct{ name, dialect string }{{name: "no dialect"}, {name: "postgres", dialect: "postgres"}}
	for _, target := range targets {
		for _, test := range strictCEMigrationContentExtensions {
			t.Run(target.name+": "+test.name, func(t *testing.T) {
				c := qt.New(t)
				fsys := fstest.MapFS{"1_users.sql": {Data: []byte("\xEF\xBB\xBF" + test.content)}}

				err := atlascompatpolicy.StrictCE().ValidateMigrationSourceForDialect(fsys, target.dialect)

				c.Assert(err, qt.ErrorMatches, test.wantErr)
				c.Assert(atlascompatpolicy.Full().ValidateMigrationSourceForDialect(fsys, target.dialect), qt.IsNil)
			})
		}
	}
}

func TestStrictCEMigrationContentValidationIgnoresDirectiveLookalikes(t *testing.T) {
	tests := []struct {
		name    string
		content string
	}{
		{
			name:    "same-line string literal",
			content: "SELECT '-- +ptah check name=\"fake\" assert=\"SELECT 1\"';\n",
		},
		{
			name: "multiline string literal",
			content: "INSERT INTO notes (body) VALUES ('runbook:\n" +
				"-- +ptah future_directive\n" +
				"done');\n",
		},
		{
			name:    "block comment",
			content: "/*\n-- +ptah future_directive\n*/\nSELECT 1;\n",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			fsys := fstest.MapFS{"1_users.sql": {Data: []byte(test.content)}}

			err := atlascompatpolicy.StrictCE().ValidateMigrationSource(fsys)

			c.Assert(err, qt.IsNil)
		})
	}
}

func TestStrictCEMigrationContentValidationUsesTargetDialect(t *testing.T) {
	c := qt.New(t)
	mysqlString := "SELECT 'prefix \\'\n-- +ptah check name=\"fake\"\nsuffix';\n"
	fsys := fstest.MapFS{"1_users.sql": {Data: []byte(mysqlString)}}

	strictValidator := atlascompatpolicy.StrictCE().MigrationSourceValidator("mysql://localhost/app")
	c.Assert(strictValidator, qt.IsNotNil)
	c.Assert(atlascompatpolicy.Full().MigrationSourceValidator("mysql://localhost/app"), qt.IsNil)
	c.Assert(atlascompatpolicy.StrictCE().ValidateMigrationSourceForDialect(fsys, platform.MySQL), qt.IsNil)
	c.Assert(strictValidator(fsys), qt.IsNil)
	c.Assert(atlascompatpolicy.Full().ValidateMigrationSourceForURL(fsys, "mysql://localhost/app"), qt.IsNil)
	c.Assert(atlascompatpolicy.StrictCE().ValidateMigrationSource(fsys), qt.IsNil)

	actualDirective := fstest.MapFS{"1_users.sql": {Data: []byte(
		"SELECT 'prefix \\'suffix';\n-- +ptah no_transaction\nSELECT 1;\n",
	)}}
	c.Assert(atlascompatpolicy.StrictCE().ValidateMigrationSourceForDialect(actualDirective, platform.MySQL),
		qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support Ptah migration directives in 1_users.sql`,
	)
	c.Assert(atlascompatpolicy.StrictCE().ValidateMigrationSourceForURL(actualDirective, "mysql://localhost/app"),
		qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support Ptah migration directives in 1_users.sql`,
	)
}

// TestValidateRenderedVirtualTables pins which mode refuses a rendering that
// dropped a SQLite virtual table's module declaration.
//
// Strict compatibility owns the process output contract, so it refuses. Full
// mode matches the pinned community binary, which emits the same lossy empty
// table block and exits 0, and says so on the diagnostics stream instead.
func TestValidateRenderedVirtualTables(t *testing.T) {
	tests := []struct {
		name         string
		policy       atlascompatpolicy.Policy
		names        []string
		wantErr      bool
		wantContains string
	}{
		{
			name:         "strict refuses and names the table",
			policy:       atlascompatpolicy.StrictCE(),
			names:        []string{`"docs" (module fts5)`},
			wantErr:      true,
			wantContains: `"docs" (module fts5)`,
		},
		{
			name:         "strict names every dropped table",
			policy:       atlascompatpolicy.StrictCE(),
			names:        []string{`"docs" (module fts5)`, `"geo" (module rtree)`},
			wantErr:      true,
			wantContains: `"geo" (module rtree)`,
		},
		{
			name:         "strict points at the format that carries it",
			policy:       atlascompatpolicy.StrictCE(),
			names:        []string{`"docs" (module fts5)`},
			wantErr:      true,
			wantContains: "--format '{{ sql . }}'",
		},
		{
			name:    "strict with nothing dropped is not a refusal",
			policy:  atlascompatpolicy.StrictCE(),
			names:   nil,
			wantErr: false,
		},
		{
			name:    "full mode matches the pinned binary and does not refuse",
			policy:  atlascompatpolicy.Policy{},
			names:   []string{`"docs" (module fts5)`},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			err := tt.policy.ValidateRenderedVirtualTables(tt.names)

			c.Assert(err != nil, qt.Equals, tt.wantErr)
			c.Assert(policyErrorText(err), qt.Contains, tt.wantContains)
		})
	}
}

func policyErrorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func defaultPrivilegeSchema() *schemamodel.Database {
	ref := must.Must(pgdefaultprivilege.Ref(pgdefaultprivilege.Identity{Grantor: "app_owner", Schema: "app", ObjectType: "TABLES", Grantee: "app_reader"}, identifier.ForDialect("postgres")))
	object := must.Must(pgdefaultprivilege.DesiredObject(ref, pgdefaultprivilege.Desired{Privileges: []pgdefaultprivilege.Grant{{Privilege: "SELECT"}}}))
	return &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(object))}
}

// inspectedPublications is a PostgreSQL read that holds the publications
// names, as the Supabase image's supabase_realtime or a Debezium publication
// would be read.
func inspectedPublications(c *qt.C, names ...string) *catalog.Database {
	c.Helper()
	objects := make([]schemaext.Object, 0, len(names))
	for _, name := range names {
		objects = append(objects, must.Must(pgpublication.ObservedObject(pgpublication.Ref(name), pgpublication.ObservedPublication{
			Publish: pgpublication.PublishOperations(), Owner: "postgres",
		})))
	}
	return &catalog.Database{FeatureObjects: must.Must(schemaext.NewObjects(objects...)),
		FeatureCoverage: must.Must(pgpublication.CompleteCoverage(schemaext.Observed))}
}

// TestStrictCEInspectedPublication_HappyPath pins the read side: the pinned
// Community Edition inspector reads a database that holds a publication and
// describes none, so strict mode leaves the publication out of what it
// inspects rather than refusing the database. A prepared inspection is a copy
// and the caller's catalog read keeps it; the model a validated read hands to
// planning loses it, so a live database on the desired side plans none.
func TestStrictCEInspectedPublication_HappyPath(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	read := inspectedPublications(c, "supabase_realtime", "dbz_publication")
	model := &schemamodel.Database{FeatureObjects: read.FeatureObjects}

	prepared, err := atlascompatpolicy.StrictCE().PrepareInspectedSchema(t.Context(), read, "postgres", runtime)

	c.Assert(err, qt.IsNil)
	c.Assert(pgpublication.Names(prepared.FeatureObjects), qt.HasLen, 0)
	c.Assert(pgpublication.Names(read.FeatureObjects), qt.DeepEquals, []string{"dbz_publication", "supabase_realtime"})
	c.Assert(atlascompatpolicy.StrictCE().ValidateSchemaCleanSnapshot(model), qt.IsNil)
	c.Assert(pgpublication.Names(model.FeatureObjects), qt.HasLen, 2)
	c.Assert(atlascompatpolicy.StrictCE().ValidateInspectedSchema(model), qt.IsNil)
	c.Assert(pgpublication.Names(model.FeatureObjects), qt.HasLen, 0)
}

// TestStrictCEInspectedPublication_FailurePath is the control for the test
// above: the same publication declared in a desired schema is still refused,
// since the pinned Community Edition plans nothing for it, and a read that
// holds a publication beside a view is refused for the view.
func TestStrictCEInspectedPublication_FailurePath(t *testing.T) {
	c := qt.New(t)
	declared := &schemamodel.Database{FeatureObjects: must.Must(schemaext.NewObjects(
		must.Must(pgpublication.DesiredObject(pgpublication.Ref("supabase_realtime"), pgpublication.DesiredPublication{}))))}
	inspected := &schemamodel.Database{FeatureObjects: inspectedPublications(c, "supabase_realtime").FeatureObjects,
		Views: []schemamodel.View{{Name: "active_users"}}}

	c.Assert(atlascompatpolicy.StrictCE().ValidateDesiredSchema(declared), qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support desired schema publications`)
	c.Assert(atlascompatpolicy.StrictCE().ValidateInspectedSchema(inspected), qt.ErrorMatches,
		`Atlas Community Edition strict compatibility does not support inspected schema views`)
}

// sqlServerPartitions reads the partition_function and partition_scheme
// blocks in the shape Atlas's public documentation gives them, through the
// SQL Server storage owner's HCL extension, and a filegroup declared beside
// them.
func sqlServerPartitions(c *qt.C) *schemamodel.Database {
	c.Helper()
	set := must.Must(hclext.NewSet(mssqlstorage.HCL()))
	db := must.Must(atlashcl.ParseWithOptions(c.Context(), []byte(`
partition_function "PF1" {
  input  = int
  values = ["100", "200"]
}

partition_scheme "PS1" {
  partition  = partition_function.PF1
  filegroups = ["PRIMARY", "PRIMARY", "PRIMARY"]
}
`), "schema.hcl", atlashcl.Options{HCL: set}))
	db.FeatureObjects = must.Must(db.FeatureObjects.With(mssqlstorage.DeclaredFilegroup(mssqlstorage.DesiredFilegroup{Name: "fg_hot"})))
	return db
}

// Strict CE refuses each SQL Server storage object by name: the pinned
// Community Edition reads no such block, and Atlas documents them as part of
// its paid SQL Server support.
func TestStrictCERefusesSQLServerStorage_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name string
		kind schemaext.Kind
	}{
		{name: "filegroups", kind: mssqlstorage.FilegroupKind},
		{name: "partition functions", kind: mssqlstorage.FunctionKind},
		{name: "partition schemes", kind: mssqlstorage.SchemeKind},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := sqlServerPartitions(c)
			db.FeatureObjects = db.FeatureObjects.Select(func(ref objectidentity.ID) bool { return ref.Kind == objectidentity.Kind(test.kind) })

			err := atlascompatpolicy.StrictCE().ValidateDesiredSchema(db)

			c.Assert(err, qt.ErrorMatches, `Atlas Community Edition strict compatibility does not support desired schema `+test.name)
		})
	}
}

// The default compatibility profile keeps the documented blocks reachable:
// the control for the refusal above.
func TestFullCompatibilityRetainsSQLServerStorage_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := sqlServerPartitions(c)

	err := atlascompatpolicy.Full().ValidateDesiredSchema(db)

	c.Assert(err, qt.IsNil)
	c.Assert(db.FeatureObjects.Len(), qt.Equals, 3)
}

func TestStrictCEAcceptsPostgresPublicDefaultsAfterUpgrade(t *testing.T) {
	c := qt.New(t)
	policy := atlascompatpolicy.StrictCE()
	runtime := must.Must(builtin.New())
	snapshot := &catalog.Database{Grants: []catalog.Grant{
		{Role: "PUBLIC", Privilege: "USAGE", ObjectName: "public", ObjectType: "SCHEMA"},
		{Role: "PUBLIC", Privilege: "CREATE", ObjectName: "public", ObjectType: "SCHEMA"},
	}}
	prepared, err := policy.PrepareInspectedSchema(t.Context(), snapshot, "postgres", runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(prepared.Grants, qt.HasLen, 0)
	c.Assert(snapshot.Grants, qt.HasLen, 2)
	db := &schemamodel.Database{Grants: []schemamodel.Grant{{Role: "PUBLIC", Privileges: []string{"USAGE", "CREATE"}, OnSchema: "public"}}}
	c.Assert(policy.ValidateInspectedSchema(db), qt.IsNil)
	c.Assert(policy.ValidateSchemaCleanSnapshot(db), qt.IsNil)
	c.Assert(policy.ValidateDesiredSchema(db), qt.ErrorMatches, `.*desired schema grants`)
}
