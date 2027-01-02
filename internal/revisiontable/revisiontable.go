// Package revisiontable holds the names of the tables Ptah's own bookkeeping
// writes: the ones the migrator records applied migrations in, and the
// ledger `ptah seed` records applied seed files in.
//
// It exists so that the migrator and the packages that must reason about the
// migrator's bookkeeping — notably internal/schemaclean, which has to name
// every object a destructive cleanup destroys — read one definition instead of
// each repeating a literal. A second copy of the literal would go stale the
// moment a default changed, and would silently under-report on any setup the
// copy was not written against.
//
// migration/migrator derives its own unexported defaults from these constants,
// so this package is the single source rather than a parallel one.
//
// It also answers WHERE the Atlas-compatible table lives, in [Schema]. That is
// a per-dialect fact rather than a constant, and it belongs beside the names
// for the same reason: the Atlas command surface and an adoption preflight both
// have to look in the one place a history was actually written, and two copies
// of the rule would send them to different schemas on the PostgreSQL family.
package revisiontable

import (
	"errors"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/sqlident"
)

const (
	// Ptah is the table Ptah's native revision layout records migrations in.
	Ptah = "schema_migrations"

	// Atlas is the table the Atlas-compatible revision layout records
	// migrations in.
	Atlas = "atlas_schema_revisions"

	// PtahLog is the table Ptah's native layout records migration attempts in.
	// The migrator derives it from whatever revision table it was given, so
	// this is the name a default configuration produces. The Atlas-compatible
	// layout has no counterpart: that contract defines the revision table and
	// nothing beside it.
	PtahLog = Ptah + LogSuffix

	// LogSuffix separates the operation log's table name from the revision
	// table's. The migrator names its log `<revision table>_log`, so an
	// operator who renamed or moved one finds the other beside it.
	LogSuffix = "_log"

	// PtahRepeatable is the table Ptah's native layout records repeatable
	// migrations in: one row per identity, with the digest of the content
	// that last applied and the outcome of the last attempt. The migrator
	// derives it from whatever revision table it was given, so this is the
	// name a default configuration produces. The Atlas-compatible layout has
	// no counterpart.
	PtahRepeatable = Ptah + RepeatableSuffix

	// RepeatableSuffix separates the repeatable migration table's name from
	// the revision table's, as [LogSuffix] does for the operation log.
	RepeatableSuffix = "_repeatable"

	// Tags is the table the migrator records directory tags in, beside the
	// revision table in either layout. It is Ptah's own bookkeeping as the
	// native revision table is, so it is in [NativeNames] and every reader
	// leaves it out: read as a table no declaration has, it made `schema
	// apply` plan `DROP TABLE IF EXISTS "ptah_migration_tags"`, measured on
	// SQLite, PostgreSQL 18 and MySQL 8.4.
	Tags = "ptah_migration_tags"

	// ApplyLog is the table `ptah schema apply` records the plans it applied
	// in. No setting renames it, so it is in [NativeNames] and every reader
	// leaves it out: read as a table no declaration has, the next apply would
	// plan to drop the record of every apply before it.
	ApplyLog = "ptah_schema_apply_log"

	// Seeds is the ledger `ptah seed` records the seed files it applied in,
	// on every built-in engine. It is Ptah's own bookkeeping as [Tags] is, so
	// it is in [NativeNames] and every reader leaves it out: read as a table
	// no declaration has, it made `schema apply` plan `DROP TABLE
	// "schema_seeds"` after a seed run, measured on SQLite and PostgreSQL 18,
	// and applying that plan loses the record of every seed run.
	Seeds = "schema_seeds"

	// PtahOperatorVersion is the generic operator marker for migrations without
	// a mapped source identity. Current mapped writes use the source-identity
	// marker instead, so a Flyway row with this generic value is eligible for
	// older ordering-key recovery.
	PtahOperatorVersion = "Ptah"
	// DownOperatorVersion identifies an unfinished Atlas rollback by Ptah.
	DownOperatorVersion = "Ptah/down"

	// SourceBaselineOperatorVersion marks a baseline boundary that selected a
	// source migration whose provider identified it as an executed baseline.
	// The row remains Atlas's ordinary baseline type; this durable marker only
	// distinguishes it from a versioned migration baselined before a same-token
	// baseline file was introduced.
	SourceBaselineOperatorVersion = "Ptah/source-baseline"

	// SourceIdentityOperatorVersion marks a row whose version is the exact,
	// opaque source identity supplied through Atlas revision-version mapping.
	// A reader classifying a converted Flyway history uses it to tell an
	// applied versioned migration from a baseline, which the Atlas revision
	// type alone does not settle.
	SourceIdentityOperatorVersion = "Ptah/source-identity"
)

// DefaultNames returns the migrator's bookkeeping tables for every supported
// revision-table format, when no explicit table name is configured: the
// revision tables of both formats, the native operation log, [Tags],
// [ApplyLog] and [Seeds].
//
// Callers that enumerate bookkeeping tables in a live database must iterate all
// of them rather than picking the one matching the current configuration: a
// database can carry the residue of either format regardless of which format
// the invocation reading it happens to be configured for.
//
// An explicitly configured table name is deliberately absent. The dbschema
// readers leave out [NativeNames], and the SQL Server reader all of these, so
// only these can go missing from a schema snapshot; a custom name is
// read back as an ordinary table and needs no restoring.
func DefaultNames() []string {
	return []string{Atlas, Ptah, PtahLog, PtahRepeatable, Tags, ApplyLog, Seeds}
}

// NativeNames returns the tables Ptah's own bookkeeping writes under their
// default names: the native revision table, its operation log, its record of
// repeatable migrations, [Tags], which either revision format writes and
// which only Ptah knows, the schema apply log [ApplyLog], and the seed ledger
// [Seeds].
func NativeNames() []string {
	return []string{Ptah, PtahLog, PtahRepeatable, Tags, ApplyLog, Seeds}
}

// SQLName is how Ptah writes one of its bookkeeping tables in a statement:
// quoted in the dialect's quotes, and qualified by schema when schema is not
// empty. Every writer of a table in [DefaultNames], or of a configured
// revision table, spells it with SQLName, so the server stores the name as
// written and [IsNative] and [WithoutOn] find it by comparing exactly. Written
// bare, the name is folded where the server folds unquoted names: Oracle
// stores schema_seeds as SCHEMA_SEEDS, which no exact comparison with
// schema_seeds finds, and `migrations generate` then plans
// `DROP TABLE SCHEMA_SEEDS PURGE` for the seed ledger.
func SQLName(dialect, schema, table string) string {
	return sqlident.Qualified(dialect, schema, table)
}

// IsNative reports whether name is one of [NativeNames].
//
// It is the predicate a schema reader leaves Ptah's own bookkeeping out with,
// by name or through [NativeSQLNames]. A reader that reports one of these tables
// hands the comparison a table no declaration has, and `migrations generate`
// then plans a DROP for the record of every applied migration. Measured on
// ClickHouse 26.9.8.3, whose reader had no such filter (stokaro/ptah#4029).
//
// The Atlas revision table is not in the set. The pinned community binary
// v1.3.0 reports both `atlas_schema_revisions` and `schema_migrations` from
// `schema inspect` as ordinary tables, measured on SQLite, and the readers of
// the dialects it supports keep the Atlas table visible so `ptah-compat
// schema inspect` lists it too. A caller that knows the configured revision
// format, such as `migrations generate`, removes it with [Configured] and
// [Without].
func IsNative(name string) bool {
	return slices.Contains(NativeNames(), name)
}

// IsDefault reports whether name is one of [DefaultNames]. The SQL Server
// reader leaves all of them out, since the community binary has no such
// dialect whose `schema inspect` it would have to match.
func IsDefault(name string) bool {
	return slices.Contains(DefaultNames(), name)
}

// NativeSQLNames is [NativeNames] as SQL string literals separated by commas,
// for a reader that leaves them out in its catalog query:
// `name NOT IN (` + NativeSQLNames + `)`. It is a constant so a query declared
// as one can use it; TestSQLNamesMatchTheNameLists keeps it equal to the list.
const NativeSQLNames = "'" + Ptah + "', '" + PtahLog + "', '" + PtahRepeatable + "', '" + Tags + "', '" +
	ApplyLog + "', '" + Seeds + "'"

// DefaultSQLNames is [DefaultNames] as SQL string literals separated by commas,
// as [NativeSQLNames] is for the native set.
const DefaultSQLNames = "'" + Atlas + "', '" + Ptah + "', '" + PtahLog + "', '" + PtahRepeatable + "', '" +
	Tags + "', '" + ApplyLog + "', '" + Seeds + "'"

// Configured returns the bookkeeping tables a migrator configured with format
// and table writes: the revision table, for Ptah's native format the operation
// log and the repeatable migration record beside it, and in either format the
// [Tags] table `migrations tag` records in. An empty table selects the format's default name, and a format other than
// "atlas" is Ptah's native one, as it is to the migrator.
//
// The tags table has no setting of its own, so its name is the same under every
// configuration. Left out, it reads as a table no declaration has, and the next
// `migrations generate` after a tag plans a DROP for every recorded tag,
// measured on SQLite.
//
// A reader leaves only [NativeNames] out, because a reader does not know the
// configuration. A comparison leaves these names out with the rule
// ptah.run/internal/atlasfilter.HistoryTables.
func Configured(format, table string) []string {
	table = strings.TrimSpace(table)
	if strings.EqualFold(strings.TrimSpace(format), "atlas") {
		if table == "" {
			table = Atlas
		}
		return []string{table, Tags}
	}
	if table == "" {
		table = Ptah
	}
	return []string{table, table + LogSuffix, table + RepeatableSuffix, Tags}
}

// WithCompanions returns names with the tables the migrator keeps beside a
// revision table of each name, and the [Tags] table. An empty list stays empty:
// the readers leave the default names out themselves.
func WithCompanions(names []string) []string {
	if len(names) == 0 {
		return nil
	}
	all := slices.Clone(names)
	for _, name := range names {
		all = append(all, name+LogSuffix, name+RepeatableSuffix)
	}
	all = append(all, Tags)
	slices.Sort(all)
	return slices.Compact(all)
}

// Tables are bookkeeping tables by name and by the place they stand in, for a
// comparison that leaves them out. A user's table can share a configured name
// in another schema, and it is compared like any other.
type Tables struct {
	// Names are the tables, as [Configured] lists them.
	Names []string
	// Schemas are the schemas the names count in, where "" stands for the
	// connection's own. Nil lets them count in every schema, for a run that
	// cannot tell where the migrator writes.
	Schemas []string
}

// ConfiguredIn returns the tables [Configured] lists for format and table,
// where schema says: in the schema it names, or in the connection's own where
// it is empty. The Atlas format puts them in [AtlasSchema] instead on a URL
// that names neither, as [Schema] decides, so both count there.
func ConfiguredIn(format, schema, table string) Tables {
	return NamedIn(format, schema, Configured(format, table))
}

// NamedIn returns the tables called names where [ConfiguredIn] puts the ones a
// format and a table name give.
func NamedIn(format, schema string, names []string) Tables {
	schemas := []string{strings.TrimSpace(schema)}
	if schemas[0] == "" && strings.EqualFold(strings.TrimSpace(format), "atlas") {
		schemas = append(schemas, AtlasSchema)
	}
	return Tables{Names: names, Schemas: schemas}
}

// Without returns a copy of schema with the tables named in names removed,
// together with their indexes, constraints, triggers, feature objects, and feature
// coverage. Kind-wide knowledge and non-table feature subjects remain. Names compare
// without regard to case, as the engines that fold unquoted names do.
//
// A nil schema yields an empty one, and schema itself is not changed.
func Without(schema *catalog.Database, names []string) *catalog.Database {
	return WithoutTables(schema, foldedMatcher(names))
}

// WithoutOn is [Without] under the table name rules of the server info
// describes, for a caller that holds a connection. Where the server keeps
// table names apart by case, a table is removed only when its name is one of
// names exactly: the migrator writes a revision table's name quoted, so the
// server stores it as configured. A server keeps table names apart by case
// when its identifier semantics compare table names exactly or state the fold
// of an unquoted name, and no lower_case_table_names setting folds them. So
// on ClickHouse, PostgreSQL, Oracle or MySQL with lower_case_table_names 0, a
// user's table Schema_Migrations stays beside the revision table
// schema_migrations. Elsewhere names compare without regard to case, as
// [Without] compares them.
func WithoutOn(schema *catalog.Database, names []string, info catalog.ServerInfo) *catalog.Database {
	return WithoutTables(schema, Matcher(names, info))
}

// Matcher returns the predicate [WithoutOn] removes tables by: whether the
// server info describes reads a table's stored name as one of names.
func Matcher(names []string, info catalog.ServerInfo) func(table string) bool {
	semantics := info.IdentifierSemantics
	apart := semantics.TableNames == identifier.ComparisonExact || semantics.UnquotedFold != ""
	if !apart || info.NameFolding == catalog.NameFoldingFolds {
		return foldedMatcher(names)
	}
	return func(table string) bool { return slices.Contains(names, table) }
}

// foldedMatcher is a [Matcher] that compares without regard to case.
func foldedMatcher(names []string) func(table string) bool {
	return func(table string) bool {
		return slices.ContainsFunc(names, func(name string) bool { return strings.EqualFold(name, table) })
	}
}

// WithoutTables is [Without] for the tables named answers true for, given each
// table's name as the catalog spells it. It is for a caller that knows that
// spelling exactly, where a comparison without regard to case would also
// remove a quoted table that differs from it only in case.
func WithoutTables(schema *catalog.Database, named func(table string) bool) *catalog.Database {
	if schema == nil {
		return &catalog.Database{}
	}
	out := *schema
	out.FeatureObjects, out.FeatureCoverage = featureselect.Tables(schema.FeatureObjects, schema.FeatureCoverage, func(_, table string) bool {
		return !named(table)
	})
	out.Tables = keep(out.Tables, func(table catalog.Table) bool { return !named(table.Name) })
	out.Triggers = keep(out.Triggers, func(trigger catalog.Trigger) bool { return !named(trigger.Table) })
	out.Indexes = keep(out.Indexes, func(index catalog.Index) bool { return !named(index.TableName) })
	out.Constraints = keep(out.Constraints, func(constraint catalog.Constraint) bool { return !named(constraint.TableName) })
	return &out
}

// keep returns the values keep answers true for, in order, in a new slice.
func keep[T any](values []T, keep func(T) bool) []T {
	// A read with no tables and one with only the apply log must both
	// encode as []. The plan fingerprint distinguishes null from [].
	out := make([]T, 0, len(values))
	for _, value := range values {
		if keep(value) {
			out = append(out, value)
		}
	}
	return out
}

// ErrMissingBaseColumns means a table lacks the columns shared by every
// version of Ptah's native revision layout.
var ErrMissingBaseColumns = errors.New("invalid migrations metadata layout: missing base columns")
