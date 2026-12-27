package clickhouse

import (
	"fmt"
	"slices"
	"strings"
	"sync"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chresolve"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chengine"
	"ptah.run/internal/chkey"
	"ptah.run/internal/chsecret"
)

// serverDefaults reads the server facts the observation of a table or of a
// materialized view's storage may depend on, each once per read and only when
// one of them needs it.
type serverDefaults struct {
	// nullableKey reads the server's merge_tree default of allow_nullable_key.
	nullableKey func() (bool, error)
	// replicas reads the server's default_replica_path and
	// default_replica_name, as the server reports them.
	replicas func() (chschema.ReplicaDefaults, error)
}

// tableName is the database and the name of a table, as the server spells
// them.
type tableName struct {
	database, table string
}

// Catalog properties retain their own spelling and inspected absence. Equal
// sorting and primary keys remain separate facts; neither implies the other.
//
// The settings are the ones the table states, plus allow_nullable_key where a
// MergeTree table depends on the server's default for it
// ([chkey.DependsOnServerNullableKey]) and that default is on: types maps
// each column to its type, and server reads the server's merge_tree default,
// which only such a table needs.
//
// An engine that names the table's own database reads with currentDatabase() in
// its place ([chengine.WithoutDatabase]), as a view's query reads without it.
//
// A table of a Replicated engine also records the server's replica defaults
// ([chschema.ReplicaDefaults]), which a declaration of the bare engine takes.
func observedTableSettings(name tableName, engineFull, sortingKey, primaryKey, partitionKey, samplingKey string, types map[string]string, server serverDefaults) (schemaext.Facets, error) {
	// 24.10 prints a password that 26.12 hides, as in Redis('h:1', 0, 'pw').
	clauses := chengine.Stored(chsecret.Hide(engineFull))
	clauses.Engine = chengine.WithoutDatabase(clauses.Engine, name.database)
	settings := clauses.Settings
	if chresolve.IsMergeTree(clauses.Engine) && chkey.DependsOnServerNullableKey(settings, sortingKey, types) {
		on, err := server.nullableKey()
		if err != nil {
			return schemaext.Facets{}, fmt.Errorf("read the merge_tree default of allow_nullable_key: %w", err)
		}
		if on {
			settings = chkey.WithNullableKey(settings)
		}
	}
	value := &chschema.ObservedTable{
		Engine: clauses.Engine, OrderBy: sortingKey, PrimaryKey: primaryKey,
		PartitionBy: partitionKey, SampleBy: samplingKey, TTL: clauses.TTL, Settings: settings,
	}
	if replicatedMergeTree(clauses.Engine) {
		defaults, err := server.replicas()
		if err != nil {
			return schemaext.Facets{}, fmt.Errorf("read the server's default_replica_path and default_replica_name: %w", err)
		}
		value.ReplicaDefaults = name.expand(defaults)
	}
	if err := chschema.ValidateObserved(value); err != nil {
		return schemaext.Facets{}, err
	}
	facets, err := schemaext.NewFacets(value)
	if err != nil {
		return schemaext.Facets{}, err
	}
	return facets.WithTargetScope(chschema.TableKind, platform.ClickHouse)
}

// replicatedMergeTree reports whether engine is a MergeTree that keeps its
// parts in Keeper, which takes a path and a replica name from the server where
// it states none.
func replicatedMergeTree(engine string) bool {
	return strings.HasPrefix(engine, "Replicated") && chresolve.IsMergeTree(engine)
}

// expand fills in the {database} and {table} macros of the server's replica
// defaults with the table's database and name. The server fills in these two
// when it creates a table and writes the result into the table's metadata, so
// that a renamed table keeps its Keeper path; {uuid} it keeps as a macro.
// Measured on 24.10 and 26.11: an explicit path
// '/clickhouse/tables/{database}/{table}/{shard}' on table a1.x1 is reported as
// '/clickhouse/tables/a1/x1/{shard}'.
func (n tableName) expand(defaults chschema.ReplicaDefaults) chschema.ReplicaDefaults {
	macros := strings.NewReplacer("{database}", n.database, "{table}", n.table)
	return chschema.ReplicaDefaults{Path: macros.Replace(defaults.Path), Name: macros.Replace(defaults.Name)}
}

// observedIndexSettings records an index's type, with its parameters, and its
// granularity as the owner's observation. An incomplete row is an error rather
// than an observation with a fabricated default.
func observedIndexSettings(indexType string, granularity uint64) (schemaext.Facets, error) {
	value := &chschema.ObservedIndex{IndexType: indexType, Granularity: granularity}
	if err := chschema.ValidateObservedIndex(value); err != nil {
		return schemaext.Facets{}, err
	}
	facets, err := schemaext.NewFacets(value)
	if err != nil {
		return schemaext.Facets{}, err
	}
	return facets.WithTargetScope(chschema.IndexKind, platform.ClickHouse)
}

// observedRefresh records a refreshable view's schedule as the owner's
// observation.
func observedRefresh(schedule chschema.Schedule) (schemaext.Facets, error) {
	value := &chschema.ObservedRefresh{Schedule: schedule}
	if err := chschema.ValidateObservedRefresh(value); err != nil {
		return schemaext.Facets{}, err
	}
	facets, err := schemaext.NewFacets(value)
	if err != nil {
		return schemaext.Facets{}, err
	}
	return facets.WithTargetScope(chschema.RefreshKind, platform.ClickHouse)
}

// observedViewStorage records where a view keeps its rows as the owner's
// observation.
func observedViewStorage(storage *chschema.ObservedViewStorage) (schemaext.Facets, error) {
	facets, err := schemaext.NewFacets(storage)
	if err != nil {
		return schemaext.Facets{}, err
	}
	return facets.WithTargetScope(chschema.ViewStorageKind, platform.ClickHouse)
}

// storageRegistry builds the model registry observed coverage names once.
// Building one validates and hashes every codec definition, and coverage is
// built on every read.
var storageRegistry = sync.OnceValues(func() (schemaext.Registry, error) {
	var codecs []schemaext.OwnedCodec
	for _, codec := range slices.Concat(chschema.Codecs(), chschema.IndexCodecs(), chschema.RefreshCodecs(), chschema.ViewStorageCodecs(), chschema.ViewSecurityCodecs(), chschema.ColumnCodecs()) {
		codecs = append(codecs, schemaext.OwnedCodec{Owner: "ptah.run/clickhouse", Codec: codec})
	}
	return schemaext.NewRegistry(codecs...)
})

// The table query excludes unsupported engines and materialized-view storage.
// Only returned, retained tables establish complete settings observations.
// Index knowledge applies to the whole database; readSkippingIndexes says why.
// Refresh schedules and storage are known for every materialized view the read
// returns, and the security clause for every view, except the ones viewLimits
// names.
func observedCoverage(tables []catalog.Table, index schemaext.Knowledge, viewLimits []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	registry, err := storageRegistry()
	if err != nil {
		return schemaext.Coverage{}, err
	}
	identities := objectidentity.NewBuilder(identifier.ForDialect(platform.ClickHouse))
	subjects := make([]schemaext.SubjectCoverage, 0, len(tables)+len(viewLimits))
	for _, table := range tables {
		subjects = append(subjects, schemaext.SubjectCoverage{
			Kind: chschema.TableKind, Subject: identities.TableParts(table.Schema, table.Name),
			Knowledge: schemaext.Knowledge{State: schemaext.Complete},
		})
	}
	subjects = append(subjects, viewLimits...)
	knowledge := map[schemaext.Kind]schemaext.Knowledge{
		chschema.TableKind:        {State: schemaext.Uninspected, Reason: "only returned tables have inspected ClickHouse settings"},
		chschema.IndexKind:        index,
		chschema.RefreshKind:      {State: schemaext.Complete},
		chschema.ViewStorageKind:  {State: schemaext.Complete},
		chschema.ViewSecurityKind: {State: schemaext.Complete},
		chschema.ColumnKind:       {State: schemaext.Complete},
	}
	var kinds []schemaext.KindCoverage
	for _, model := range registry.Definitions() {
		if claim, found := knowledge[model.Kind]; found && model.Representation == schemaext.Observed {
			kinds = append(kinds, schemaext.KindCoverage{Model: model, Knowledge: schemaext.GlobalKnowledge(claim)})
		}
	}
	if len(kinds) != len(knowledge) {
		return schemaext.Coverage{}, fmt.Errorf("%w: no observed ClickHouse storage codec", schemaext.ErrUnknownCodec)
	}
	return schemaext.NewCoverage(schemaext.Observed, kinds, subjects)
}

// refreshLimits records knowledge of the refresh schedule of each view.
func refreshLimits(views []catalog.MaterializedView, knowledge schemaext.Knowledge) []schemaext.SubjectCoverage {
	identities := objectidentity.NewBuilder(identifier.ForDialect(platform.ClickHouse))
	limits := make([]schemaext.SubjectCoverage, len(views))
	for i, view := range views {
		limits[i] = schemaext.SubjectCoverage{
			Kind: chschema.RefreshKind, Subject: identities.SchemaScopedParts(objectidentity.KindMatView, view.Schema, view.Name), Knowledge: knowledge,
		}
	}
	return limits
}
