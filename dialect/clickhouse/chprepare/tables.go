// Package chprepare resolves ClickHouse storage settings and column key membership
// before shared comparison. Key clauses belong to the dialect, not to the common
// comparator.
package chprepare

import (
	"cmp"
	"context"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/dialect/clickhouse/chresolve"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/internal/chsql"
	"ptah.run/internal/chengine"
	"ptah.run/internal/chkey"
	"ptah.run/internal/schemaprep"
)

// Service resolves typed table/index settings and desired column primary-key flags.
// It keeps declared facets and all observed state unchanged. The zero value is
// usable and safe for concurrent calls; no live server is consulted.
type Service struct{}

// PrepareTables returns independent captures whose column key flags match the
// declared or retained ClickHouse key. Unknown state required by an omitted
// typed setting returns chresolve.ErrUnknownCurrent. A desired DEFAULT,
// MATERIALIZED, ALIAS or EPHEMERAL expression that writes a tuple in a group of
// its own, as ((1, 2)), returns schemaext.ErrInvalidValue naming the column:
// ClickHouse 24.10 stores it as a tuple holding the tuple and later lines as
// the tuple itself. Invalid input, provider errors, and cancellation return no
// partial result. Only ClickHouse is accepted.
func (Service) PrepareTables(ctx context.Context, request schemapreparation.Request) (schemapreparation.Result, error) {
	if ctx == nil {
		return schemapreparation.Result{}, fmt.Errorf("%w: preparation requires a context", schemapreparation.ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return schemapreparation.Result{}, err
	}
	if platform.NormalizeDialect(request.Target) != platform.ClickHouse {
		return schemapreparation.Result{}, fmt.Errorf("%w: ClickHouse preparation target %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	request = request.Clone()
	for i := range request.Tables {
		if len(request.Tables[i].ResolvedFacets) != 0 {
			return schemapreparation.Result{}, fmt.Errorf("%w: preparation input already carries resolved facets", schemapreparation.ErrInvalid)
		}
		if err := schemaprep.RefuseGroupedTupleColumns(request.Target, request.Tables[i].Desired.Table.Name, request.Tables[i].Desired.Fields); err != nil {
			return schemapreparation.Result{}, err
		}
		if err := prepareTable(&request.Tables[i], request.Identifiers.DefaultSchema); err != nil {
			return schemapreparation.Result{}, err
		}
		if err := prepareIndexes(&request.Tables[i], request.Identifiers); err != nil {
			return schemapreparation.Result{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return schemapreparation.Result{}, err
	}
	return schemapreparation.Result{Complete: true, Tables: request.Tables}, nil
}

// untypedKey returns the key clauses and the settings the renderer reads for
// declaration when it carries no ClickHouse table facet: those its overrides
// name and, when the declaration states no key clause and the engine is of
// the MergeTree family, an ORDER BY the renderer derives from the primary-key
// columns.
func untypedKey(declaration schemacapture.TableDeclaration) (orderBy, primaryKey, settings string) {
	names := make([]string, 0, len(declaration.Fields))
	for _, field := range declaration.Fields {
		names = append(names, field.Name)
	}
	_, declared := chkey.PrimaryKeyColumns(declaration.Table, names)
	overrides := declaration.Table.Overrides[platform.ClickHouse]
	orderBy, primaryKey, settings = overrides["order_by"], overrides["primary_key"], overrides["settings"]
	if !declared && chresolve.IsMergeTree(cmp.Or(overrides["engine"], declaration.Table.Engine, "MergeTree")) {
		orderBy = chresolve.ColumnKey(chkey.CommonColumns(declaration))
	}
	return orderBy, primaryKey, settings
}

// engineOnServer is a declared engine outside the MergeTree family in the words
// of held, the storage of the table, where the two differ only in how they name
// database: a declaration may name the database the table is in, and the read
// writes currentDatabase() for it. held is nil for a new table and for one that
// was not read, and the engine then stays as declared.
func engineOnServer(engine string, held *chschema.ObservedTable, database string) string {
	if held == nil || chresolve.IsMergeTree(engine) {
		return engine
	}
	named, stated := *held, chengine.WithDatabase(engine, database)
	named.Engine = chengine.WithDatabase(held.Engine, database)
	switch {
	case chsql.SameEngine(&named, stated):
		return held.Engine
	case chsql.EngineUndecided(&named, stated) != "":
		// The comparison reports what it could not decide, over the words of the
		// read.
		return chengine.WithoutDatabase(stated, database)
	}
	return engine
}

func prepareTable(table *schemapreparation.Table, database string) error {
	names := make([]string, 0, len(table.Desired.Fields))
	for _, field := range table.Desired.Fields {
		names = append(names, field.Name)
	}
	keys, declared := chkey.PrimaryKeyColumns(table.Desired.Table, names)
	orderBy, primaryKey, settings := untypedKey(table.Desired)
	partitionBy := table.Desired.Table.Overrides[platform.ClickHouse]["partition_by"]
	value, typed, err := schemaext.FacetAs[*chschema.DesiredTable](table.Desired.Table.Facets, chschema.TableKind)
	if err != nil {
		return err
	}
	if typed {
		if err := refuseStorageOverrides(table.Desired.Table.Overrides); err != nil {
			return err
		}
		observed, _, err := schemaext.FacetAs[*chschema.ObservedTable](table.Current.Table.Facets, chschema.TableKind)
		if err != nil {
			return err
		}
		if table.CurrentKnowledge.State != schemaext.Complete ||
			table.Current.FeatureCoverage.Lookup(chschema.TableKind, table.Subject).State != schemaext.Complete {
			observed = nil
		}
		resolved, err := chresolve.Table(chresolve.Request{
			Desired: value, Current: observed, BaseEngine: table.Desired.Table.Engine, Creating: table.CurrentKnowledge.State == schemaext.Absent, CommonKey: chkey.CommonColumns(table.Desired),
		})
		if err != nil {
			return err
		}
		resolved.Prepared.Engine.Value = engineOnServer(resolved.Prepared.Engine.Value, observed, database)
		facets, err := schemaext.NewFacets(&resolved.Prepared)
		if err != nil {
			return err
		}
		table.ResolvedFacets = append(table.ResolvedFacets, schemaext.FacetRecord{Subject: table.Subject, Values: facets})
		keys, declared = chkey.KeyColumns(resolved.Prepared.PrimaryKey.Value, names), true
		orderBy, primaryKey, settings = resolved.Prepared.OrderBy.Value, resolved.Prepared.PrimaryKey.Value, resolved.Prepared.Settings.Value
		partitionBy = resolved.Prepared.PartitionBy.Value
	}
	if err := refuseKeyTTL(table.Desired.Fields, names, orderBy, primaryKey, partitionBy); err != nil {
		return err
	}
	// Read before the key membership below replaces the declared primary
	// flags, which the renderer reads.
	if nullability := chkey.Nullability(table.Desired, orderBy, primaryKey, settings); len(nullability) != 0 {
		table.ColumnNullability = nullability
	}
	if !declared {
		return nil
	}
	for i := range table.Desired.Fields {
		table.Desired.Fields[i].Primary = keys[table.Desired.Fields[i].Name]
	}
	table.ColumnPrimaryKeysPrepared = true
	return nil
}

// refuseKeyTTL refuses a column TTL on a column the sorting key, the primary
// key or the partition key reads; [chschema.RefuseKeyTTL] says why.
func refuseKeyTTL(fields []schemamodel.Field, names []string, keys ...string) error {
	var withTTL []string
	for _, field := range fields {
		storage, err := chschema.Column(field.Facets)
		if err != nil {
			return err
		}
		if storage.TTL != "" {
			withTTL = append(withTTL, field.Name)
		}
	}
	return chschema.RefuseKeyTTL(withTTL, names, keys...)
}

// Both preparation paths consume decoded settings. Sharing this check prevents
// direct provider calls from silently dropping an unconsumed source property.
func refuseStorageOverrides(overrides map[string]map[string]string) error {
	for target, properties := range overrides {
		if platform.NormalizeDialect(target) != platform.ClickHouse {
			continue
		}
		for _, key := range chresolve.StorageOptionKeys() {
			if _, found := properties[strings.ToLower(key)]; found {
				return fmt.Errorf("%w: ClickHouse table setting %s must be decoded before preparation", schemaext.ErrInvalidValue, key)
			}
		}
	}
	return nil
}
