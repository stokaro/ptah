package main

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"example.com/ptah-fixture-provider/backend"
	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// Inspect reads every table of the database file with its columns, its
// foreign keys, CHECKs and UNIQUE constraints, and its indexes. The
// constraints come from the table text the fixture and its tests write,
// `CONSTRAINT "<name>" CHECK (<expression>)`, `CONSTRAINT "<name>" FOREIGN KEY
// ("<column>") REFERENCES "<table>" ("<column>") [ON DELETE <rule>]` and
// `CONSTRAINT "<name>" UNIQUE ("<column>", ...)`, which SQLite keeps as
// written; the index SQLite builds for a UNIQUE is its own, and stays out of
// the indexes.
// SQLite keeps no NULLS order in an index key, so every key part is in the
// default order. A partial index's predicate is the text after WHERE in the
// statement SQLite keeps, the spelling the fixture builds an index with.
func (o *owner) Inspect(ctx context.Context, request *protocol.InspectRequest) (*protocol.Schema, error) {
	for _, schema := range request.GetSchemas() {
		if schema != "main" && !o.otherSchemas {
			return nil, fmt.Errorf("fixture supports only the main schema")
		}
	}
	reads := o.negotiatedReads(ctx)
	result := &protocol.Schema{Complete: true, Engine: "fixture", TargetFeatures: reads,
		Coverage: &protocol.ModelCoverage{Representation: protocol.ValueInput_OBSERVED}}
	err := o.WithSession(ctx, request.GetSessionId(), "", func(access backend.Access) error {
		tables, err := storedTables(ctx, access.Querier, "table", "")
		if err != nil {
			return err
		}
		for _, stored := range tables {
			table, err := inspectTable(ctx, access, stored, reads)
			if err != nil {
				return err
			}
			if slices.Contains(reads, provider.RemovalBlockersFeature) {
				table.RemovalBlockers = o.blockers[stored.name]
			}
			result.Tables = append(result.Tables, table)
		}
		if o.grants {
			result.CommonObjects = heldGrants(tables)
		}
		for _, selector := range request.GetSchemas() {
			bound := &protocol.NamespaceComponent{}
			if selector != "main" {
				bound = &protocol.NamespaceComponent{Source: selector, Normalized: selector}
			}
			result.ScopeBindings = append(result.ScopeBindings, &protocol.InspectionScopeBinding{Selector: selector, Namespaces: []*protocol.ModelNamespace{{
				Database: &protocol.NamespaceComponent{Source: access.Path, Normalized: access.Path}, Catalog: &protocol.NamespaceComponent{}, Schema: bound,
			}}})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if slices.Contains(reads, provider.NotDescribedFeature) {
		// By default the kind is recorded for the engine, not for what this
		// database holds: the fixture keeps no such object in SQLite.
		result.NotDescribed = []*protocol.SchemaCoverageLimit{{Kind: o.notDescribed, Reason: o.notDescribedReason, Provenance: o.notDescribedProvenance}}
	}
	return result, nil
}

// stored is a schema object SQLite keeps: its name and the statement it was
// created with.
type stored struct{ name, sql string }

// storedTables lists the tables, or the indexes of one table, SQLite keeps,
// leaving out its own and the indexes it made for a key.
func storedTables(ctx context.Context, db backend.Querier, kind, table string) ([]stored, error) {
	rows, err := db.QueryContext(ctx, "SELECT name, sql FROM sqlite_schema WHERE type = ? AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' AND sql IS NOT NULL AND (? = '' OR tbl_name = ?) ORDER BY name",
		kind, table, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []stored
	for rows.Next() {
		var value stored
		if err := rows.Scan(&value.name, &value.sql); err != nil {
			return nil, err
		}
		result = append(result, value)
	}
	return result, rows.Err()
}

// inspectTable reads one table, with its UNIQUE constraints and its primary
// key in key order where the features of the read carry them.
func inspectTable(ctx context.Context, access backend.Access, table stored, reads []string) (*protocol.Table, error) {
	identity := &protocol.Reference{Engine: "fixture", Database: access.Path, Kind: "table", Name: table.name, DisplayName: table.name}
	normalized := proto.CloneOf(identity)
	normalized.Name = backend.NormalizeCommonIdentifier(table.name)
	result := &protocol.Table{Identity: identity, NormalizedIdentity: normalized}
	columns, err := inspectColumns(ctx, access.Querier, table.name)
	if err != nil {
		return nil, err
	}
	result.Columns = columns
	if slices.Contains(reads, provider.ObservedPrimaryKeysFeature) {
		if result.PrimaryKey, err = inspectPrimaryKey(ctx, access.Querier, table.name); err != nil {
			return nil, err
		}
	}
	result.Constraints, err = tableConstraints(table, columns, result.PrimaryKey, slices.Contains(reads, provider.ObservedUniqueConstraintsFeature))
	if err != nil {
		return nil, err
	}
	// A column a UNIQUE over it alone covers is unique, as the contract asks.
	for _, constraint := range result.Constraints {
		if constraint.GetType() != "UNIQUE" || len(constraint.GetColumnNames()) != 1 {
			continue
		}
		for _, column := range result.Columns {
			if column.GetName() == constraint.GetColumnNames()[0] {
				column.Observed.Unique = true
			}
		}
	}
	result.Indexes, err = inspectIndexes(ctx, access.Querier, table.name)
	return result, err
}

// inspectPrimaryKey reads the members of a table's key in key order, and nil
// for a table without one.
func inspectPrimaryKey(ctx context.Context, db backend.Querier, table string) (*protocol.ObservedConstraint, error) {
	rows, err := db.QueryContext(ctx, "SELECT name FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk", table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	key := &protocol.ObservedConstraint{TableName: table, Type: "PRIMARY KEY"}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		key.ColumnNames = append(key.ColumnNames, name)
	}
	if len(key.ColumnNames) == 0 {
		return nil, rows.Err()
	}
	return key, rows.Err()
}

func inspectColumns(ctx context.Context, db backend.Querier, table string) ([]*protocol.Column, error) {
	rows, err := db.QueryContext(ctx, "SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info(?) ORDER BY cid", table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []*protocol.Column
	for rows.Next() {
		var name, kind string
		var notNull, primary int
		var defaultValue sql.NullString
		if err := rows.Scan(&name, &kind, &notNull, &defaultValue, &primary); err != nil {
			return nil, err
		}
		nullable := "YES"
		if notNull != 0 || primary != 0 {
			nullable = "NO"
		}
		observed := &protocol.ObservedColumn{Name: name, DataType: kind, FormattedType: kind, IsNullable: nullable, PrimaryKey: primary != 0, OrdinalPosition: int64(len(result) + 1)}
		if defaultValue.Valid {
			observed.DefaultExpression = &defaultValue.String
		}
		result = append(result, &protocol.Column{Name: name, Observed: observed})
	}
	return result, rows.Err()
}

func inspectIndexes(ctx context.Context, db backend.Querier, table string) ([]*protocol.ObservedIndex, error) {
	indexes, err := storedTables(ctx, db, "index", table)
	if err != nil {
		return nil, err
	}
	result := make([]*protocol.ObservedIndex, 0, len(indexes))
	for _, index := range indexes {
		observed := &protocol.ObservedIndex{Name: index.name, TableName: table, Unique: strings.HasPrefix(index.sql, "CREATE UNIQUE INDEX"),
			Condition: indexPredicate(index.sql)}
		if indexStorage() {
			observed.StorageParameters = readStorageParameters(index.sql)
		}
		rows, err := db.QueryContext(ctx, "SELECT name, \"desc\" FROM pragma_index_xinfo(?) WHERE key = 1 ORDER BY seqno", index.name)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var column string
			var descending int
			if err := rows.Scan(&column, &descending); err != nil {
				_ = rows.Close()
				return nil, err
			}
			observed.Columns = append(observed.Columns, column)
			observed.Parts = append(observed.Parts, &protocol.CapturedIndexPart{Column: column, Descending: descending != 0})
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		result = append(result, observed)
	}
	return result, nil
}

// heldGrant is the privilege and the role of the grant the read reports on
// every table in a table grants mode.
const heldGrantRole, heldGrantPrivilege = "reader", "SELECT"

// heldGrants are the common objects a read in a table grants mode reports:
// heldGrant on each table, complete, since the fixture holds no other.
func heldGrants(tables []stored) *protocol.ObservedCommonObjects {
	observed := &protocol.ObservedCommonObjects{Coverage: []*protocol.CommonObjectCoverage{{Kind: protocol.CommonObjectSupport_GRANT,
		Knowledge: &protocol.ModelKnowledge{State: protocol.ModelKnowledge_COMPLETE}}}}
	for _, table := range tables {
		observed.Grants = append(observed.Grants, &protocol.ObservedGrant{Role: heldGrantRole, Privilege: heldGrantPrivilege,
			Target: &protocol.Reference{Engine: "fixture", Kind: "table", Name: table.name}})
	}
	return observed
}

// PrepareCommonObjects keeps a declaration as it is: the grants are the only
// common objects of a table grants mode, and the fixture reads one back in
// the spelling the read reports.
func (o *owner) PrepareCommonObjects(ctx context.Context, request *protocol.PrepareCommonObjectsRequest) (*protocol.PreparedCommonObjects, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &protocol.PreparedCommonObjects{Complete: true, Prepared: proto.CloneOf(request.GetDeclared())}, nil
}
