package postgres

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/internal/pgsettings"
)

const tableSettingsSQL = `SELECT n.nspname, c.relname, COALESCE(a.amname,''), c.relreplident,
 COALESCE(r.relname,''), COALESCE(to_json(c.reloptions)::text,'[]'),
 current_setting('server_version_num')::integer < 150000
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
LEFT JOIN pg_catalog.pg_am a ON a.oid=c.relam
LEFT JOIN pg_catalog.pg_index i ON i.indrelid=c.oid AND i.indisreplident
LEFT JOIN pg_catalog.pg_class r ON r.oid=i.indexrelid
WHERE c.relkind IN ('r','p')
AND n.nspname IN (SELECT pg_catalog.json_array_elements_text($1::json))
AND (c.reloptions IS NOT NULL OR c.relreplident<>'d' OR a.amname<>'heap' OR current_setting('server_version_num')::integer < 150000)`

// readTableSettings inspects explicit values across all selected schemas.
// On pre-15 servers retain even the default access method so that comparison
// can refuse a method change before generating SQL the server cannot run.
func (r *Reader) readTableSettings(ctx context.Context, db *catalog.Database) error {
	if len(db.Tables) == 0 {
		return nil
	}
	tables := make(map[[2]string]*catalog.Table, len(db.Tables))
	for i := range db.Tables {
		t := &db.Tables[i]
		tables[[2]string{cmp.Or(t.Schema, r.schema), t.Name}] = t
	}
	names, err := json.Marshal(r.schemasToRead())
	if err != nil {
		return err
	}
	rows, err := r.db.QueryContext(ctx, tableSettingsSQL, string(names))
	if err != nil {
		return fmt.Errorf("read PostgreSQL table settings: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var schema, name, method, replica, index, parameters string
		var readOnly bool
		if err := rows.Scan(&schema, &name, &method, &replica, &index, &parameters, &readOnly); err != nil {
			return err
		}
		table := tables[[2]string{schema, name}]
		if table == nil {
			continue
		}
		var settings []*pgsettings.Setting
		if method != "" && (readOnly || method != "heap") {
			settings = append(settings, &pgsettings.Setting{Class: pgsettings.Access, Value: method, ReadOnly: readOnly})
		}
		if replica != "d" {
			settings = append(settings, &pgsettings.Setting{Class: pgsettings.Replica, Value: map[string]string{"n": "NOTHING", "f": "FULL", "i": "USING INDEX"}[replica], Index: index})
		}
		options, err := storageParameters(parameters)
		if err != nil {
			return err
		}
		if len(options) > 0 {
			settings = append(settings, &pgsettings.Setting{Class: pgsettings.Storage, Parameters: options})
		}
		for _, s := range settings {
			if err := s.Validate(); err != nil {
				db.UnmodeledObjects = append(db.UnmodeledObjects, catalog.UnmodeledObject{Kind: s.Class, Name: name, Schema: schema, Reason: err.Error()})
				continue
			}
			table.Facets, err = table.Facets.With(s)
			if err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	covered, err := pgsettings.Coverage(schemaext.Observed)
	if err != nil {
		return err
	}
	db.FeatureCoverage, err = db.FeatureCoverage.Combine(covered)
	return err
}

func storageParameters(parameters string) ([]string, error) {
	var options []string
	if err := json.Unmarshal([]byte(parameters), &options); err != nil {
		return nil, err
	}
	for i, v := range options {
		options[i] = strings.ToLower(v)
	}
	slices.Sort(options)
	return options, nil
}
