package mssqlindex

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mssqlmode"
	"ptah.run/internal/sqlservername"
	"ptah.run/internal/tableref"
)

func tableKey(schema, name string) string {
	return strings.ToLower(tableref.Canonical(cmp.Or(schema, "dbo"), name))
}
func resolveIndex(i schemaext.FullTextIndex, db *schemamodel.Database) (schemaext.FullTextIndex, error) {
	if i.Table == "" || len(i.Columns) == 0 || i.Key == "" && !i.Primary {
		return i, fmt.Errorf("FULLTEXT index on %s requires columns and a key", i.Table)
	}
	if i.Primary {
		for _, table := range db.Tables {
			if tableKey(i.Schema, i.Table) != tableKey(table.Schema, table.Name) {
				continue
			}
			primary := len(table.PrimaryKey) > 0 || slices.ContainsFunc(db.Fields, func(f schemamodel.Field) bool { return f.StructName == table.StructName && f.Primary })
			if !primary {
				break
			}
			i.Key = cmp.Or(table.PrimaryKeyName, sqlservername.PrimaryKey(table.Name))
			return i, nil
		}
		return i, fmt.Errorf("FULLTEXT index on %s references a missing primary key", i.Table)
	}
	return i, nil
}

// Changes compares the database catalogs and one index per table.
// A missing catalog in the declaration means the server default.
func Changes(desired *schemamodel.Database, current *catalog.Database, dialect string) (*difftypes.FullTextChanges, error) {
	if len(desired.FullTextCatalogs)+len(current.FullTextCatalogs)+len(desired.FullTextIndexes)+len(current.FullTextIndexes) == 0 {
		return nil, nil
	}
	if !mssqlmode.Enabled(dialect) {
		return nil, fmt.Errorf("CREATE FULLTEXT is unsupported for %s", dialect)
	}
	c := &difftypes.FullTextChanges{}
	catalogs, err := compareCatalogs(c, desired.FullTextCatalogs, current.FullTextCatalogs)
	if err != nil {
		return nil, err
	}
	if err := compareFullTextIndexes(c, desired, current.FullTextIndexes, catalogs); err != nil {
		return nil, err
	}
	if !c.HasChanges() {
		return nil, nil
	}
	return c, nil
}

func compareCatalogs(c *difftypes.FullTextChanges, desired, current []schemaext.FullTextCatalog) (map[string]schemaext.FullTextCatalog, error) {
	catalogs := make(map[string]schemaext.FullTextCatalog, len(current))
	seen := make(map[string]bool, len(desired))
	for _, entry := range current {
		catalogs[entry.Name] = entry
	}
	for _, entry := range desired {
		if seen[entry.Name] || entry.Name == "" {
			return nil, fmt.Errorf("invalid or duplicate FULLTEXT CATALOG %q", entry.Name)
		}
		seen[entry.Name] = true
		if old, ok := catalogs[entry.Name]; !ok {
			c.CatalogsAdded = append(c.CatalogsAdded, entry)
		} else if old.Default != entry.Default {
			return nil, fmt.Errorf("changing the default FULLTEXT CATALOG %q requires an explicit migration", entry.Name)
		}
	}
	for _, entry := range current {
		if len(desired) > 0 && !seen[entry.Name] {
			c.CatalogsRemoved = append(c.CatalogsRemoved, entry)
		}
	}
	return catalogs, nil
}

func compareFullTextIndexes(
	c *difftypes.FullTextChanges, desired *schemamodel.Database,
	current []schemaext.FullTextIndex, catalogs map[string]schemaext.FullTextCatalog,
) error {
	held := make(map[string]schemaext.FullTextIndex, len(current))
	seen := make(map[string]bool, len(desired.FullTextIndexes))
	for _, i := range current {
		held[tableKey(i.Schema, i.Table)] = i
	}
	for _, definition := range desired.FullTextIndexes {
		i, err := resolveIndex(definition, desired)
		if err != nil {
			return err
		}
		name := tableKey(i.Schema, i.Table)
		if seen[name] {
			return fmt.Errorf("duplicate FULLTEXT INDEX on %s", name)
		}
		seen[name] = true
		if before, ok := held[name]; ok {
			if sameFullTextIndex(before, i, catalogs[before.Catalog].Default) {
				continue
			}
			c.IndexesRemoved = append(c.IndexesRemoved, before)
		}
		c.IndexesAdded = append(c.IndexesAdded, i)
	}
	for _, i := range current {
		if len(desired.FullTextIndexes) > 0 && !seen[tableKey(i.Schema, i.Table)] && desired.NotDescribed.DescribesSchema(i.Schema) {
			c.IndexesRemoved = append(c.IndexesRemoved, i)
		}
	}
	return nil
}

func sameFullTextIndex(before, desired schemaext.FullTextIndex, defaultCatalog bool) bool {
	sameKey := before.Key == desired.Key || before.Primary && desired.Primary
	sameCatalog := desired.Catalog == before.Catalog || desired.Catalog == "" && defaultCatalog
	return sameKey && sameCatalog && slices.Equal(before.Columns, desired.Columns)
}

// Before drops dependent indexes before key changes and creates catalogs.
func Before(changes *difftypes.FullTextChanges) []ast.Node {
	if changes == nil {
		return nil
	}
	var nodes []ast.Node
	for _, i := range changes.IndexesRemoved {
		nodes = append(nodes, ast.NewRawSQL("DROP FULLTEXT INDEX ON "+qualified(i)+";"))
	}
	for _, catalog := range changes.CatalogsAdded {
		sql := "CREATE FULLTEXT CATALOG " + quote(catalog.Name)
		if catalog.Default {
			sql += " AS DEFAULT"
		}
		nodes = append(nodes, ast.NewRawSQL(sql+";"))
	}
	return nodes
}

// After emits full-text indexes once the table and unique key exist.
func After(changes *difftypes.FullTextChanges) []ast.Node {
	if changes == nil {
		return nil
	}
	var nodes []ast.Node
	for _, i := range changes.IndexesAdded {
		var columns []string
		for _, column := range i.Columns {
			columns = append(columns, quote(column))
		}
		sql := "CREATE FULLTEXT INDEX ON " + qualified(i) + " (" + strings.Join(columns, ", ") + ") KEY INDEX " + quote(i.Key)
		if i.Catalog != "" {
			sql += " ON " + quote(i.Catalog)
		}
		nodes = append(nodes, ast.NewRawSQL(sql+";"))
	}
	for _, catalog := range changes.CatalogsRemoved {
		nodes = append(nodes, ast.NewRawSQL("DROP FULLTEXT CATALOG "+quote(catalog.Name)+";"))
	}
	return nodes
}

// Declarations renders catalog and index statements after regular indexes.
func Declarations(desired *schemamodel.Database, dialect string) ([]ast.Node, error) {
	changes, err := Changes(desired, &catalog.Database{}, dialect)
	if err != nil {
		return nil, err
	}
	return append(Before(changes), After(changes)...), nil
}
