// Package mssqltypes handles the SQL Server types created independently
// of their consumers. SQL Server has no ALTER TYPE for these definitions.
package mssqltypes

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlservername"
	"ptah.run/internal/tableref"
)

// Enabled reports whether the target accepts aliases and table types.
func Enabled(dialect string) bool {
	d, ok := platform.Lookup(dialect)
	return ok && d.Grammar.Forms.AliasAndTableTypes
}
func quoted(d schemaext.SQLServerType) string {
	name := sqlident.Quote(platform.SQLServer, d.Name)
	if d.Schema != "" {
		name = sqlident.Quote(platform.SQLServer, d.Schema) + "." + name
	}
	return name
}

var nullable = map[bool]string{true: " NULL", false: " NOT NULL"}

func validScalar(s string) bool {
	return strings.TrimSpace(s) != "" && !strings.ContainsAny(s, ";\x00\r\n") && !strings.Contains(s, "--") && !strings.Contains(s, "/*")
}

// Statement returns the CREATE statement for an alias or table type.
func Statement(d schemaext.SQLServerType) (string, error) {
	if d.Name == "" {
		return "", fmt.Errorf("CREATE TYPE requires a name")
	}
	sql := "CREATE TYPE " + quoted(d)
	if len(d.Columns) == 0 {
		if !validScalar(d.Base) || len(d.PrimaryKey) != 0 || d.MemoryOptimized {
			return "", fmt.Errorf("alias type %q requires a scalar base type", d.Name)
		}
		return sql + " FROM " + d.Base + nullable[d.Nullable], nil
	}
	if d.Base != "" || d.Nullable {
		return "", fmt.Errorf("table type %q cannot have an alias base or nullability", d.Name)
	}
	var parts []string
	names := make(map[string]bool)
	for _, col := range d.Columns {
		if !validScalar(col.Type) || col.Name == "" || names[col.Name] {
			return "", fmt.Errorf("invalid or duplicate column %q in table type %q", col.Name, d.Name)
		}
		names[col.Name] = true
		parts = append(parts, sqlident.Quote(platform.SQLServer, col.Name)+" "+col.Type+nullable[col.Nullable && !slices.Contains(d.PrimaryKey, col.Name)])
	}
	if len(d.PrimaryKey) > 0 {
		var key []string
		for _, column := range d.PrimaryKey {
			if !names[column] {
				return "", fmt.Errorf("primary key of table type %q names unknown or repeated column %q", d.Name, column)
			}
			delete(names, column)
			key = append(key, sqlident.Quote(platform.SQLServer, column))
		}
		pk := "PRIMARY KEY"
		if d.MemoryOptimized {
			pk += " NONCLUSTERED"
		}
		parts = append(parts, pk+" ("+strings.Join(key, ", ")+")")
	} else if d.MemoryOptimized {
		return "", fmt.Errorf("memory-optimized table type %q requires a primary key", d.Name)
	}
	sql += " AS TABLE (" + strings.Join(parts, ", ") + ")"
	if d.MemoryOptimized {
		sql += " WITH (MEMORY_OPTIMIZED = ON)"
	}
	return sql, nil
}

// Declarations creates scalar aliases before columns of table types use them.
func Declarations(definitions []schemaext.SQLServerType) []ast.Node {
	var result []ast.Node
	for _, table := range []bool{false, true} {
		for _, d := range definitions {
			if (len(d.Columns) > 0) != table {
				continue
			}
			n := ast.NewCreateType(tableref.Canonical(d.Schema, d.Name), nil)
			n.Defined = &d
			result = append(result, n)
		}
	}
	return result
}

// Scalar SQL keywords can vary in case. A reference to an alias follows
// the database collation, even inside a table type.
func sameColumnType(left, right string, semantics identifier.Semantics, held map[string]schemaext.SQLServerType) bool {
	a, aOK := tableref.Parse(left)
	b, bOK := tableref.Parse(right)
	if aOK && bOK {
		x := sqlservername.Identity(semantics, a.Schema, a.Name)
		y := sqlservername.Identity(semantics, b.Schema, b.Name)
		if a.Qualified || b.Qualified || held[x].Name != "" || held[y].Name != "" {
			return x == y
		}
	}
	return strings.EqualFold(strings.Join(strings.Fields(left), ""), strings.Join(strings.Fields(right), ""))
}

func same(a, b schemaext.SQLServerType, semantics identifier.Semantics, held map[string]schemaext.SQLServerType) bool {
	// The scalar type spelling is case-insensitive. Table type column names
	// and their primary key positions compare under the catalog collation.
	sameName := func(x, y string) bool { return semantics.ColumnIdentityKey(x) == semantics.ColumnIdentityKey(y) }
	if !slices.EqualFunc(a.PrimaryKey, b.PrimaryKey, sameName) || !slices.EqualFunc(a.Columns, b.Columns, func(x, y schemaext.TypeColumn) bool { return sameName(x.Name, y.Name) }) {
		return false
	}
	a.Schema, b.Schema = "", ""
	a.Name = b.Name
	a.PrimaryKey = b.PrimaryKey
	a.Columns = slices.Clone(a.Columns)
	for j := range a.Columns {
		if !sameColumnType(a.Columns[j].Type, b.Columns[j].Type, semantics, held) {
			return false
		}
		a.Columns[j].Type = b.Columns[j].Type
		a.Columns[j].Name = b.Columns[j].Name
	}
	left, err := Statement(a)
	right, other := Statement(b)
	return err == nil && other == nil && strings.EqualFold(strings.Join(strings.Fields(left), ""), strings.Join(strings.Fields(right), ""))
}
func blocked(d schemaext.SQLServerType, current *catalog.Database, semantics identifier.Semantics) error {
	key := sqlservername.Identity(semantics, d.Schema, d.Name)
	for _, table := range current.Tables {
		for _, col := range table.Columns {
			name, ok := tableref.Parse(cmp.Or(col.ColumnType, col.DataType))
			if ok && sqlservername.Identity(semantics, name.Schema, name.Name) == key {
				return fmt.Errorf("cannot drop type %s: column %s.%s still uses it", key, tableref.Canonical(table.Schema, table.Name), col.Name)
			}
		}
	}
	return nil
}

// Changes refuses a replacement while a table column depends on its type.
func Changes(desired []schemaext.SQLServerType, current *catalog.Database, semantics identifier.Semantics, limits coverage.Set) ([]difftypes.DefinedTypeChange, error) {
	key := func(d schemaext.SQLServerType) string { return sqlservername.Identity(semantics, d.Schema, d.Name) }
	held := make(map[string]schemaext.SQLServerType)
	for _, d := range current.DefinedTypes {
		held[key(d)] = d
	}
	seen := make(map[string]bool)
	var changes []difftypes.DefinedTypeChange
	for _, d := range desired {
		if _, err := Statement(d); err != nil {
			return nil, err
		}
		name := key(d)
		if seen[name] {
			return nil, fmt.Errorf("duplicate type %q", name)
		}
		seen[name] = true
		for _, unread := range current.UnmodeledObjects {
			if unread.Kind == "type" && sqlservername.Identity(semantics, unread.Schema, unread.Name) == name {
				return nil, fmt.Errorf("type %q cannot be compared: %s", name, unread.Reason)
			}
		}
		before, ok := held[name]
		if ok {
			if same(before, d, semantics, held) {
				continue
			}
			if err := blocked(before, current, semantics); err != nil {
				return nil, err
			}
		}
		changes = append(changes, difftypes.DefinedTypeChange{Before: before, After: d})
	}
	for _, before := range current.DefinedTypes {
		if len(desired) > 0 && !seen[key(before)] && limits.DescribesSchema(cmp.Or(before.Schema, semantics.DefaultSchema)) {
			if err := blocked(before, current, semantics); err != nil {
				return nil, err
			}
			changes = append(changes, difftypes.DefinedTypeChange{Before: before})
		}
	}
	return changes, nil
}

// Creates drops replaced types, then defines all types before routines.
func Creates(changes []difftypes.DefinedTypeChange) []ast.Node {
	var types []schemaext.SQLServerType
	for _, change := range changes {
		if change.After.Name != "" {
			types = append(types, change.After)
		}
	}
	return append(removals(changes, replaceType), Declarations(types)...)
}

// Drops removes obsolete types after tables and routines have gone.
func Drops(changes []difftypes.DefinedTypeChange) []ast.Node { return removals(changes, dropType) }

type removalPhase uint8

const (
	replaceType removalPhase = iota
	dropType
)

func removals(changes []difftypes.DefinedTypeChange, phase removalPhase) []ast.Node {
	replacing := phase == replaceType
	var result []ast.Node
	for _, table := range []bool{true, false} {
		for _, change := range changes {
			if change.Before.Name != "" && (change.After.Name != "") == replacing && (len(change.Before.Columns) > 0) == table {
				result = append(result, ast.NewRawSQL("DROP TYPE "+quoted(change.Before)+";"))
			}
		}
	}
	return result
}
