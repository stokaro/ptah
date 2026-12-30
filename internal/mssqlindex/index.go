// Package mssqlindex keeps index kinds that have their own CREATE
// syntax distinct across schema input, comparison, and rendering.
package mssqlindex

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/mssqlmode"
	"ptah.run/internal/sqlident"
)

// Columnstore sorts no keys and stores all columns of its table.
const Columnstore = "CLUSTERED COLUMNSTORE"

// Secondary stores the columns the index names.
const Secondary = "NONCLUSTERED COLUMNSTORE"

// WholeTable reports the one index declaration that must omit a key list.
// Both the diff validator and the renderer need the same exception.
func WholeTable(dialect, method string) bool {
	return mssqlmode.Enabled(dialect) && strings.EqualFold(method, Columnstore)
}

// Clustered reports whether the index occupies the table's one clustered slot.
func Clustered(kind string) bool {
	return strings.EqualFold(kind, "CLUSTERED") || strings.EqualFold(kind, Columnstore)
}

// Kind maps an HCL type and its optional attributes to a SQL access method.
func Kind(kind string, columns int, nonclustered *bool, scheme string) (string, error) {
	hasColumns := columns > 0
	kind = strings.ToUpper(strings.TrimSpace(kind))
	if scheme != "" {
		if kind != "SPATIAL" {
			return "", fmt.Errorf("tessellation_scheme requires SPATIAL")
		}
		switch scheme {
		case "GEOGRAPHY_AUTO_GRID", "GEOMETRY_AUTO_GRID", "GEOGRAPHY_GRID", "GEOMETRY_GRID":
			return "SPATIAL " + scheme, nil
		default:
			return "", fmt.Errorf("unsupported tessellation_scheme %q", scheme)
		}
	}
	if nonclustered != nil && kind != "" && kind != "COLUMNSTORE" {
		return "", fmt.Errorf("nonclustered is unsupported on index type %s", kind)
	}
	switch kind {
	case "COLUMNSTORE":
		separate := hasColumns
		if nonclustered != nil {
			separate = *nonclustered
		}
		if separate {
			if !hasColumns {
				return "", fmt.Errorf("NONCLUSTERED COLUMNSTORE requires columns")
			}
			return Secondary, nil
		}
		if hasColumns {
			return "", fmt.Errorf("CLUSTERED COLUMNSTORE covers the entire table and takes no column list")
		}
		return Columnstore, nil
	case "XML":
		return "PRIMARY XML", nil
	case "":
		if nonclustered != nil && !*nonclustered {
			return "CLUSTERED", nil
		}
		return "", nil
	case "SPATIAL", "CLUSTERED", "PRIMARY XML", Columnstore, Secondary:
		return kind, nil
	default:
		return "", fmt.Errorf("unsupported SQL Server index type %s", kind)
	}
}

// Special reports whether SQL Server requires the type in the CREATE prefix.
func Special(method string) bool {
	switch strings.ToUpper(method) {
	case Columnstore, Secondary, "PRIMARY XML", "XML", "SPATIAL", "COLUMNSTORE":
		return true
	default:
		return strings.HasPrefix(strings.ToUpper(method), "SPATIAL ")
	}
}

// KindChanged distinguishes ordinary and special methods. The server
// supplies the default tessellation scheme when the declaration omits it.
func KindChanged(desired, current string) bool {
	if !Special(desired) && !Special(current) {
		return false
	}
	if strings.EqualFold(desired, "SPATIAL") && strings.HasPrefix(strings.ToUpper(current), "SPATIAL ") {
		return false
	}
	return !strings.EqualFold(desired, current)
}

func checkIndexColumns(node *ast.IndexNode, method string) error {
	if node.Unique || len(node.IncludeColumns) > 0 || len(node.StorageParams) > 0 || node.Condition != "" && method != Secondary {
		return fmt.Errorf("unsupported clause on %s index %q", method, node.Name)
	}
	if method == Columnstore && len(node.Columns) != 0 {
		return fmt.Errorf("CLUSTERED COLUMNSTORE index %q takes no column list", node.Name)
	}
	if method == Secondary && len(node.Columns) == 0 {
		return fmt.Errorf("NONCLUSTERED COLUMNSTORE index %q requires columns", node.Name)
	}
	if (method == "PRIMARY XML" || strings.HasPrefix(method, "SPATIAL")) && len(node.Columns) != 1 {
		return fmt.Errorf("%s index %q requires one column", method, node.Name)
	}
	return nil
}

// Statement renders a special index. An ordinary index belongs to the
// standard renderer.
func Statement(node *ast.IndexNode) (string, error) {
	kind := strings.ToUpper(node.Type)
	scheme := ""
	if rest, ok := strings.CutPrefix(kind, "SPATIAL "); ok {
		kind = "SPATIAL"
		scheme = rest
	}
	method, err := Kind(kind, len(node.Columns), nil, scheme)
	if err != nil {
		return "", err
	}
	if err := checkIndexColumns(node, method); err != nil {
		return "", err
	}
	if scheme != "" {
		method = "SPATIAL"
	}
	sql := "CREATE " + method + " INDEX " + sqlident.Quote(platform.SQLServer, node.Name) + " ON " + sqlident.TableReference(platform.SQLServer, node.Table)
	if method != Columnstore {
		var columns []string
		for _, part := range node.EffectiveParts() {
			if part.Desc || part.Name == "" {
				return "", fmt.Errorf("%s index %q requires plain columns", method, node.Name)
			}
			columns = append(columns, sqlident.Quote(platform.SQLServer, part.Name))
		}
		sql += " (" + strings.Join(columns, ", ") + ")"
	}
	if scheme != "" {
		sql += " USING " + scheme
	}
	if node.Condition != "" {
		sql += " WHERE " + node.Condition
	}
	return sql, nil
}
