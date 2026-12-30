package migrationlintreport

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/lintkit"
	"ptah.run/migration/lint"
)

// baselineTables names tables whose columns, keys and indexes a version
// can inspect. A nil set requires the whole catalog.
type baselineTables map[string]bool

func baselineTablesByVersion(files []lint.File) map[int64]baselineTables {
	versions := make(map[int64]baselineTables)
	for i := range files {
		file := &files[i]
		if !file.IsUp {
			continue
		}
		tables, seen := versions[file.Version]
		if !seen {
			tables = make(baselineTables)
		}
		for _, statement := range file.Statements {
			if tables == nil || !tables.collect(statement.Words) {
				tables = nil
				break
			}
		}
		if len(tables) == 0 {
			tables = nil
		}
		versions[file.Version] = tables
	}
	return versions
}

// A column edit can inspect all keys of its table. Keep every namesake so
// ambiguity is preserved. Operations on other objects, references to another
// table and executable expressions need the full state.
func (tables baselineTables) collect(words []string) bool {
	if !lintkit.IsAlterTable(words) {
		return false
	}
	start := 2
	if start < len(words) && words[start] == "ONLY" {
		start++
	}
	start = lintkit.SkipIfExists(words, start)
	ref, next := lintkit.TableRefAt(words, words, start)
	if ref.Normalized == "" || next+1 >= len(words) {
		return false
	}
	for _, part := range words[start:next] {
		if part != "." && strings.Contains(part, ".") {
			return false
		}
	}
	switch words[next] {
	case "ADD", "ALTER", "DROP", "RENAME", "MODIFY":
	default:
		return false
	}
	if words[next+1] != "COLUMN" {
		return false
	}
	for _, word := range words[next+2:] {
		switch word {
		case "REFERENCES", "SELECT", "EXEC", "EXECUTE", "SEQUENCE", "NEXTVAL", "CURRVAL", "CASCADE", ",":
			return false
		}
	}
	parts := strings.Split(ref.Normalized, ".")
	tables[parts[len(parts)-1]] = true
	return true
}

func (tables baselineTables) project(schema *catalog.Database) *catalog.Database {
	if len(tables) == 0 {
		return schema
	}
	// A missing qualified schema changes how a rule resolves an unqualified
	// name. Keep the whole state when the read spans named schemas.
	for i := range schema.Tables {
		if schema.Tables[i].Schema != "" {
			return schema
		}
	}
	local := *schema
	local.Tables = nil
	local.Indexes = nil
	local.Constraints = nil
	for _, table := range schema.Tables {
		if tables[lintkit.NormalizeIdent(table.Name)] {
			local.Tables = append(local.Tables, table)
		}
	}
	for _, index := range schema.Indexes {
		if tables[lintkit.NormalizeIdent(index.TableName)] {
			local.Indexes = append(local.Indexes, index)
		}
	}
	for _, constraint := range schema.Constraints {
		if tables[lintkit.NormalizeIdent(constraint.TableName)] {
			local.Constraints = append(local.Constraints, constraint)
		}
	}
	return &local
}
