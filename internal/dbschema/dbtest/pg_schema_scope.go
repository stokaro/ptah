package dbtest

import (
	"database/sql/driver"
	"encoding/json"
	"strings"
)

// PostgresSchemas applies a single-schema catalog fixture to each name bound
// in a batched read, with the same leading scope and position as the query.
func PostgresSchemas(answer QueryHandler) QueryHandler {
	return func(query string, args []driver.NamedValue) (QueryResult, error) {
		if !strings.Contains(query, "ptah_scope.name") {
			return answer(query, args)
		}
		raw, _ := args[0].Value.(string)
		var names []string
		if err := json.Unmarshal([]byte(raw), &names); err != nil {
			return QueryResult{}, err
		}
		var result QueryResult
		for _, name := range names {
			args[0].Value = name
			part, err := answer(query, args)
			if err != nil {
				return QueryResult{}, err
			}
			result.Columns = append([]string{"scope", "position"}, part.Columns...)
			for i, row := range part.Rows {
				result.Rows = append(result.Rows, append([]driver.Value{name, int64(i + 1)}, row...))
			}
		}
		return result, nil
	}
}
