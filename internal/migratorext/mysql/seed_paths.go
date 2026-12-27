package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/internal/migratorext"
)

// CheckSeedPaths compares paths under the actual seed_path collation, including
// the collation of an existing ledger. Compare pairs of blocks to keep each
// query bounded while still checking collisions across block boundaries.
func (catalog) CheckSeedPaths(ctx context.Context, q migratorext.Queryer, table string, paths []string) error {
	const size = 128
	if len(paths) < 2 {
		return nil
	}
	for i := 0; i < len(paths); i += size {
		left := paths[i:min(i+size, len(paths))]
		for j := i; j < len(paths); j += size {
			candidates := left
			if i != j {
				candidates = append(slices.Clone(left), paths[j:min(j+size, len(paths))]...)
			}
			if err := checkPathGroup(ctx, q, table, candidates); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkPathGroup(ctx context.Context, q migratorext.Queryer, table string, paths []string) error {
	// The empty first arm supplies the column's collation. Return positions so
	// the diagnostic preserves both spellings even on an accent-insensitive key.
	var query strings.Builder
	fmt.Fprintf(&query, "SELECT MIN(pos), MAX(pos) FROM (SELECT seed_path, 0 AS pos FROM %s WHERE 1=0", table)
	args := make([]any, len(paths))
	for i, name := range paths {
		fmt.Fprintf(&query, " UNION ALL SELECT ?, %d", i)
		args[i] = name
	}
	query.WriteString(") AS candidates GROUP BY seed_path HAVING COUNT(*) > 1 ORDER BY MIN(pos) LIMIT 1")
	var first, last int
	err := q.QueryRowContext(ctx, query.String(), args...).Scan(&first, &last)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check seed_path collation: %w", err)
	}
	return fmt.Errorf("seed_path collation cannot distinguish %q and %q. Use distinct names or a binary collation", paths[first], paths[last])
}
