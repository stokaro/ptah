package mysql

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/internal/fanout"
	"ptah.run/internal/readscope"
	"ptah.run/internal/sqlrunner"
)

// tableDefinitions lives for the inspection of one database. Index hints
// and partition options come from the same SHOW CREATE TABLE result.
type tableDefinitions struct {
	dialect, database, current string
	ddl                        map[string]string
}

// tableDDL returns the selected tables in input order. Filter before
// opening sessions so an excluded table never causes a query. Only the
// caller updates the map, after the workers have returned.
func (r *Reader) tableDDL(ctx context.Context, defs tableDefinitions, tables []catalog.Table) (selected []catalog.Table, err error) {
	scope := readscope.Read{Dialect: defs.dialect, Current: defs.current}
	for _, table := range tables {
		scope.Objects = append(scope.Objects, readscope.Object{Kind: readscope.Tables, Schema: cmp.Or(table.Schema, defs.database), Name: table.Name})
	}
	var missing []string
	for i, keep := range readscope.Keeps(ctx, scope) {
		if keep {
			table := tables[i]
			selected = append(selected, table)
			if _, ok := defs.ddl[table.Name]; !ok {
				missing = append(missing, table.Name)
			}
		}
	}
	if len(missing) == 0 {
		return selected, nil
	}
	sessions, release, err := r.bodySessions(ctx, len(missing))
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, release()) }()
	ddl, err := fanout.InOrder(ctx, sessions, len(missing), func(ctx context.Context, on sqlrunner.Runner, i int) (string, error) {
		var name, definition string
		query := "SHOW CREATE TABLE " + quoteQualifiedIdent(defs.database, missing[i])
		if err := on.QueryRowContext(ctx, query).Scan(&name, &definition); err != nil {
			return "", fmt.Errorf("table %q: %w", missing[i], err)
		}
		return definition, nil
	})
	if err != nil {
		return nil, err
	}
	for i, table := range missing {
		defs.ddl[table] = ddl[i]
	}
	return selected, nil
}
