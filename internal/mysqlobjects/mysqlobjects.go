// Package mysqlobjects reads, from a MySQL-family catalog, the objects of one
// database that run SQL a statement does not name: its views, the tables that
// carry a trigger, and its routines. The migrator reads them to refuse a
// tx-mode file statement that reaches one, since MySQL commits DDL implicitly
// and such an object can write outside the transaction Ptah watches.
package mysqlobjects

import (
	"context"
	"fmt"

	"ptah.run/internal/dbreset"
	"ptah.run/internal/mysqlname"
)

// Objects are the objects of one database that run SQL a statement does not
// name.
type Objects struct {
	// Relations are the database's views and the tables that carry a
	// trigger, as the catalog spells them. A table with several triggers is
	// listed once for each.
	Relations []string
	// Routines are the database's stored functions and procedures.
	Routines []string
}

// Read reads the objects of database schema through q, which answers as a
// MySQL or MariaDB server does. An error names the catalog view that failed.
//
// MariaDB compares TRIGGERS.TRIGGER_SCHEMA without case: with
// lower_case_table_names=0 a plain equality on r_t reads the triggers of R_T
// as well, so the trigger read names its database with
// [mysqlname.SameDatabase] and binds it [mysqlname.Binds] times.
func Read(ctx context.Context, q dbreset.Querier, schema string) (Objects, error) {
	views, err := names(ctx, q,
		"SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_type = 'VIEW'", schema)
	if err != nil {
		return Objects{}, fmt.Errorf("failed to inspect MySQL-family views: %w", err)
	}
	triggered, err := names(ctx, q,
		"SELECT event_object_table FROM information_schema.triggers WHERE "+mysqlname.SameDatabase("trigger_schema", "?"),
		mysqlname.BindList(schema, 1)...)
	if err != nil {
		return Objects{}, fmt.Errorf("failed to inspect MySQL-family triggers: %w", err)
	}
	routines, err := names(ctx, q,
		"SELECT routine_name FROM information_schema.routines WHERE routine_schema = ?", schema)
	if err != nil {
		return Objects{}, fmt.Errorf("failed to inspect MySQL-family routines: %w", err)
	}
	return Objects{Relations: append(views, triggered...), Routines: routines}, nil
}

// names runs query, which selects one text column, and answers its rows.
func names(ctx context.Context, q dbreset.Querier, query string, args ...any) ([]string, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var found []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		found = append(found, name)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return found, nil
}
