package mysql

import (
	"context"
	"database/sql"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// isTiDB reports a version string of TiDB, which speaks the mysql dialect.
func isTiDB(version string) bool {
	return capability.CompatibleServer(platform.MySQL, version) == "TiDB"
}

// dropTiDBObjects drops the views, foreign keys, tables and sequences of schema
// on TiDB, after the checks that nothing outside of it reads them.
//
// It takes no lock. TiDB accepts LOCK TABLES and ignores it unless its
// configuration file turns table locks on, and it has no metadata-lock waiters
// to watch, so the handoff [Writer.dropDatabaseObjects] protects a drop with
// protects nothing there. An object another session creates while this runs can
// therefore outlive the cleanup, or lose what it reads. FOREIGN_KEY_CHECKS is
// on, so a foreign key created meanwhile still makes DROP TABLE fail.
func dropTiDBObjects(ctx context.Context, conn *sql.Conn, schema string) error {
	foreignKeys, err := listInternalForeignKeys(ctx, conn, schema)
	if err != nil {
		return err
	}
	objects, err := listCleanupObjects(ctx, conn, schema)
	if err != nil {
		return err
	}
	groups := groupCleanupObjects(objects)
	if err := rejectExternalForeignKeys(ctx, conn, schema); err != nil {
		return err
	}
	// The dialect names whose search of view definitions runs, and TiDB
	// qualifies and quotes each table reference as MariaDB does.
	if err := rejectExternalViews(ctx, conn, schema, platform.MariaDB); err != nil {
		return err
	}
	if err := dropTogether(ctx, conn, schema, "VIEW", groups.views); err != nil {
		return err
	}
	if err := dropCleanupForeignKeys(ctx, conn, schema, foreignKeys); err != nil {
		return err
	}
	if err := dropTogether(ctx, conn, schema, "TABLE", groups.tables); err != nil {
		return err
	}
	return dropRemainingCleanupObjects(ctx, conn, schema, groups.remaining)
}

// dropTogether drops the named objects of one kind in one statement.
func dropTogether(ctx context.Context, conn *sql.Conn, schema, kind string, names []string) error {
	if len(names) == 0 {
		return nil
	}
	dropSQL := buildDropObjectsSQL(schema, kind, names)
	_, err := conn.ExecContext(ctx, dropSQL)
	return formatDropObjectsError(kind, names, dropSQL, err)
}
