package pgconnect

import (
	"context"
	"database/sql"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// TakeBackProbeDDL drops, on YugabyteDB, the temporary objects a probe made,
// because the probe's rollback does not.
//
// YugabyteDB runs a DDL statement issued inside a transaction block outside
// that transaction, unless the server was started with
// yb_ddl_transaction_block_enabled, which is off by default and cannot be set
// for a session. Measured on 2026.1.2: a temporary table, view, function,
// domain or type a probe creates outlives the rollback to the probe's
// savepoint and the rollback of the transaction. When the probe made the
// session's first temporary object, the session's temporary schema was made
// after the savepoint too: the session forgets the schema at the rollback,
// and does not empty it when it ends. So the objects outlive the session,
// until another session is given the same temporary schema, and meanwhile
// keep what they name from being dropped by anyone. The cleanup of a shadow
// database fails on `DROP TYPE mood` with 2BP01 because a probe table's
// column has the type, and `DROP ROLE` fails the same way for a role a probe
// table's policy names (stokaro/ptah#6735).
//
// So on YugabyteDB the session gets its temporary schema here, before any
// savepoint, if it has none: a rollback to a savepoint then leaves the session
// knowing the schema. The objects already in the schema are listed, and the
// returned function drops, inside the transaction, every object the probes
// added. An object the session held before is left alone: on a pinned session
// it is the owner's. PostgreSQL and CockroachDB roll a probe's DDL back, and
// nothing is made or listed.
func (Service) TakeBackProbeDDL(ctx context.Context, tx *sql.Tx, info catalog.ServerInfo) (func(context.Context) error, error) {
	if capability.BannerPlatform(info.Version) != platform.YugabyteDB {
		return nil, nil
	}
	var schema uint32
	if err := tx.QueryRowContext(ctx, "SELECT pg_my_temp_schema()::oid").Scan(&schema); err != nil {
		return nil, fmt.Errorf("read the session's temporary schema: %w", err)
	}
	held := make(map[temporaryObjectKey]struct{})
	if schema == 0 {
		made, err := makeTemporarySchema(ctx, tx)
		if err != nil || !made {
			// A server that refuses a temporary table here refuses the
			// probes' temporary tables too, so they make nothing to drop.
			return nil, err
		}
	} else {
		listed, err := temporaryObjects(ctx, tx)
		if err != nil {
			return nil, fmt.Errorf("list the session's temporary objects: %w", err)
		}
		for _, object := range listed {
			held[object.key] = struct{}{}
		}
	}
	return func(ctx context.Context) error {
		present, err := temporaryObjects(ctx, tx)
		if err != nil {
			return fmt.Errorf("list the temporary objects a probe made: %w", err)
		}
		for _, object := range present {
			if _, ok := held[object.key]; ok {
				continue
			}
			if _, err := tx.ExecContext(ctx, object.drop); err != nil {
				return fmt.Errorf("drop a temporary object a probe made: %w", err)
			}
		}
		return nil
	}, nil
}

// temporarySchemaAnchor names the table that makes a session's temporary
// schema, and the savepoint around it.
const temporarySchemaAnchor = "ptah_probe_temporary_schema"

// makeTemporarySchema makes the session's temporary schema by creating a
// temporary table and dropping it. made is false, with a nil error, when the
// server refused the table, as a read-only transaction or a role without the
// TEMPORARY privilege does; the savepoint around the statement keeps that
// refusal from failing the transaction.
func makeTemporarySchema(ctx context.Context, tx *sql.Tx) (made bool, err error) {
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+temporarySchemaAnchor); err != nil {
		return false, fmt.Errorf("make the session's temporary schema: %w", err)
	}
	if _, refused := tx.ExecContext(ctx, "CREATE TEMPORARY TABLE "+temporarySchemaAnchor+" ()"); refused != nil {
		if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+temporarySchemaAnchor); err != nil {
			return false, fmt.Errorf("make the session's temporary schema: %w; roll back: %w", refused, err)
		}
		return false, nil
	}
	for _, statement := range []string{
		"DROP TABLE pg_temp." + temporarySchemaAnchor,
		"RELEASE SAVEPOINT " + temporarySchemaAnchor,
	} {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return false, fmt.Errorf("make the session's temporary schema: %w", err)
		}
	}
	return true, nil
}

// temporaryObject is one object of the session's temporary schema: its
// catalog and OID, and the statement that drops it.
type temporaryObject struct {
	key  temporaryObjectKey
	drop string
}

// temporaryObjectKey names a catalog row: the catalog's name and the OID.
type temporaryObjectKey struct {
	catalog string
	oid     uint32
}

// temporaryObjectsQuery lists the relations, routines and types of the
// session's temporary schema that a drop has to name, each with the statement
// that drops it. An object that goes with another one, such as an index, a
// partition, a table's row type or an array type, is left out: the catalog
// records an automatic or internal dependency for it. YugabyteDB also records
// an internal dependency of a partitioned table on itself, which does not
// count. pg_my_temp_schema() is zero for a session that has no temporary
// schema, and the list is empty then.
const temporaryObjectsQuery = `
SELECT object.catalog::text, object.oid,
	format('DROP %s IF EXISTS %s CASCADE',
		CASE identified.type WHEN 'composite type' THEN 'TYPE' ELSE upper(identified.type) END,
		identified.identity)
FROM (
	SELECT 'pg_class'::regclass AS catalog, c.oid FROM pg_class c
	WHERE c.relnamespace = pg_my_temp_schema() AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
	UNION ALL
	SELECT 'pg_proc'::regclass, p.oid FROM pg_proc p WHERE p.pronamespace = pg_my_temp_schema()
	UNION ALL
	SELECT 'pg_type'::regclass, t.oid FROM pg_type t
	WHERE t.typnamespace = pg_my_temp_schema() AND t.typtype IN ('c', 'd', 'e', 'r')
) object
CROSS JOIN LATERAL pg_identify_object(object.catalog, object.oid, 0) identified
WHERE NOT EXISTS (
	SELECT 1 FROM pg_depend d
	WHERE d.classid = object.catalog AND d.objid = object.oid AND d.deptype IN ('a', 'i')
		AND (d.refclassid, d.refobjid) <> (d.classid, d.objid)
)
ORDER BY 1, 2`

// temporaryObjects lists the objects of the session's temporary schema, in
// the order [temporaryObjectsQuery] gives.
func temporaryObjects(ctx context.Context, tx *sql.Tx) ([]temporaryObject, error) {
	rows, err := tx.QueryContext(ctx, temporaryObjectsQuery)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var objects []temporaryObject
	for rows.Next() {
		var object temporaryObject
		if err := rows.Scan(&object.key.catalog, &object.key.oid, &object.drop); err != nil {
			return nil, err
		}
		objects = append(objects, object)
	}
	return objects, rows.Err()
}
