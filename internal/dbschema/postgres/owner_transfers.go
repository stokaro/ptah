package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/objectowner"
)

// firstVersionCheckingSet is the server_version_num of PostgreSQL 16.0, the
// first release that checks SET rather than membership on the new owner.
const firstVersionCheckingSet = 160000

// holdsYugabyteAdmin is the condition that the connection holds the rights of
// yb_db_admin, the YugabyteDB role that gives an object to any role.
const holdsYugabyteAdmin = `EXISTS (SELECT 1 FROM pg_catalog.pg_roles admin
	WHERE admin.rolname = 'yb_db_admin' AND pg_has_role(current_user, admin.oid, 'USAGE'))`

// OwnerTransfers asks the server which roles this connection may not give an
// object to with ALTER ... OWNER TO. The server checks a role privilege on the
// new owner: SET on PostgreSQL 16 and later, membership before 16. CockroachDB
// checks membership, and rejects SET as a privilege name although it reports
// server_version_num 180000, so the dialect decides there rather than the
// version. A superuser, and on CockroachDB a member of admin, holds both on
// every role. The server also requires the new owner to hold CREATE on the
// object's schema, which a PostgreSQL superuser is exempt from and a
// CockroachDB admin is not. YugabyteDB answers as the PostgreSQL release it is
// built on, and exempts a member of yb_db_admin from both checks, which
// pg_has_role does not report.
//
// A writer built without a dialect asks nothing and answers an empty privilege:
// a statement the server refuses there fails as it runs.
func (w *PostgreSQLWriter) OwnerTransfers(ctx context.Context) (objectowner.Transfers, error) {
	if w.db == nil {
		return objectowner.Transfers{}, fmt.Errorf("no database connection")
	}
	if w.dialect != platform.Postgres && w.dialect != platform.CockroachDB && w.dialect != platform.YugabyteDB {
		return objectowner.Transfers{}, nil
	}
	var answer objectowner.Transfers
	var superuser, admin bool
	var version int
	err := w.db.QueryRowContext(ctx, `SELECT rolname, rolsuper, current_setting('server_version_num')::integer,
			$1::boolean AND `+holdsYugabyteAdmin+`
		FROM pg_catalog.pg_roles WHERE rolname = current_user`, w.dialect == platform.YugabyteDB,
	).Scan(&answer.Connected, &superuser, &version, &admin)
	if err != nil {
		return objectowner.Transfers{}, fmt.Errorf("read the privilege an owner change requires: %w", err)
	}
	answer.SchemaExempt = admin || superuser && w.dialect != platform.CockroachDB
	answer.Privilege = "MEMBER"
	if w.dialect != platform.CockroachDB && version >= firstVersionCheckingSet {
		answer.Privilege = "SET"
	}
	rows, err := w.db.QueryContext(ctx, `SELECT rolname FROM pg_catalog.pg_roles WHERE NOT $2::boolean AND NOT pg_has_role(current_user, oid, $1::text)`,
		answer.Privilege, admin)
	if err != nil {
		return objectowner.Transfers{}, fmt.Errorf("read the roles the connection may not give an object to: %w", err)
	}
	defer rows.Close()
	answer.Refused = make([]string, 0)
	for rows.Next() {
		var role string
		if err := rows.Scan(&role); err != nil {
			return objectowner.Transfers{}, fmt.Errorf("read the roles the connection may not give an object to: %w", err)
		}
		answer.Refused = append(answer.Refused, role)
	}
	if err := rows.Err(); err != nil {
		return objectowner.Transfers{}, fmt.Errorf("read the roles the connection may not give an object to: %w", err)
	}
	slices.Sort(answer.Refused)
	return answer, nil
}

// HeldRoles returns the roles role holds privilege on, SET or MEMBER as
// [PostgreSQLWriter.OwnerTransfers] answers it, through the memberships the
// server holds, role itself included, as the server stores their names. It
// answers what role would let a connection give an object to once a plan
// grants role to that connection. A role the server does not hold answers no
// roles rather than an error: the server refuses a GRANT of it as the
// statement runs. PostgreSQL 18 and CockroachDB 26.4 both answer the query.
func (w *PostgreSQLWriter) HeldRoles(ctx context.Context, role, privilege string) ([]string, error) {
	if w.db == nil {
		return nil, fmt.Errorf("no database connection")
	}
	rows, err := w.db.QueryContext(ctx, `SELECT r.rolname FROM pg_catalog.pg_roles g
		JOIN pg_catalog.pg_roles r ON pg_catalog.pg_has_role(g.oid, r.oid, $2::text) WHERE g.rolname = $1::text`, role, privilege)
	if err != nil {
		return nil, fmt.Errorf("read the roles %q holds: %w", role, err)
	}
	defer rows.Close()
	held := make([]string, 0)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("read the roles %q holds: %w", role, err)
		}
		held = append(held, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the roles %q holds: %w", role, err)
	}
	slices.Sort(held)
	return held, nil
}

// Relation returns what the server holds of the object of kind, as ALTER
// spells it, that a statement names as written. For a view or a materialized
// view that is its owner, its schema, and whether role holds CREATE on that
// schema, which ALTER ... OWNER TO requires of the new owner on PostgreSQL and
// on CockroachDB; the server reads the name as it reads it in the statement,
// quotes, folding and search_path included. A routine is read from pg_proc the
// same way, written being its name with its input types in parentheses. A
// publication is not a relation,
// and a table may share its name, so it is read from pg_publication: its
// owner, and no schema. Its name is parsed as the server parses an
// identifier, and cut to the server's identifier length as the server cuts
// it, so a name too long to store still finds the publication it stored. A
// kind of any other object answers nothing, and the server decides as the
// statement runs. The owner is empty where no such object exists.
func (w *PostgreSQLWriter) Relation(ctx context.Context, kind, written, role string) (objectowner.Relation, error) {
	if w.db == nil {
		return objectowner.Relation{}, fmt.Errorf("no database connection")
	}
	var relation objectowner.Relation
	var err error
	switch strings.ToUpper(kind) {
	case descriptor.OwnerKindView, descriptor.OwnerKindMaterializedView:
		err = w.db.QueryRowContext(ctx, `SELECT pg_catalog.pg_get_userbyid(c.relowner), n.nspname,
				pg_catalog.has_schema_privilege($2::text, c.relnamespace, 'CREATE')
			FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE c.oid = to_regclass($1::text)`, written, role,
		).Scan(&relation.Owner, &relation.Schema, &relation.Creates)
	case descriptor.OwnerKindFunction, descriptor.OwnerKindProcedure:
		err = w.db.QueryRowContext(ctx, `SELECT pg_catalog.pg_get_userbyid(p.proowner), n.nspname,
				pg_catalog.has_schema_privilege($2::text, p.pronamespace, 'CREATE')
			FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
			WHERE p.oid = to_regprocedure($1::text)`, written, role,
		).Scan(&relation.Owner, &relation.Schema, &relation.Creates)
	case descriptor.OwnerKindPublication:
		// parse_ident keeps a name of any length, and the cast to name cuts
		// it as the parser cuts an identifier, on a character boundary.
		err = w.db.QueryRowContext(ctx, `SELECT pg_catalog.pg_get_userbyid(p.pubowner) FROM pg_catalog.pg_publication p
			WHERE p.pubname = (SELECT name[1]::name FROM pg_catalog.parse_ident($1::text) AS name WHERE cardinality(name) = 1)`, written,
		).Scan(&relation.Owner)
	default:
		return objectowner.Relation{}, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return objectowner.Relation{}, nil
	}
	if err != nil {
		return objectowner.Relation{}, fmt.Errorf("read the owner of %s: %w", written, err)
	}
	return relation, nil
}
