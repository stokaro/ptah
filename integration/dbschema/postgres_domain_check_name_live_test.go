//go:build integration

package dbschema_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/convert/dbschematogo"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/planner"
)

// TestPostgresLiveDomainCheckNameConverges measures the name a declaration
// gives a domain's CHECK against the name the server stores: the creation
// keeps it, a declaration under the same name compares as unchanged, another
// name is a difference whose plan renames the constraint, and the comparison
// is empty afterwards. Only the server can say which name it stored.
func TestPostgresLiveDomainCheckNameConverges(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	c := qt.New(t)
	ctx := t.Context()

	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	schemaName := fmt.Sprintf("ptah_domname_%d", time.Now().UnixNano())
	_, err = conn.ExecContext(ctx, `CREATE SCHEMA "`+schemaName+`"`)
	c.Assert(err, qt.IsNil)
	defer func() {
		_, _ = conn.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS "`+schemaName+`" CASCADE`)
	}()

	declared := func(name string) *schemamodel.Database {
		return &schemamodel.Database{
			FeatureObjects: userTypeObjects(c, pgtype.DomainKind, schemaName, "grade",
				&pgtype.DesiredDomain{BaseType: "integer", Checks: []pgtype.DomainCheck{{Name: name, Expression: "VALUE > 0"}}}),
		}
	}
	storedNames := func() []string { return domainCheckNames(c, conn, schemaName) }

	statements, err := builtin.GetOrderedCreateStatements(declared("positive"), platform.Postgres)
	c.Assert(err, qt.IsNil)
	for _, statement := range statements {
		_, execErr := conn.ExecContext(ctx, statement)
		c.Assert(execErr, qt.IsNil, qt.Commentf("statement:\n%s", statement))
	}
	c.Assert(storedNames(), qt.DeepEquals, []string{"positive"})

	unchanged := compareLiveDomains(c, ctx, conn, declared("positive"), schemaName)
	c.Assert(userTypeChanges(unchanged.FeatureChanges, pgtype.DomainKind), qt.HasLen, 0)

	renamed := compareLiveDomains(c, ctx, conn, declared("above_zero"), schemaName)
	changes := userTypeChanges(renamed.FeatureChanges, pgtype.DomainKind)
	c.Assert(changes, qt.HasLen, 1)
	change, ok := changes[0].Value.(*pgtype.DomainChange)
	c.Assert(ok, qt.IsTrue, qt.Commentf("change is %T", changes[0].Value))
	c.Assert(change.Differs, qt.DeepEquals, []string{pgtype.DiffCheck})

	planStatements, err := planner.GenerateSchemaDiffSQLStatements(context.Background(), must.Must(builtin.New()), renamed, platform.Postgres)
	c.Assert(err, qt.IsNil)
	for _, statement := range planStatements {
		_, execErr := conn.ExecContext(ctx, statement)
		c.Assert(execErr, qt.IsNil, qt.Commentf("statement:\n%s", statement))
	}
	c.Assert(storedNames(), qt.DeepEquals, []string{"above_zero"})

	converged := compareLiveDomains(c, ctx, conn, declared("above_zero"), schemaName)
	c.Assert(userTypeChanges(converged.FeatureChanges, pgtype.DomainKind), qt.HasLen, 0)
}

// TestPostgresLiveDomainCheckNameSurvivesTheCatalogRoundTrip reads a domain
// whose CHECK carries a name, converts the read back into a declaration as a
// down migration does, and creates the domain again from that declaration on
// an empty schema. The server stores the CHECK under the name it had; a
// declaration that left the name out would have it store grade_check.
func TestPostgresLiveDomainCheckNameSurvivesTheCatalogRoundTrip(t *testing.T) {
	dbURL := dbtarget.URL(t, dbtarget.PostgreSQL)
	c := qt.New(t)
	ctx := t.Context()

	conn, err := dbschema.ConnectToDatabase(ctx, dbURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)

	schemaName := fmt.Sprintf("ptah_domtrip_%d", time.Now().UnixNano())
	defer func() {
		_, _ = conn.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS "`+schemaName+`" CASCADE`)
	}()
	_, err = conn.ExecContext(ctx, `CREATE SCHEMA "`+schemaName+`"; CREATE DOMAIN "`+schemaName+`".grade AS integer CONSTRAINT positive CHECK (VALUE > 0)`)
	c.Assert(err, qt.IsNil)

	read, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{schemaName})
	c.Assert(err, qt.IsNil)
	described, err := dbschematogo.ConvertDBSchemaToGoSchema(ctx, read, platform.Postgres, must.Must(builtin.New()))
	c.Assert(err, qt.IsNil)
	statements, err := builtin.GetOrderedCreateStatements(described, platform.Postgres)
	c.Assert(err, qt.IsNil)

	_, err = conn.ExecContext(ctx, `DROP DOMAIN "`+schemaName+`".grade`)
	c.Assert(err, qt.IsNil)
	for _, statement := range statements {
		_, execErr := conn.ExecContext(ctx, statement)
		c.Assert(execErr, qt.IsNil, qt.Commentf("statement:\n%s", statement))
	}
	c.Assert(domainCheckNames(c, conn, schemaName), qt.DeepEquals, []string{"positive"})
}

// domainCheckNames reads the names the server stores for the CHECK
// constraints of the domain grade in schema, sorted.
func domainCheckNames(c *qt.C, conn *dbschema.DatabaseConnection, schema string) []string {
	c.Helper()
	rows, err := conn.QueryContext(c.Context(), `SELECT c.conname FROM pg_constraint c JOIN pg_type t ON t.oid = c.contypid
		JOIN pg_namespace n ON n.oid = t.typnamespace WHERE n.nspname = $1 AND t.typname = 'grade' AND c.contype = 'c' ORDER BY 1`, schema)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return names
}
