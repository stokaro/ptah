//go:build integration

package dbschema_test

import (
	"context"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/feature/oratype"
	"ptah.run/internal/dbtarget"
)

// TestOracleNativeTypeDimensionsLive replays datatype spellings from the public
// reader. The server must compile both objects and report the same dimensions
// for each original and copy, including DECIMAL precision and national lengths.
func TestOracleNativeTypeDimensionsLive(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	// Oracle 23: the test needs CREATE DOMAIN, which Oracle 19c and 21 answer with ORA-00901.
	conn, err := dbschema.ConnectToDatabase(ctx, dbtarget.URL(c, dbtarget.Oracle23))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	defer func() {
		for _, statement := range []string{
			"DROP TYPE IF EXISTS ptah_datatype_copy", "DROP TYPE IF EXISTS ptah_datatype_original",
			"DROP DOMAIN IF EXISTS ptah_datatype_number_copy", "DROP DOMAIN IF EXISTS ptah_datatype_number",
			"DROP DOMAIN IF EXISTS ptah_datatype_nchar_copy", "DROP DOMAIN IF EXISTS ptah_datatype_nchar",
		} {
			c.Check(conn.SchemaWriter().ExecuteSQL(context.WithoutCancel(ctx), statement), qt.IsNil)
		}
	}()
	for _, statement := range []string{
		"CREATE DOMAIN ptah_datatype_number AS NUMBER(*,0)",
		"CREATE DOMAIN ptah_datatype_nchar AS NVARCHAR2(10)",
		`CREATE TYPE ptah_datatype_original AS OBJECT (
			d DECIMAL(5,2), neg DECIMAL(5,-2), f FLOAT, sized FLOAT(10),
			v NVARCHAR2(10), text_b VARCHAR2(20))`,
	} {
		c.Assert(conn.SchemaWriter().ExecuteSQL(ctx, statement), qt.IsNil, qt.Commentf("%s", statement))
	}
	original, err := conn.Reader().ReadSchemaContext(ctx)
	c.Assert(err, qt.IsNil)
	fields := oracleDatatypeFields(c, original, "PTAH_DATATYPE_ORIGINAL")
	c.Assert(fields, qt.DeepEquals, []oratype.Attribute{
		{Name: "D", Type: "DECIMAL(5,2)"}, {Name: "NEG", Type: "DECIMAL(5,-2)"},
		{Name: "F", Type: "FLOAT"}, {Name: "SIZED", Type: "FLOAT(10)"},
		{Name: "V", Type: "NVARCHAR2(10)"}, {Name: "TEXT_B", Type: "VARCHAR2(20)"},
	})
	parts := make([]string, len(fields))
	for i, field := range fields {
		parts[i] = field.Name + " " + field.Type
	}
	c.Assert(conn.SchemaWriter().ExecuteSQL(ctx,
		"CREATE TYPE ptah_datatype_copy AS OBJECT ("+strings.Join(parts, ", ")+")",
	), qt.IsNil)
	for _, test := range []struct{ name, want string }{
		{"PTAH_DATATYPE_NUMBER", "NUMBER(*,0)"}, {"PTAH_DATATYPE_NCHAR", "NVARCHAR2(10)"},
	} {
		base := oracleDatatypeDomain(c, original, test.name)
		c.Assert(base, qt.Equals, test.want)
		c.Assert(conn.SchemaWriter().ExecuteSQL(ctx, "CREATE DOMAIN "+test.name+"_COPY AS "+base), qt.IsNil)
	}
	replayed, err := conn.Reader().ReadSchemaContext(ctx)
	c.Assert(err, qt.IsNil)
	c.Assert(oracleDatatypeFields(c, replayed, "PTAH_DATATYPE_COPY"), qt.DeepEquals, fields)
	for _, name := range []string{"PTAH_DATATYPE_NUMBER", "PTAH_DATATYPE_NCHAR"} {
		c.Assert(oracleDatatypeDomain(c, replayed, name+"_COPY"), qt.Equals, oracleDatatypeDomain(c, original, name))
	}
	var valid int
	c.Assert(conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM user_objects
		WHERE object_name IN ('PTAH_DATATYPE_ORIGINAL', 'PTAH_DATATYPE_COPY')
		AND object_type = 'TYPE' AND status = 'VALID'`).Scan(&valid), qt.IsNil)
	c.Assert(valid, qt.Equals, 2)
}

func oracleDatatypeFields(c *qt.C, schema *catalog.Database, name string) []oratype.Attribute {
	c.Helper()
	object, found, err := schema.FeatureObjects.Get(oratype.Ref(oratype.ObjectTypeKind, "", name))
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue, qt.Commentf("object type %s is present", name))
	return object.Value.(*oratype.ObservedObjectType).Attributes
}

func oracleDatatypeDomain(c *qt.C, schema *catalog.Database, name string) string {
	c.Helper()
	object, found, err := schema.FeatureObjects.Get(oratype.Ref(oratype.DomainKind, "", name))
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue, qt.Commentf("domain %s is present", name))
	return object.Value.(*oratype.ObservedDomain).BaseType
}

func TestOracleRoutineSourceTypesLive(t *testing.T) {
	c := qt.New(t)
	ctx := t.Context()
	conn, err := dbschema.ConnectToDatabase(ctx, dbtarget.URL(t, dbtarget.Oracle23))
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	defer func() {
		for _, statement := range []string{"DROP PROCEDURE IF EXISTS ptah_arg_aliases", "DROP TABLE IF EXISTS ptah_arg_source"} {
			c.Check(conn.SchemaWriter().ExecuteSQL(context.WithoutCancel(ctx), statement), qt.IsNil)
		}
	}()
	for _, statement := range []string{
		"CREATE TABLE ptah_arg_source (id RAW(16) PRIMARY KEY, v RAW(32) UNIQUE)",
		"CREATE PROCEDURE ptah_arg_aliases(p IN OUT NOCOPY VARCHAR2, q INTEGER, v ptah_arg_source.v%TYPE, n PLS_INTEGER) AS BEGIN NULL; END;",
	} {
		c.Assert(conn.SchemaWriter().ExecuteSQL(ctx, statement), qt.IsNil)
	}
	live, err := conn.Reader().ReadSchemaContext(ctx)
	c.Assert(err, qt.IsNil)
	arguments := make(map[string]string)
	for _, f := range live.Functions {
		arguments[strings.ToUpper(f.Name)] = strings.ToLower(f.Parameters)
	}
	c.Assert(arguments["PTAH_ARG_ALIASES"], qt.Contains, "p in out nocopy varchar2")
	c.Assert(arguments["PTAH_ARG_ALIASES"], qt.Contains, "q in integer")
	c.Assert(arguments["PTAH_ARG_ALIASES"], qt.Contains, "v in ptah_arg_source.v%type")
	c.Assert(arguments["PTAH_ARG_ALIASES"], qt.Contains, "n in pls_integer")
}
