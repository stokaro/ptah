//go:build integration

package valuerounding_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaApplyRefusesAConversionIntoADomainE2E applies a schema that
// declares a PostgreSQL column of a domain over numeric(8,1) where the column
// holds numeric(8,3) and a row with three digits after the point. The domain's
// values are not read by the name it carries, Oracle's number among them, so
// the apply refuses the conversion as unread and the row keeps its digits.
// Read by the built-in type another dialect gives the name, the conversion was
// one that keeps every value, and the server stored 1234.6.
func TestSchemaApplyRefusesAConversionIntoADomainE2E(t *testing.T) {
	for _, domain := range []string{"mydec", "number"} {
		t.Run(domain, func(t *testing.T) {
			c := qt.New(t)
			target := postgresServer.scratch(c, "CREATE DOMAIN "+domain+" AS numeric(8,1)",
				"CREATE TABLE prices (id int PRIMARY KEY, amount numeric(8,3))", "INSERT INTO prices VALUES (1, 1234.567)")
			desired := "CREATE DOMAIN " + domain + " AS numeric(8,1);\n" +
				"CREATE TABLE prices (id int PRIMARY KEY, amount " + domain + ");\n"

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, `column "amount" of table "public.prices" from numeric(8,3) to public.`+domain+`. One of the two types holds numbers or times`)
			c.Assert(read(c, target, "SELECT amount::text FROM prices"), qt.Equals, "1234.567")
		})
	}
}
