//go:build integration

package valuerounding_test

import (
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// domainServers are the engines whose domains are read by their base type.
var domainServers = []struct {
	name   string
	server server
}{
	{name: "postgres", server: postgresServer},
	{name: "yugabytedb", server: server{engine: dbtarget.YugabyteDB, create: `CREATE DATABASE "%[1]s"`,
		drop: []string{`DROP DATABASE IF EXISTS "%[1]s" WITH (FORCE)`}}},
}

// domainChange is a conversion from or to a domain whose base type the
// database, the declared schema or both declare. held is the database before
// the apply, desired the declared schema; amount goes from numeric(8,3) to a
// type of numeric(8,1), and readType is the type the column has once the change
// is applied.
type domainChange struct {
	name, desired, readType string
	held                    []string
}

// domainChanges are read by the base type of each domain: a domain the
// database holds, one named like a type of another dialect, a domain over a
// domain, one only the declared schema declares, and a column held in a
// domain converted to the base type of another.
var domainChanges = []domainChange{
	{
		name:     "into a domain the database holds",
		held:     []string{"CREATE DOMAIN mydec AS numeric(8,1)", "CREATE TABLE prices (id int PRIMARY KEY, amount numeric(8,3))"},
		desired:  "CREATE DOMAIN mydec AS numeric(8,1);\nCREATE TABLE prices (id int PRIMARY KEY, amount mydec);\n",
		readType: "mydec",
	},
	{
		name:     "into a domain named like Oracle's number",
		held:     []string{"CREATE DOMAIN number AS numeric(8,1)", "CREATE TABLE prices (id int PRIMARY KEY, amount numeric(8,3))"},
		desired:  "CREATE DOMAIN number AS numeric(8,1);\nCREATE TABLE prices (id int PRIMARY KEY, amount number);\n",
		readType: "number",
	},
	{
		name: "into a domain over a domain",
		held: []string{"CREATE DOMAIN narrow AS numeric(8,1)", "CREATE DOMAIN stacked AS narrow",
			"CREATE TABLE prices (id int PRIMARY KEY, amount numeric(8,3))"},
		desired: "CREATE DOMAIN narrow AS numeric(8,1);\nCREATE DOMAIN stacked AS narrow;\n" +
			"CREATE TABLE prices (id int PRIMARY KEY, amount stacked);\n",
		readType: "stacked",
	},
	{
		name:     "into a domain the declared schema creates",
		held:     []string{"CREATE TABLE prices (id int PRIMARY KEY, amount numeric(8,3))"},
		desired:  "CREATE DOMAIN created AS numeric(8,1);\nCREATE TABLE prices (id int PRIMARY KEY, amount created);\n",
		readType: "created",
	},
	{
		name:     "out of a domain the column holds",
		held:     []string{"CREATE DOMAIN wide AS numeric(8,3)", "CREATE TABLE prices (id int PRIMARY KEY, amount wide)"},
		desired:  "CREATE DOMAIN wide AS numeric(8,3);\nCREATE TABLE prices (id int PRIMARY KEY, amount numeric(8,1));\n",
		readType: "numeric",
	},
}

// domainRead is the value and the type of prices.amount.
const domainRead = "SELECT amount::text || '|' || pg_typeof(amount)::text FROM prices"

// TestSchemaApplyReadsAConversionIntoADomainE2E applies each change over a row
// with three digits after the point. The conversion is read as one from
// numeric(8,3) to numeric(8,1), so the apply refuses it after reading the row,
// names the base types, and the row keeps its digits. Read by the domain's name,
// the conversion was refused unread whatever the rows held.
func TestSchemaApplyReadsAConversionIntoADomainE2E(t *testing.T) {
	for _, engine := range domainServers {
		for _, change := range domainChanges {
			t.Run(engine.name+"/"+change.name, func(t *testing.T) {
				c := qt.New(t)
				target := engine.server.scratch(c, append(change.held, "INSERT INTO prices VALUES (1, 1234.567)")...)

				applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, change.desired), "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
				c.Assert(applied.Stderr, qt.Contains, `column "amount" of table "public.prices" from numeric(8,3) to numeric(8,1), `+
					`where 1 row holds a value `+fewerDigits)
				c.Assert(read(c, target, "SELECT amount::text FROM prices"), qt.Equals, "1234.567")
			})
		}
	}
}

// TestSchemaApplyConvertsIntoADomainThatKeepsTheValuesE2E is the control: over
// a row the base type keeps, the same change applies, and the column holds the
// declared type with the value unchanged.
func TestSchemaApplyConvertsIntoADomainThatKeepsTheValuesE2E(t *testing.T) {
	for _, engine := range domainServers {
		for _, change := range domainChanges {
			t.Run(engine.name+"/"+change.name, func(t *testing.T) {
				c := qt.New(t)
				target := engine.server.scratch(c, append(change.held, "INSERT INTO prices VALUES (1, 1234.5)")...)

				applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, change.desired), "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
				c.Assert(read(c, target, domainRead), qt.Equals, "1234.5|"+change.readType)
			})
		}
	}
}

// TestSchemaApplyPlanReadsADomainFromItsStatementsE2E saves each change while
// the row fits, removes the plan's rounding records, and writes a row with
// three digits after the point before applying it. The apply reads the plan's
// own statements, and takes the base type of a domain from the catalog or from
// the plan's CREATE DOMAIN, so it refuses after reading the row and the value
// stays. Without either, the statement converts into a type it reads no values
// of, and the apply refuses whatever the rows hold.
func TestSchemaApplyPlanReadsADomainFromItsStatementsE2E(t *testing.T) {
	for _, engine := range domainServers {
		for _, change := range domainChanges {
			t.Run(engine.name+"/"+change.name, func(t *testing.T) {
				c := qt.New(t)
				target := engine.server.scratch(c, append(change.held, "INSERT INTO prices VALUES (1, 1234.5)")...)
				plan := filepath.Join(c.TempDir(), "domain.plan.json")
				planned := ptah(c, "schema", "plan", "--db-url", target, "--schema-file", schemaFile(c, change.desired),
					"--save", "--output", plan)
				c.Assert(planned.ExitCode, qt.Equals, 0, outcome(planned))
				dropKey(c, plan, "roundings")
				run(c, target, "INSERT INTO prices VALUES (2, 1.234)")

				applied := ptah(c, "schema", "apply", "--db-url", target, "--plan", plan, "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
				c.Assert(applied.Stderr, qt.Contains, `from numeric(8,3) to numeric(8,1), where 1 row holds a value `+fewerDigits)
				c.Assert(read(c, target, "SELECT string_agg(trim_scale(amount)::text, ',' ORDER BY id) FROM prices"), qt.Equals, "1234.5,1.234")
			})
		}
	}
}

// TestSchemaApplyRefusesADomainOutsideTheSchemaE2E declares a column of a
// domain in a schema the declared schema does not hold, over a row the base
// type keeps. The apply reads the database's schema public, so neither side
// declares the domain's base type, and the apply refuses the conversion unread
// and says why; the value and the type stay.
func TestSchemaApplyRefusesADomainOutsideTheSchemaE2E(t *testing.T) {
	for _, engine := range domainServers {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, "CREATE SCHEMA billing", "CREATE DOMAIN billing.amount AS numeric(8,1)",
				"CREATE TABLE prices (id int PRIMARY KEY, amount numeric(8,3))", "INSERT INTO prices VALUES (1, 1234.5)")
			desired := "CREATE TABLE prices (id int PRIMARY KEY, amount billing.amount);\n"

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schemas", "public", "--schema-file", schemaFile(c, desired),
				"--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, `column "amount" of table "public.prices" from numeric(8,3) to billing.amount. `+
				`One of the two types holds numbers or times, and the other has no rule of Ptah's, is text the server `+
				`parses, or is a domain whose base type neither the database nor the declared schema holds`)
			c.Assert(read(c, target, domainRead), qt.Equals, "1234.500|numeric")
		})
	}
}

// TestSchemaApplyRefusesADomainTheSearchPathFindsElsewhereE2E declares a
// column of billing.prices as amt, written without a schema, where public.amt
// is over numeric(8,1) and billing.amt over numeric(12,3), and reads billing
// alone. The session's search path is public, so the server converts into
// public.amt and would store 1234.567 as 1234.6; the read never saw public, so
// the apply refuses the conversion unread, and the value and the type stay.
func TestSchemaApplyRefusesADomainTheSearchPathFindsElsewhereE2E(t *testing.T) {
	for _, engine := range domainServers {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target := engine.server.scratch(c, "CREATE SCHEMA billing", "CREATE DOMAIN public.amt AS numeric(8,1)",
				"CREATE DOMAIN billing.amt AS numeric(12,3)", "CREATE TABLE billing.prices (id int PRIMARY KEY, amount numeric(10,3))",
				"INSERT INTO billing.prices VALUES (1, 1234.567)")
			desired := "CREATE TABLE billing.prices (id int PRIMARY KEY, amount amt);\n"

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schemas", "billing", "--schema-file", schemaFile(c, desired),
				"--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, "refusing a type change from or to a type Ptah reads no values of")
			c.Assert(applied.Stderr, qt.Contains, `from numeric(10,3) to amt`)
			c.Assert(read(c, target, "SELECT amount::text || '|' || pg_typeof(amount)::text FROM billing.prices"), qt.Equals,
				"1234.567|numeric")
		})
	}
}

// TestSchemaApplyRefusesADomainUnreadCockroachDBE2E converts a column into a
// CockroachDB domain over numeric(8,1), over a row that fits. Measured on 26.4,
// CockroachDB takes CREATE DOMAIN and rounds 1234.567 to 1234.6 under the
// domain, but Ptah reads no CockroachDB domain's base type, so the apply
// refuses the conversion unread and the column keeps its type.
func TestSchemaApplyRefusesADomainUnreadCockroachDBE2E(t *testing.T) {
	c := qt.New(t)
	cockroach := server{engine: dbtarget.CockroachDB, create: `CREATE DATABASE "%[1]s"`, drop: []string{`DROP DATABASE IF EXISTS "%[1]s" CASCADE`}}
	target := cockroach.scratch(c, "CREATE DOMAIN mydec AS numeric(8,1)",
		"CREATE TABLE prices (id int PRIMARY KEY, amount numeric(8,3))", "INSERT INTO prices VALUES (1, 1234.5)")
	desired := "CREATE DOMAIN mydec AS numeric(8,1);\nCREATE TABLE prices (id int PRIMARY KEY, amount mydec);\n"

	applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, desired), "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, outcome(applied))
	c.Assert(applied.Stderr, qt.Contains, "refusing a type change from or to a type Ptah reads no values of")
	c.Assert(read(c, target, "SELECT amount::text FROM prices"), qt.Equals, "1234.500")
}
