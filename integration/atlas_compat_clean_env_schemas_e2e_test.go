//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/envbool/envbooltest"
	"ptah.run/internal/schemaclean"
)

// cleanEnvTables lists the tables of the schemas an env-schemas fixture seeds,
// read back from the catalog.
func cleanEnvTables(c *qt.C, databaseURL string) string {
	c.Helper()
	db, err := sql.Open("pgx", databaseURL)
	c.Assert(err, qt.IsNil)
	defer db.Close()
	var tables string
	err = db.QueryRowContext(c.Context(), `
		SELECT COALESCE(string_agg(table_schema || '.' || table_name, ',' ORDER BY table_schema, table_name), '')
		FROM information_schema.tables
		WHERE table_schema IN ('one', 'two', 'public')`).Scan(&tables)
	c.Assert(err, qt.IsNil)
	return tables
}

// cleanEnvSearchPath returns databaseURL limited to schema, or databaseURL itself
// for an empty schema.
func cleanEnvSearchPath(c *qt.C, databaseURL, schema string) string {
	c.Helper()
	parsed, err := url.Parse(databaseURL)
	c.Assert(err, qt.IsNil)
	query := parsed.Query()
	if schema != "" {
		query.Set("search_path", schema)
	}
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

// runCompatClean runs `schema clean` over the env "local" of configPath.
func runCompatClean(policy atlascompatpolicy.Policy, configPath string) (string, error) {
	return runCompatVerbWithPolicy(policy,
		"schema", "clean", "-c", "file://"+configPath, "--env", "local", "--auto-approve")
}

// TestCompatSchemaCleanRefusesASchemaOutsideTheEnvListE2E refuses a cleanup of
// the schema the URL selects when the env's `schemas` leaves it out, and drops
// nothing (stokaro/ptah#8403). The URL names no search_path, so the cleanup
// drops the objects of public.
func TestCompatSchemaCleanRefusesASchemaOutsideTheEnvListE2E(t *testing.T) {
	adminURL := dbtarget.URL(t, dbtarget.PostgreSQL)

	tests := []struct {
		name   string
		policy atlascompatpolicy.Policy
	}{
		{name: "the full surface", policy: atlascompatpolicy.Full()},
		{name: "strict mode", policy: atlascompatpolicy.StrictCE()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			envbooltest.Unset(projectconfig.IgnoreEnvSchemasEnvVar)(t)
			sourceURL := newAtlasCompatEnvSchemasDatabase(c, adminURL)
			configPath := writeAtlasCompatEnvSchemasConfig(c, sourceURL, `schemas = ["one"]`)

			out, err := runCompatClean(test.policy, configPath)

			c.Assert(err, qt.ErrorMatches, `.*env "local": schemas lists "one", but schema clean of this URL drops the `+
				`objects of schema "public", which the list leaves out, so nothing was dropped\. .*search_path=one.*`,
				qt.Commentf("%s", out))
			c.Assert(cleanEnvTables(c, sourceURL), qt.Equals, "one.alpha,public.pubtbl,two.beta")
		})
	}
}

// TestCompatSchemaCleanDropsOnlyTheListedSchemaE2E cleans the one schema the
// URL selects when the env lists it, and says which listed schema it left.
func TestCompatSchemaCleanDropsOnlyTheListedSchemaE2E(t *testing.T) {
	adminURL := dbtarget.URL(t, dbtarget.PostgreSQL)

	tests := []struct {
		name       string
		searchPath string
		attribute  string
		wantTables string
		wantOutput string
	}{
		{
			name:       "the URL selects the listed schema",
			searchPath: "one",
			attribute:  `schemas = ["one"]`,
			wantTables: "public.pubtbl,two.beta",
			wantOutput: "Schema clean completed successfully.",
		},
		{
			name:       "the list names more than the URL selects",
			searchPath: "",
			attribute:  `schemas = ["public", "one"]`,
			wantTables: "one.alpha,two.beta",
			wantOutput: `also lists "one", which is left unchanged.`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			envbooltest.Unset(projectconfig.IgnoreEnvSchemasEnvVar)(t)
			sourceURL := newAtlasCompatEnvSchemasDatabase(c, adminURL)
			configPath := writeAtlasCompatEnvSchemasConfig(c, cleanEnvSearchPath(c, sourceURL, test.searchPath), test.attribute)

			out, err := runCompatClean(atlascompatpolicy.Full(), configPath)

			c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
			c.Assert(out, qt.Contains, test.wantOutput)
			c.Assert(cleanEnvTables(c, sourceURL), qt.Equals, test.wantTables)
		})
	}
}

// cleanEnvSchemasAttribute spells `schemas` naming the databases of names.
func cleanEnvSchemasAttribute(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = strconv.Quote(name)
	}
	return "schemas = [" + strings.Join(quoted, ", ") + "]"
}

// pickDatabases returns the databases of server that indexes name.
func pickDatabases(server mysqlServer, indexes []int) []string {
	all := []string{server.first, server.second}
	picked := make([]string, len(indexes))
	for i, index := range indexes {
		picked[i] = all[index]
	}
	return picked
}

// TestCompatSchemaCleanDropsTheListedDatabasesOfAMySQLServerE2E cleans a whole
// server for real through an account that sees two databases, the second
// holding a foreign key into the first. The env's list limits the cleanup to the
// databases it names; the other one stays (stokaro/ptah#8403).
func TestCompatSchemaCleanDropsTheListedDatabasesOfAMySQLServerE2E(t *testing.T) {
	for _, engine := range mysqlServerEngines {
		tests := []struct {
			name       string
			listed     []int
			wantExists []bool
		}{
			{name: "the database that references the other", listed: []int{1}, wantExists: []bool{true, false}},
			{name: "both databases", listed: []int{0, 1}, wantExists: []bool{false, false}},
		}
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				envbooltest.Unset(projectconfig.IgnoreEnvSchemasEnvVar)(t)
				c.Setenv(schemaclean.AllowServerCleanEnvVar, "1")
				server := newMySQLAccountServer(c, engine.admin)
				configPath := writeAtlasCompatEnvSchemasConfig(c, server.url,
					cleanEnvSchemasAttribute(pickDatabases(server.mysqlServer, test.listed)))

				out, err := runCompatClean(atlascompatpolicy.Full(), configPath)

				c.Assert(err, qt.IsNil, qt.Commentf("%s", out))
				c.Assert([]bool{
					databaseCollation(c, server.scratch, server.first) != "",
					databaseCollation(c, server.scratch, server.second) != "",
				}, qt.DeepEquals, test.wantExists, qt.Commentf("%s", out))
			})
		}
	}
}

// TestCompatSchemaCleanRefusesAMySQLDatabaseOutsideTheEnvListE2E refuses a
// cleanup of a database URL whose database the list leaves out, and a whole
// server cleanup that would have to drop a foreign key of an unlisted database.
// Each run is real and drops nothing. The account sees the two databases alone,
// so a refusal that stopped working cannot reach another test's database.
func TestCompatSchemaCleanRefusesAMySQLDatabaseOutsideTheEnvListE2E(t *testing.T) {
	for _, engine := range mysqlServerEngines {
		tests := []struct {
			name string
			// database is the database the URL names: "first", or "" for the
			// whole server.
			database string
			listed   []int
			// wantErr is formatted with the two database names.
			wantErr string
		}{
			{
				name:     "a database URL outside the list",
				database: "first",
				listed:   []int{1},
				wantErr:  `.*schemas lists "%[2]s", but schema clean of this URL drops the objects of schema "%[1]s".*`,
			},
			{
				name:    "a foreign key of an unlisted database into a listed one",
				listed:  []int{0},
				wantErr: `.*holds a foreign key into a listed one, so nothing was dropped: "x_t" of table "%[2]s\.x" references database "%[1]s".*`,
			},
		}
		for _, test := range tests {
			t.Run(engine.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				envbooltest.Unset(projectconfig.IgnoreEnvSchemasEnvVar)(t)
				c.Setenv(schemaclean.AllowServerCleanEnvVar, "1")
				server := newMySQLAccountServer(c, engine.admin)
				names := map[string]string{"": "", "first": server.first}
				targetURL, err := atlasurl.WithDatabaseName(server.url, names[test.database])
				c.Assert(err, qt.IsNil)
				configPath := writeAtlasCompatEnvSchemasConfig(c, targetURL,
					cleanEnvSchemasAttribute(pickDatabases(server.mysqlServer, test.listed)))

				out, runErr := runCompatClean(atlascompatpolicy.Full(), configPath)

				c.Assert(runErr, qt.ErrorMatches, fmt.Sprintf(test.wantErr, server.first, server.second), qt.Commentf("%s", out))
				c.Assert(server.scratch.tablesOf(c, server.first), qt.Equals, "t")
				c.Assert(server.scratch.tablesOf(c, server.second), qt.Equals, "u,x,y")
			})
		}
	}
}
