//go:build integration

package dbschema_test

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

const (
	sqlServerCICollation             = "SQL_Latin1_General_CP1_CI_AS"
	sqlServerCSCollation             = "SQL_Latin1_General_CP1_CS_AS"
	sqlServerTurkishCollation        = "Turkish_100_CI_AS"
	sqlServerAccentCollation         = "Latin1_General_100_CI_AI"
	sqlServerGreekCollation          = "Greek_100_CI_AS"
	sqlServerJapaneseCollation       = "Japanese_XJIS_140_CI_AS"
	sqlServerCollationAllowlistRegex = `^(SQL_Latin1_General_CP1_(CI|CS)_AS|Turkish_100_CI_AS|Latin1_General_100_CI_AI|Greek_100_CI_AS|Japanese_XJIS_140_CI_AS)$`
)

// Each collation has one database. String comparisons use the same catalog
// as the round trips, and each round trip starts with a fresh users table.
func TestSQLServerLiveIdentifierSemantics_CatalogEquivalenceMatrix(t *testing.T) {
	pairs := []identifierPair{
		{
			name:      "Turkish dotless I",
			collation: sqlServerTurkishCollation,
			left:      "I",
			right:     "\u0131",
		},
		{
			name:      "accent insensitive Latin",
			collation: sqlServerAccentCollation,
			left:      "resume",
			right:     "r\u00e9sum\u00e9",
		},
		{
			name:      "Greek sigma",
			collation: sqlServerGreekCollation,
			left:      "\u03a3",
			right:     "\u03c2",
		},
		{
			name:      "Japanese kana",
			collation: sqlServerJapaneseCollation,
			left:      "\u304b",
			right:     "\u30ab",
		},
		{
			name:      "Japanese width",
			collation: sqlServerJapaneseCollation,
			left:      "\u30ab",
			right:     "\uff76",
		},
		{
			name:      "bound hostile identifier text",
			collation: sqlServerCICollation,
			left:      "name]'; DROP DATABASE master;--",
			right:     "NAME]'; DROP DATABASE MASTER;--",
		},
		{name: "Turkish distinct pair", collation: sqlServerTurkishCollation, left: "I", right: "i", distinct: true},
	}
	for _, collation := range []string{sqlServerCICollation, sqlServerCSCollation, sqlServerTurkishCollation, sqlServerAccentCollation, sqlServerGreekCollation, sqlServerJapaneseCollation} {
		t.Run(collation, func(t *testing.T) {
			c := qt.New(t)
			dbURL := provisionSQLServerCollationDatabase(c, collation)
			conn := connectSQLServerCollationDatabase(c, dbURL)
			for _, pair := range pairsForCollation(pairs, collation) {
				t.Run(pair.name, func(t *testing.T) {
					c := qt.New(t)
					semantics, err := conn.ResolveIdentifierSemantics(c.Context(), []string{pair.left, pair.right})
					c.Assert(err, qt.IsNil)
					c.Assert(semantics.CatalogCollation, qt.Equals, collation)
					c.Assert(semantics.IndexIdentityKey(pair.left) != semantics.IndexIdentityKey(pair.right), qt.Equals, pair.distinct)
				})
			}
			for _, row := range indexRoundTrips(collation) {
				t.Run(row.name, func(t *testing.T) {
					c := qt.New(t)
					ctx := t.Context()
					conn := connectSQLServerCollationDatabase(c, withSQLServerDefaultSchema(t, dbURL, row.schema))
					info := conn.Info()
					c.Assert(info.IdentifierSemantics.IndexNames, qt.Equals, identifier.ComparisonCatalogResolved)
					c.Assert(info.IdentifierSemantics.CatalogCollation, qt.Equals, collation)
					c.Assert(info.IdentifierSemantics.ResolvedNames, qt.HasLen, 0)
					c.Assert(info.Schema, qt.Equals, row.schema)
					c.Assert(info.IdentifierSemantics.DefaultSchema, qt.Equals, row.schema)
					for _, statement := range append([]string{"DROP TABLE IF EXISTS [dbo].[users]", "CREATE TABLE [dbo].[users] ([id] int NOT NULL, [email] nvarchar(320) NOT NULL, [status] int NOT NULL)"}, row.initial...) {
						_, err := conn.ExecContext(ctx, statement)
						c.Assert(err, qt.IsNil)
					}
					current, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{"dbo"})
					c.Assert(err, qt.IsNil)
					c.Assert(current.Indexes, qt.HasLen, len(row.initial))
					for _, index := range current.Indexes {
						c.Assert(index.Parts, qt.DeepEquals, row.beforeParts)
						c.Assert(index.Condition, qt.Equals, row.beforeFilter)
					}
					target := &schemamodel.Database{Indexes: row.target}
					runtime := must.Must(builtin.New())
					diff, err := schemadiff.CompareWithDatabase(ctx, conn, target, indexOnlySchema(current), nil, runtime)
					c.Assert(err, qt.IsNil)
					c.Assert(diff.IndexAdditions(), qt.DeepEquals, []difftypes.IndexRef{{Name: row.add, TableName: "dbo.users"}})
					c.Assert(diff.IndexRemovals(), qt.HasLen, len(row.drop))
					for i, removed := range diff.IndexRemovals() {
						c.Assert(removed, qt.DeepEquals, difftypes.IndexRef{Name: row.drop[i], TableName: "dbo.users"})
					}
					statements, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(ctx, runtime, diff, info.Dialect, planext.Options{Capabilities: info.Capabilities})
					c.Assert(err, qt.IsNil)
					c.Assert(statements, qt.HasLen, len(row.contains))
					for i, statement := range statements {
						c.Assert(statement, qt.Contains, row.contains[i])
						_, err = conn.ExecContext(ctx, statement)
						c.Assert(err, qt.IsNil, qt.Commentf("statement failed: %s", statement))
					}
					actual, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, []string{"dbo"})
					c.Assert(err, qt.IsNil)
					c.Assert(actual.Indexes, qt.HasLen, len(row.target))
					for _, index := range actual.Indexes {
						c.Assert(index.Parts, qt.DeepEquals, row.afterParts[index.Name])
						c.Assert(index.Condition, qt.Equals, row.afterFilter)
					}
					finalDiff, err := schemadiff.CompareWithDatabase(ctx, conn, target, indexOnlySchema(actual), nil, runtime)
					c.Assert(err, qt.IsNil)
					c.Assert(finalDiff.HasChanges(), qt.IsFalse)
				})
			}
		})
	}
}

type identifierPair struct {
	name, collation, left, right string
	distinct                     bool
}

func pairsForCollation(pairs []identifierPair, collation string) []identifierPair {
	return slices.DeleteFunc(slices.Clone(pairs), func(p identifierPair) bool { return p.collation != collation })
}

type indexRoundTrip struct {
	name, schema, add         string
	initial, drop, contains   []string
	target                    []schemamodel.Index
	beforeParts               []catalog.IndexPart
	afterParts                map[string][]catalog.IndexPart
	beforeFilter, afterFilter string
}

func indexRoundTrips(collation string) []indexRoundTrip {
	email := []catalog.IndexPart{{Name: "email"}}
	status := []catalog.IndexPart{{Name: "status"}}
	create := []string{"CREATE INDEX [idx_email] ON [dbo].[users] ([email])"}
	switch collation {
	case sqlServerCSCollation:
		return []indexRoundTrip{{
			name: "CaseSensitiveVariantsCoexist", schema: "dbo", initial: create, add: "IDX_Email", contains: []string{"CREATE INDEX"},
			target:      []schemamodel.Index{{Name: "idx_email", TableName: "dbo.users", Fields: []string{"email"}}, {Name: "IDX_Email", TableName: "dbo.users", Fields: []string{"status"}}},
			beforeParts: email, afterParts: map[string][]catalog.IndexPart{"idx_email": email, "IDX_Email": status},
		}}
	case sqlServerCICollation:
		return []indexRoundTrip{
			{
				name: "CaseInsensitiveCaseOnlyRename", schema: "audit", initial: create, add: "IDX_Email", drop: []string{"idx_email"}, contains: []string{"DROP INDEX", "CREATE INDEX"},
				target:      []schemamodel.Index{{Name: "IDX_Email", TableName: "dbo.users", Fields: []string{"email"}}},
				beforeParts: email, afterParts: map[string][]catalog.IndexPart{"IDX_Email": email},
			}, {
				name: "CaseInsensitiveDefinitionReplacement", schema: "dbo", initial: []string{"CREATE INDEX [idx_users_lookup] ON [dbo].[users] ([email])"}, add: "idx_users_lookup", drop: []string{"idx_users_lookup"}, contains: []string{"DROP INDEX", "CREATE INDEX"},
				target:      []schemamodel.Index{{Name: "idx_users_lookup", TableName: "dbo.users", Fields: []string{"status"}}},
				beforeParts: email, afterParts: map[string][]catalog.IndexPart{"idx_users_lookup": status},
			}, {
				name: "IndexPartDirectionReplacement", schema: "dbo", initial: []string{"CREATE INDEX [idx_users_lookup] ON [dbo].[users] ([email] ASC,[status] ASC)"}, add: "idx_users_lookup", drop: []string{"idx_users_lookup"}, contains: []string{"DROP INDEX", "([email] DESC, [status])"},
				target:      []schemamodel.Index{{Name: "idx_users_lookup", TableName: "dbo.users", Fields: []string{"email", "status"}, Parts: []schemamodel.IndexPart{{Name: "email", Desc: true}, {Name: "status"}}}},
				beforeParts: []catalog.IndexPart{{Name: "email"}, {Name: "status"}}, afterParts: map[string][]catalog.IndexPart{"idx_users_lookup": {{Name: "email", Desc: true}, {Name: "status"}}},
			}, {
				name: "FilteredIndexReplacement", schema: "dbo", initial: []string{"CREATE INDEX [idx_active_users] ON [dbo].[users] ([status]) WHERE ([status]=(1))"}, add: "idx_active_users", drop: []string{"idx_active_users"}, contains: []string{"DROP INDEX", "WHERE ([status]=(2))"},
				target:      []schemamodel.Index{{Name: "idx_active_users", TableName: "dbo.users", Fields: []string{"status"}, Condition: "([status]=(2))"}},
				beforeParts: status, afterParts: map[string][]catalog.IndexPart{"idx_active_users": status}, beforeFilter: "([status]=(1))", afterFilter: "([status]=(2))",
			}, {
				name: "FilteredIndexCreateRoundTrip", schema: "dbo", add: "idx_active_users", contains: []string{"WHERE status = 1"},
				target:     []schemamodel.Index{{Name: "idx_active_users", TableName: "dbo.users", Fields: []string{"status"}, Condition: "status = 1"}},
				afterParts: map[string][]catalog.IndexPart{"idx_active_users": status}, afterFilter: "([status]=(1))",
			},
		}
	default:
		return nil
	}
}

func TestSQLServerLiveIdentifierSemantics_OversizedIdentifier_FailurePath(t *testing.T) {
	c := qt.New(t)
	conn := connectSQLServerCollationDatabase(c, dbtarget.URL(t, dbtarget.SQLServer))

	_, err := conn.ResolveIdentifierSemantics(
		t.Context(),
		[]string{strings.Repeat("x", 129)},
	)

	c.Assert(
		err,
		qt.ErrorMatches,
		`resolve SQL Server identifier semantics: identifier "x+" exceeds 128 characters`,
	)
}

func provisionSQLServerCollationDatabase(c *qt.C, collation string) string {
	c.Helper()
	adminURL := dbtarget.URL(c, dbtarget.SQLServer)
	c.Assert(
		collation,
		qt.Matches,
		sqlServerCollationAllowlistRegex,
	)

	databaseName := fmt.Sprintf("ptah_777_%d", time.Now().UnixNano())
	admin, err := dbschema.ConnectToDatabase(c.Context(), adminURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(admin)
	_, err = admin.ExecContext(
		c.Context(),
		"CREATE DATABASE "+quoteSQLServerIdentifier(databaseName)+" COLLATE "+collation,
	)
	c.Assert(err, qt.IsNil)

	c.Cleanup(func() {
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancelCleanup()
		cleanup, cleanupErr := dbschema.ConnectToDatabase(cleanupCtx, adminURL)
		c.Assert(
			cleanupErr,
			qt.IsNil,
			qt.Commentf("connect for SQL Server database cleanup"),
		)
		defer dbschema.CloseAndWarn(cleanup)
		_, cleanupErr = cleanup.ExecContext(
			cleanupCtx,
			"ALTER DATABASE "+quoteSQLServerIdentifier(databaseName)+
				" SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE "+
				quoteSQLServerIdentifier(databaseName),
		)
		c.Assert(
			cleanupErr,
			qt.IsNil,
			qt.Commentf("drop SQL Server test database %s", databaseName),
		)
	})

	parsed, err := url.Parse(adminURL)
	c.Assert(err, qt.IsNil)
	query := parsed.Query()
	query.Set("database", databaseName)
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func connectSQLServerCollationDatabase(
	c *qt.C,
	dbURL string,
) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() {
		dbschema.CloseAndWarn(conn)
	})
	return conn
}

func indexOnlySchema(schema *catalog.Database) *catalog.Database {
	return &catalog.Database{Indexes: schema.Indexes}
}

func withSQLServerDefaultSchema(t *testing.T, dbURL, schema string) string {
	t.Helper()
	c := qt.New(t)
	parsed, err := url.Parse(dbURL)
	c.Assert(err, qt.IsNil)
	query := parsed.Query()
	query.Set("schema", schema)
	parsed.RawQuery = query.Encode()
	return parsed.String()
}
