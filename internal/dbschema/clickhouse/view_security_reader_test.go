package clickhouse_test

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/readscope"
)

// securedViewsQuery answers a database that holds one plain view and one
// materialized view, each with clause where the server stores it. The account
// of the connection is ptah_user.
func securedViewsQuery(clause string) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		if strings.Contains(query, "SELECT currentUser()") {
			return dbtest.QueryResult{Columns: []string{"currentUser()"}, Rows: [][]driver.Value{{"ptah_user"}}}, nil
		}
		result, err := clickHouseViewReaderQuery(query, args)
		if err == nil && strings.Contains(query, "engine = 'View'") {
			result.Rows[0][3] = "CREATE VIEW analytics.active_users (`id` UInt64, `name` String) " + clause + "AS SELECT id, name FROM analytics.users WHERE active = true"
		}
		materialized := strings.Contains(query, "engine = 'MaterializedView'") && !strings.Contains(query, "engine_full, partition_key") &&
			!strings.Contains(query, "show_table_uuid_in_table_create_query_if_not_nil")
		if err == nil && materialized {
			result.Rows[0][3] = "CREATE MATERIALIZED VIEW analytics.user_counts (`c` UInt64) ENGINE = MergeTree ORDER BY tuple() " +
				clause + "AS SELECT count() AS c FROM analytics.users"
		}
		return result, err
	}
}

func observedSecurity(mode, definer string, own bool) *chschema.ObservedViewSecurity {
	return &chschema.ObservedViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: mode, Definer: definer}, OwnAccount: own}
}

// The name of the connection's account is a fact about a database somebody
// else made, and says nothing about the source of a database the run built.
func TestReadSchemaReadsTheViewSecurity(t *testing.T) {
	tests := []struct {
		name, clause string
		ctx          func(context.Context) context.Context
		want         *chschema.ObservedViewSecurity
	}{
		{"a definer", "DEFINER = bob SQL SECURITY DEFINER ", context.WithoutCancel, observedSecurity(chschema.SecurityDefiner, "bob", false)},
		{"no account", "SQL SECURITY NONE ", context.WithoutCancel, observedSecurity(chschema.SecurityNone, "", false)},
		{"the account of the read", "DEFINER = ptah_user SQL SECURITY DEFINER ", context.WithoutCancel, observedSecurity(chschema.SecurityDefiner, "ptah_user", false)},
		{"the account of the replay", "DEFINER = ptah_user SQL SECURITY DEFINER ", readscope.Built, observedSecurity(chschema.SecurityDefiner, "ptah_user", true)},
		{"another account in a replay", "DEFINER = bob SQL SECURITY DEFINER ", readscope.Built, observedSecurity(chschema.SecurityDefiner, "bob", false)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, securedViewsQuery(test.clause))

			schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(test.ctx(t.Context()))

			c.Assert(err, qt.IsNil)
			c.Assert(schema.Views, qt.HasLen, 1)
			c.Assert(schema.MatViews, qt.HasLen, 1)
			for _, facets := range []schemaext.Facets{schema.Views[0].Facets, schema.MatViews[0].Facets} {
				got, _, err := schemaext.FacetAs[*chschema.ObservedViewSecurity](facets, chschema.ViewSecurityKind)
				c.Assert(err, qt.IsNil)
				c.Assert(got, qt.DeepEquals, test.want)
				c.Assert(facets.TargetScope(chschema.ViewSecurityKind), qt.DeepEquals, []string{"clickhouse"})
			}
		})
	}
}

// A clause the read does not know is recorded on the view, with what it says.
// Read as no clause, the next replacement of the view creates it with other
// rights.
func TestReadSchemaRecordsAnUndescribedViewSecurity(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, securedViewsQuery("SQL SECURITY OWNER "))

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(schema.Views[0].Facets.Kinds(), qt.DeepEquals, []schemaext.Kind{chschema.ViewStorageKind})
	c.Assert(schema.MatViews[0].Facets.IsZero(), qt.IsTrue)
	identities := objectidentity.NewBuilder(identifier.ForDialect("clickhouse"))
	for _, subject := range []objectidentity.ID{
		identities.SchemaScopedParts(objectidentity.KindView, "", "active_users"),
		identities.SchemaScopedParts(objectidentity.KindMatView, "", "user_counts"),
	} {
		knowledge := schema.FeatureCoverage.Lookup(chschema.ViewSecurityKind, subject)
		c.Assert(knowledge.State, qt.Equals, schemaext.Unrepresentable)
		c.Assert(knowledge.Reason, qt.Contains, `mode "OWNER"`)
	}
	other := identities.SchemaScopedParts(objectidentity.KindView, "", "other")
	c.Assert(schema.FeatureCoverage.Lookup(chschema.ViewSecurityKind, other).State, qt.Equals, schemaext.Complete)
}

// withoutAccount answers as answer does, and fails the question which account
// the connection has.
func withoutAccount(answer func(string, []driver.NamedValue) (dbtest.QueryResult, error)) func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		if strings.Contains(query, "SELECT currentUser()") {
			return dbtest.QueryResult{}, fmt.Errorf("connection lost")
		}
		return answer(query, args)
	}
}

func TestReadSchemaReadsTheViewSecurity_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, withoutAccount(securedViewsQuery("DEFINER = bob SQL SECURITY DEFINER ")))

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(readscope.Built(t.Context()))

	c.Assert(err, qt.ErrorMatches, "clickhouse: read views: read the account of the connection: .*connection lost")
	c.Assert(schema, qt.IsNil)
}
