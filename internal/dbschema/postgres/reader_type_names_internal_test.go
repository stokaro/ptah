package postgres

// White-box testing required: the reader's exported entry reads a whole
// database, and the rows here are what one catalog query answers.

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/dbschema/dbtest"
)

// TestReadTypes_NamesWhatABareNameDoesNot pins how a type another type is built
// from is spelled. format_type prints it without a schema wherever the search
// path finds it, also in a schema the connection does not create in, where a
// description reads the bare name as another type. The multirange type is named
// only where its name is not the one the server gives.
func TestReadTypes_NamesWhatABareNameDoesNot(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "contypid"):
			if strings.Contains(query, "typtype = 'd' AND n.nspname") {
				return dbtest.QueryResult{Columns: typeColumns("d"), Rows: [][]driver.Value{
					{"public", "d", "mood", "ext", "C", false, "", "", "C", ""},
					{"public", "local", "mood", "public", "", false, "", "", "", ""},
				}}, nil
			}
			return dbtest.QueryResult{Columns: []string{"domain_name", "constraint_name", "constraint_expr"}}, nil
		case strings.Contains(query, "t.typtype = 'c'"):
			return dbtest.QueryResult{Columns: typeColumns("c"), Rows: [][]driver.Value{
				{"public", "c", "many", `"Mood"[]`, "ext", "", int64(1), ""},
				{"public", "c", "n", "numeric(4,2)", "", "", int64(2), ""},
				{"public", "c", "s", "text", "", `"app"."de"`, int64(3), ""},
			}}, nil
		default:
			return dbtest.QueryResult{Columns: typeColumns("r"), Rows: [][]driver.Value{
				{"public", "span_range", "mood", "ext", "enum_ops", "", "", "", "public", "span_multirange", ""},
				{"public", "named", "integer", "", "int4_ops", "", "", "", "public", "Many", ""},
				{"public", "placed", "integer", "", "int4_ops", "", "", "", "ext", "placed_multirange", ""},
			}}, nil
		}
	})
	reader := NewPostgreSQLReaderWithCapabilities(db.SQL, "public", capability.Postgres16())
	reader.SetSchemas([]string{"public"})

	domains, err := reader.readDomainsForSchema(t.Context(), "public")
	c.Assert(err, qt.IsNil)
	composites, err := reader.readCompositesForSchema(t.Context(), "public")
	c.Assert(err, qt.IsNil)
	ranges, err := reader.readRangesForSchema(t.Context(), "public")
	c.Assert(err, qt.IsNil)

	c.Assert(domains[0].Value, qt.DeepEquals, &pgtype.ObservedDomain{BaseType: "ext.mood", Collate: "C", Collation: "C"})
	c.Assert(domains[1].Value, qt.DeepEquals, &pgtype.ObservedDomain{BaseType: "mood"})
	c.Assert(composites[0].Value, qt.DeepEquals, &pgtype.ObservedComposite{Attributes: []pgtype.Attribute{
		{Name: "many", Type: `ext."Mood"[]`}, {Name: "n", Type: "numeric(4,2)"}, {Name: "s", Type: "text", Collate: `"app"."de"`},
	}})
	c.Assert(ranges[0].Value, qt.DeepEquals, &pgtype.ObservedRange{Subtype: "ext.mood", SubtypeOpClass: "enum_ops"})
	c.Assert(ranges[1].Value, qt.DeepEquals, &pgtype.ObservedRange{Subtype: "integer", SubtypeOpClass: "int4_ops", MultirangeTypeName: `"Many"`})
	c.Assert(ranges[2].Value, qt.DeepEquals, &pgtype.ObservedRange{Subtype: "integer", SubtypeOpClass: "int4_ops", MultirangeTypeName: "ext.placed_multirange"})
}
