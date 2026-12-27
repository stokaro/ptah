package oracle_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/feature/oratype"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/oracle"
)

// domainTextCatalog holds the domain TICKET_D, which takes its default from
// the sequence S1 of APP and has the checks given, and types T2.CRM_ID by it.
// The server stores a domain's default as it stores a column's: qualified and
// quoted, measured on 23.26.4.
func domainTextCatalog(checks [][]driver.Value) dbtest.QueryHandler {
	const nextval = `"APP"."S1"."NEXTVAL"`
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		folded := strings.ToLower(query)
		switch {
		case strings.Contains(folded, "from all_domains d"):
			return dbtest.QueryResult{Columns: []string{"NAME", "COLS", "TYPE", "DATA_DISPLAY", "DATA_ORDER"},
				Rows: [][]driver.Value{{"TICKET_D", int64(1), "REGULAR", nil, nil}}}, nil
		case strings.Contains(folded, "from all_domain_cols c"):
			return dbtest.QueryResult{
				Columns: []string{"DOMAIN_NAME", "COLUMN_NAME", "DATA_TYPE", "DATA_LENGTH", "DATA_PRECISION", "DATA_SCALE", "CHAR_LENGTH", "NULLABLE", "DATA_DEFAULT"},
				Rows:    [][]driver.Value{{"TICKET_D", "VALUE", "NUMBER", int64(22), nil, nil, int64(0), "Y", nextval}},
			}, nil
		case strings.Contains(folded, "from all_domain_constraints c"):
			return dbtest.QueryResult{Columns: []string{"DOMAIN_NAME", "NAME", "SEARCH_CONDITION"}, Rows: checks}, nil
		case strings.Contains(folded, "c.domain_name is not null"):
			return dbtest.QueryResult{Columns: []string{"TABLE_NAME", "COLUMN_NAME", "DOMAIN_OWNER", "DOMAIN_NAME"},
				Rows: [][]driver.Value{{"T2", "CRM_ID", "APP", "TICKET_D"}}}, nil
		}
		result, err := accountTablesCatalog(query, args)
		for _, row := range result.Rows {
			if strings.Contains(folded, "c.data_default") && row[1] == "CRM_ID" {
				row[12] = nextval
			}
		}
		return result, err
	}
}

// TestReader_DomainText reads a domain. Its default names the sequence
// without the account the read describes, as a column's default does, so the
// column the domain types reads with no default of its own: read with one, a
// plan for the unchanged table sets it to NULL, which Oracle refuses. Several
// checks are one condition that holds where each of them does.
func TestReader_DomainText(t *testing.T) {
	tests := []struct {
		name   string
		checks [][]driver.Value
		want   string
	}{
		{name: "no check"},
		{name: "one check", checks: [][]driver.Value{{"TICKET_D", "A", "VALUE < 0 OR VALUE = 20"}}, want: "VALUE < 0 OR VALUE = 20"},
		{
			name:   "two checks",
			checks: [][]driver.Value{{"TICKET_D", "A", "VALUE < 0 OR VALUE = 20"}, {"TICKET_D", "B", "VALUE > -5"}},
			want:   "(VALUE < 0 OR VALUE = 20) AND (VALUE > -5)",
		},
		{
			name: "two checks beside the NOT NULL of the domain",
			checks: [][]driver.Value{
				{"TICKET_D", "A", "VALUE < 0 OR VALUE = 20"}, {"TICKET_D", "B", "VALUE > -5"}, {"TICKET_D", "SYS_DOMAIN_C1", `"VALUE" IS NOT NULL`},
			},
			want: "(VALUE < 0 OR VALUE = 20) AND (VALUE > -5)",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(c, domainTextCatalog(test.checks))

			read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())

			c.Assert(err, qt.IsNil)
			object, found, err := read.FeatureObjects.Get(oratype.Ref(oratype.DomainKind, "", "TICKET_D"))
			c.Assert(err, qt.IsNil)
			c.Assert(found, qt.IsTrue)
			c.Assert(object.Value, qt.DeepEquals, &oratype.ObservedDomain{BaseType: "NUMBER", Default: `"S1"."NEXTVAL"`, Check: test.want})
			columns := read.Tables[1].Columns
			c.Assert(columns[2].DomainName, qt.Equals, "TICKET_D")
			c.Assert(columns[2].ColumnDefault, qt.IsNil)
		})
	}
}
