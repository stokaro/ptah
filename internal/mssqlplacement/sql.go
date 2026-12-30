package mssqlplacement

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/internal/tsqlddl"
)

// SQL reads the data space the table or standalone index names. A key
// carries its own index, whose placement the model cannot set separately.
func SQL() sqlext.Extension {
	return sqlext.Extension{Owner: Owner, Targets: []string{platform.SQLServer}, Facets: []schemaext.Kind{Kind}, Parser: sqlParser{}, Patterns: []sqlext.Pattern{
		{Name: "table-space", Site: sqlext.TableOption, Words: []string{"ON"}, Targeted: true},
		{Name: "index-space", Site: sqlext.IndexOption, Words: []string{"ON"}, Targeted: true},
		{Name: "index-options", Site: sqlext.IndexOption, Words: []string{"WITH"}, Next: []string{"("}, Targeted: true},
	}}
}

type sqlParser struct{}

func (sqlParser) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	result := sqlext.Result{}
	for _, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return sqlext.Result{}, err
		}
		facets, err := settings(claim)
		if err != nil {
			return sqlext.Result{}, err
		}
		result.Values = append(result.Values, sqlext.Value{Facets: facets})
	}
	return result, nil
}

func settings(claim sqlext.Claim) (schemaext.Facets, error) {
	r := tsqlddl.New(claim.Text)
	if claim.Pattern == "index-options" {
		return schemaext.Facets{}, defaultOptions(r)
	}
	r.Require("ON")
	placement := Placement{DataSpace: r.Name()}
	if r.Take("(") {
		placement.Column = r.Name()
		r.Require(")")
	}
	if err := r.Finish(); err != nil {
		return schemaext.Facets{}, err
	}
	if placement.Column == "" && strings.EqualFold(placement.DataSpace, Primary) {
		return schemaext.Facets{}, nil
	}
	if claim.Site == sqlext.IndexOption && !claim.CreateIndex {
		return schemaext.Facets{}, fmt.Errorf("SQL Server key placement ON %s needs a separate migration", placement.Spelling())
	}
	return Declared(placement)
}

func defaultOptions(r *tsqlddl.Reader) error {
	r.Require("WITH", "(")
	for {
		option := strings.ToUpper(r.Name())
		r.Require("=")
		expected := ""
		switch option {
		case "PAD_INDEX", "STATISTICS_NORECOMPUTE", "STATISTICS_INCREMENTAL", "IGNORE_DUP_KEY", "OPTIMIZE_FOR_SEQUENTIAL_KEY", "ONLINE", "SORT_IN_TEMPDB", "DROP_EXISTING":
			expected = "OFF"
		case "ALLOW_ROW_LOCKS", "ALLOW_PAGE_LOCKS":
			expected = "ON"
		case "FILLFACTOR":
			expected = "0"
		case "DATA_COMPRESSION":
			expected = "NONE"
		}
		if expected == "" || !r.Take(expected) {
			return fmt.Errorf("unsupported SQL Server index option %s in WITH, set it in a migration with ALTER INDEX ... REBUILD WITH", option)
		}
		if !r.Take(",") {
			break
		}
	}
	r.Require(")")
	return r.Finish()
}
