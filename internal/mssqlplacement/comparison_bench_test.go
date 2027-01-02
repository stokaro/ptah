package mssqlplacement_test

import (
	"fmt"
	"testing"

	"github.com/go-extras/go-kit/must"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/mssqlplacement"
)

// BenchmarkCompareFacets compares the equal placements of ever more tables. The
// time for one table stays level, because a comparison finds the values of a
// table in an index and not by reading those of all the others.
func BenchmarkCompareFacets(b *testing.B) {
	names := objectidentity.NewBuilder(identifier.ForDialect("sqlserver"))
	for _, tables := range []int{1000, 2000, 4000, 8000} {
		request := schemaext.FacetComparisonRequest{Target: "sqlserver", Kinds: []schemaext.Kind{mssqlplacement.Kind}}
		for i := range tables {
			subject := names.TableParts("dbo", fmt.Sprintf("t%d", i))
			placement := mssqlplacement.Placement{DataSpace: "FG1"}
			request.Desired.Records = append(request.Desired.Records, schemaext.FacetRecord{Subject: subject,
				Values: must.Must(schemaext.NewFacets(&mssqlplacement.Desired{Placement: placement}))})
			request.Current.Records = append(request.Current.Records, schemaext.FacetRecord{Subject: subject,
				Values: must.Must(schemaext.NewFacets(&mssqlplacement.Observed{Placement: placement}))})
			request.Owners = append(request.Owners, schemaext.ParentState{Subject: subject, Desired: true, Current: true})
		}
		b.Run(fmt.Sprint(tables), func(b *testing.B) {
			for b.Loop() {
				must.Must(mssqlplacement.Service{}.CompareFacets(b.Context(), request))
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(tables), "ns/table")
		})
	}
}
