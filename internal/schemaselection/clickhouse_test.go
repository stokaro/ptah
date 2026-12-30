package schemaselection_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/schemaselection"
)

func TestClickHouseURLScope(t *testing.T) {
	for _, tc := range []struct{ url, name string }{
		{"clickhouse://host:9000", ""}, {"clickhouse://host:9000/", ""}, {"clickhouse://host:9000/raw", "raw"}, {"clickhouse://host:9000/warehouse%20data", "warehouse data"},
	} {
		t.Run(tc.url, func(t *testing.T) {
			c := qt.New(t)
			name, limited := schemaselection.URLScope(tc.url)
			c.Assert(name, qt.Equals, tc.name)
			c.Assert(limited, qt.Equals, tc.name != "")
		})
	}
}
