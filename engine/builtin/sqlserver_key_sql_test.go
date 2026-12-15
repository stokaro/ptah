package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
)

func TestSQLServerKeyClustering_ReadsCreateAndAlter(t *testing.T) {
	tests := []struct {
		name, source, primary, secondary string
	}{
		{
			name: "column constraints",
			source: "CREATE TABLE u (id int NOT NULL PRIMARY KEY /* physical layout */ NONCLUSTERED, " +
				"m int CONSTRAINT u_m UNIQUE CLUSTERED);",
			primary:   "PRIMARY KEY NONCLUSTERED ([id])",
			secondary: "CONSTRAINT [u_m] UNIQUE CLUSTERED ([m])",
		},
		{
			name: "alter table",
			source: "CREATE TABLE u (id int NOT NULL, m int); " +
				"ALTER TABLE u ADD CONSTRAINT u_pk PRIMARY KEY NONCLUSTERED (id); " +
				"ALTER TABLE u ADD CONSTRAINT u_m UNIQUE CLUSTERED (m);",
			primary:   "CONSTRAINT [u_pk] PRIMARY KEY NONCLUSTERED ([id])",
			secondary: "CONSTRAINT [u_m] UNIQUE CLUSTERED ([m])",
		},
		{
			name: "fresh table with a standalone clustered index",
			source: "CREATE TABLE u (id int NOT NULL, m int); " +
				"CREATE CLUSTERED INDEX u_ix ON u (m); " +
				"ALTER TABLE u ADD CONSTRAINT u_pk PRIMARY KEY (id);",
			primary:   "CONSTRAINT [u_pk] PRIMARY KEY NONCLUSTERED ([id])",
			secondary: "CREATE CLUSTERED INDEX [u_ix] ON [u] ([m])",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			owners := sqlschema.Options{Owners: runtime.SQL(), Vocabulary: runtime.CoverageVocabulary()}
			database, _, err := sqlschema.ReadWith(c.Context(), []byte(test.source), platform.SQLServer, nil, owners)
			c.Assert(err, qt.IsNil)
			sql, omissions, err := builtin.GetOrderedCreateStatementsReportingOmissions(&database, platform.SQLServer, capability.SQLServer2022())
			c.Assert(err, qt.IsNil)
			c.Assert(omissions, qt.HasLen, 0)
			c.Assert(strings.Join(sql, "\n"), qt.Contains, test.primary)
			c.Assert(strings.Join(sql, "\n"), qt.Contains, test.secondary)
		})
	}
}
