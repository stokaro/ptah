package goschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

func TestRender_RefusesUnwrittenDialectDeclarations(t *testing.T) {
	table := func(mode schemaext.TableMode) schemamodel.Database {
		return schemamodel.Database{Tables: []schemamodel.Table{{Name: "t", Mode: &mode}}}
	}
	for _, row := range []struct {
		name string
		db   schemamodel.Database
		want string
	}{
		{name: "period", db: table(schemaext.TableMode{Period: &schemaext.SystemPeriod{Start: "a", End: "b"}}), want: `PERIOD FOR SYSTEM_TIME on table "t"`},
		{name: "graph", db: table(schemaext.TableMode{Graph: "NODE"}), want: `graph table "t"`},
		{name: "memory", db: table(schemaext.TableMode{MemoryOptimized: true}), want: `memory-optimized table "t"`},
		{name: "database user", db: schemamodel.Database{Roles: []schemamodel.Role{{Name: "app", DatabaseUser: true}}}, want: `database user "app"`},
		{name: "type", db: schemamodel.Database{DefinedTypes: []schemaext.SQLServerType{{Name: "money_t", Base: "INT"}}}, want: `SQL Server type "money_t"`},
		{name: "full-text catalog", db: schemamodel.Database{FullTextCatalogs: []schemaext.FullTextCatalog{{Name: "search"}}}, want: `full-text catalog "search"`},
		{name: "full-text index", db: schemamodel.Database{FullTextIndexes: []schemaext.FullTextIndex{{Table: "notes"}}}, want: `full-text index on table "notes"`},
		{name: "dictionary", db: schemamodel.Database{Dictionaries: []schemaext.Dictionary{{Name: "names"}}}, want: `dictionary "names"`},
		{name: "projection", db: schemamodel.Database{Tables: []schemamodel.Table{{Name: "events", Projections: []schemaext.TableProjection{{Name: "recent"}}}}}, want: `projections on table "events"`},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			files, err := goschematogo.Render(t.Context(), &row.db, goschematogo.Options{Annotations: builtintest.Annotations()})
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err.Error(), qt.Contains, row.want)
			c.Assert(files, qt.IsNil)
		})
	}
}
