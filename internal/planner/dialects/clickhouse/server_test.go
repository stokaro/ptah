package clickhouse_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

func TestServerDatabasesQualifiedClickHousePlan(t *testing.T) {
	c := qt.New(t)
	runtime := must.Must(builtin.New())
	desired, _, err := sqlschema.Read([]byte(`
CREATE DATABASE marts;
CREATE DATABASE raw;
CREATE TABLE raw.t (id UInt32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE marts.t (id UInt32) ENGINE = MergeTree ORDER BY id;
CREATE VIEW marts.v AS SELECT id FROM raw.source;
CREATE VIEW raw.source AS SELECT id FROM raw.t;`), platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	current := &catalog.Database{Schemas: []catalog.Schema{{Name: "default"}, {Name: "other"}, {Name: "raw"}}, Tables: []catalog.Table{{Schema: "default", Name: "t"}, {Schema: "other", Name: "t"}}, Views: []catalog.View{{Schema: "other", Name: "keep", Body: "SELECT 1"}}}
	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), &desired, current, catalog.ServerInfo{Dialect: platform.ClickHouse, WholeServer: true}, nil, runtime)
	c.Assert(err, qt.IsNil)
	statements, err := planner.GenerateSchemaDiffSQLStatements(t.Context(), runtime, diff, platform.ClickHouse)
	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.HasLen, 5)
	c.Assert(statements[0], qt.Matches, "CREATE DATABASE (IF NOT EXISTS )?`marts`")
	tables := strings.Join(statements[1:3], "\n")
	c.Assert(tables, qt.Contains, "`marts`.`t`")
	c.Assert(tables, qt.Contains, "`raw`.`t`")
	c.Assert(statements[3], qt.Contains, "`raw`.`source`")
	c.Assert(statements[4], qt.Contains, "`marts`.`v`")
}
