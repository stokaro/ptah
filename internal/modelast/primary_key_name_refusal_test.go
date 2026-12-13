package modelast_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/modelast"
	"ptah.run/internal/schemaprep"
)

// namedPrimaryKey declares table items whose primary key is named items_pk.
func namedPrimaryKey() schemamodel.Database {
	return schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "items", Name: "items", PrimaryKeyName: "items_pk", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{{StructName: "items", Name: "id", Type: "INTEGER", Primary: true}},
	}
}

// A render for ClickHouse, whose grammar has no named primary key, refuses
// the name before any statement is written, as a load with no dialect cannot.
// Without the refusal the CREATE TABLE drops the name without a word. The
// refusal is settled inside Ptah, so no server is involved.
func TestCollectDatabase_PrimaryKeyNameOnClickHouse_FailurePath(t *testing.T) {
	c := qt.New(t)

	statements, err := modelast.CollectDatabase(namedPrimaryKey(), platform.ClickHouse, modelast.Lowering{Context: t.Context()})

	c.Assert(err, qt.ErrorIs, schemaprep.ErrPrimaryKeyNameLost)
	c.Assert(err, qt.ErrorMatches, `the engine cannot give the primary key that name: table "items" declares primary key "items_pk", `+
		`and clickhouse keeps no name for a primary key, which is a clause of the table, so the key cannot carry the name; remove the name`)
	c.Assert(statements, qt.IsNil)
}

// The control: PostgreSQL names the key, so the same schema renders.
func TestCollectDatabase_PrimaryKeyNameOnPostgreSQL_HappyPath(t *testing.T) {
	c := qt.New(t)

	statements, err := modelast.CollectDatabase(namedPrimaryKey(), platform.Postgres, modelast.Lowering{Context: t.Context()})

	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.IsNotNil)
}
