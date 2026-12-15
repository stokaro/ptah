package modelast_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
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

// namedKeyAnnotations is a Go entity whose primary key a constraint
// annotation names items_pk, the form the Go format names a key in.
const namedKeyAnnotations = `package entities

//ptah:schema:table name="items"
type Item struct {
	//ptah:schema:field name="id" type="INTEGER" not_null="true"
	ID int
	//ptah:schema:constraint name="items_pk" type="PRIMARY KEY" columns="id"
	_ int
}
`

// A render refuses a primary key name a Go annotation declares, for each
// target that cannot give the key the name: ClickHouse, whose key has no name,
// and MySQL and MariaDB, which name every key PRIMARY. Go entities name no
// dialect when they load, so the render is where the name is refused.
func TestCollectDatabase_PrimaryKeyNameInGoAnnotations_FailurePath(t *testing.T) {
	tests := []struct {
		dialect, reason string
	}{
		{dialect: platform.ClickHouse, reason: "clickhouse keeps no name for a primary key, which is a clause of the table"},
		{dialect: platform.MySQL, reason: "mysql names every primary key PRIMARY"},
		{dialect: platform.MariaDB, reason: "mariadb names every primary key PRIMARY"},
	}
	for _, test := range tests {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			database, err := goschema.ParseSource(builtintest.Annotations(), "items.go", namedKeyAnnotations)
			c.Assert(err, qt.IsNil)

			statements, err := modelast.CollectDatabase(database, test.dialect, modelast.Lowering{Context: t.Context()})

			c.Assert(err, qt.ErrorIs, schemaprep.ErrPrimaryKeyNameLost)
			c.Assert(err, qt.ErrorMatches, `the engine cannot give the primary key that name: table "items" declares primary key "items_pk", `+
				`and `+test.reason+`, so the key cannot carry the name; remove the name`)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// The control: PostgreSQL keeps the name the annotation gives the key.
func TestCollectDatabase_PrimaryKeyNameInGoAnnotations_HappyPath(t *testing.T) {
	c := qt.New(t)
	database, err := goschema.ParseSource(builtintest.Annotations(), "items.go", namedKeyAnnotations)
	c.Assert(err, qt.IsNil)

	statements, err := modelast.CollectDatabase(database, platform.Postgres, modelast.Lowering{Context: t.Context()})

	c.Assert(err, qt.IsNil)
	c.Assert(statements, qt.IsNotNil)
}
