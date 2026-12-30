package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
)

// PostgreSQL accepts these foreign keys without widening either column. The
// renderer must keep each declared type instead of imposing MySQL's integer
// width rule on PostgreSQL.
func TestGetOrderedCreateStatements_PostgresComparableForeignKeyTypes(t *testing.T) {
	tests := []struct {
		name       string
		parentType string
		childType  string
	}{
		{name: "integer references bigserial", parentType: "BIGSERIAL", childType: "INTEGER"},
		{name: "bigint references integer", parentType: "INTEGER", childType: "BIGINT"},
		{name: "smallint references bigint", parentType: "BIGINT", childType: "SMALLINT"},
		{name: "bigint references smallint", parentType: "SMALLINT", childType: "BIGINT"},
		{name: "integer alias", parentType: "BIGINT", childType: "INT4"},
		{name: "shorter varchar", parentType: "VARCHAR(64)", childType: "VARCHAR(32)"},
		{name: "longer varchar", parentType: "VARCHAR(32)", childType: "VARCHAR(64)"},
		{name: "varchar alias", parentType: "CHARACTER VARYING(64)", childType: "VARCHAR(32)"},
		{name: "varchar to text", parentType: "TEXT", childType: "VARCHAR(36)"},
		{name: "integer to numeric", parentType: "NUMERIC", childType: "INTEGER"},
		{name: "numeric precision", parentType: "NUMERIC(12,2)", childType: "NUMERIC(10,2)"},
		{name: "char length", parentType: "CHAR(3)", childType: "CHAR(2)"},
		{name: "timestamp default zone", parentType: "TIMESTAMP(3)", childType: "TIMESTAMP(6) WITHOUT TIME ZONE"},
		{name: "timestamptz alias", parentType: "TIMESTAMPTZ", childType: "TIMESTAMP WITH TIME ZONE"},
		{name: "time default zone", parentType: "TIME(3)", childType: "TIME(6) WITHOUT TIME ZONE"},
		{name: "timetz alias", parentType: "TIMETZ", childType: "TIME WITH TIME ZONE"},
		{name: "timestamp precision", parentType: "TIMESTAMP(3)", childType: "TIMESTAMP(6)"},
		{name: "unbounded varchar", parentType: "VARCHAR", childType: "VARCHAR(32)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			statements, err := builtin.GetOrderedCreateStatements(
				simpleForeignKeyDatabase(test.parentType, test.childType), platform.Postgres,
			)
			c.Assert(err, qt.IsNil)
			rendered := strings.Join(statements, "\n")
			c.Assert(rendered, qt.Contains, `"parent_id" `+test.childType)
			c.Assert(rendered, qt.Contains, `REFERENCES "parents"("id")`)
		})
	}
}

func TestPostgresRejectsNumericReferenceToInteger(t *testing.T) {
	c := qt.New(t)
	statements, err := builtin.GetOrderedCreateStatements(simpleForeignKeyDatabase("INTEGER", "NUMERIC"), platform.Postgres)
	c.Assert(err, qt.ErrorMatches, ".*incompatible types")
	c.Assert(statements, qt.IsNil)
}
