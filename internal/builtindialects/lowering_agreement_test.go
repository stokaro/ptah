package builtindialects_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp/cmpopts"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/builtindialects"
)

// loweringFacts are the per-engine facts internal/modelast, internal/deporder
// and migration/generator read from a descriptor, beside Lexical, which
// TestDescriptors_LexicalFactsAgreeWithTheSwitchesTheyReplace pins.
type loweringFacts struct {
	GeneratedTimeouts        descriptor.GeneratedTimeouts
	GeneratedColumnDefault   string
	InlineEnum               descriptor.InlineEnum
	ForeignKeysInCreateTable bool
	IndexesBeforeForeignKeys bool
	QuotingPaths             bool
}

// mysqlFamilyInlineEnum adds to the switch the one fact no switch stated: the
// family removes the trailing spaces of an enum value, which
// integration/yaml_enum_value_bytes_e2e_test.go measures on the servers.
var mysqlFamilyInlineEnum = descriptor.InlineEnum{Type: descriptor.InlineEnumValues, TrailingSpacesRemoved: true}

// oldSwitches is what the dialect switches these fields replace answered for
// each engine: the generated timeouts of postgres, mysql and mariadb, the
// generated-column and inline-enum switches of internal/modelast, its SQLite,
// MySQL-family and YDB table rules (YDB's read from Quoting.Paths).
var oldSwitches = map[string]loweringFacts{
	platform.Postgres:    {GeneratedTimeouts: descriptor.GeneratedTimeouts{Lock: "3s", Statement: "30s"}, GeneratedColumnDefault: "STORED"},
	platform.CockroachDB: {GeneratedColumnDefault: "STORED"},
	platform.YugabyteDB:  {GeneratedColumnDefault: "STORED"},
	platform.MySQL: {GeneratedTimeouts: descriptor.GeneratedTimeouts{Lock: "3s", Statement: "30s"}, GeneratedColumnDefault: "VIRTUAL",
		InlineEnum: mysqlFamilyInlineEnum, IndexesBeforeForeignKeys: true},
	platform.MariaDB: {GeneratedTimeouts: descriptor.GeneratedTimeouts{Lock: "3s", Statement: "30s"}, GeneratedColumnDefault: "VIRTUAL",
		InlineEnum: mysqlFamilyInlineEnum, IndexesBeforeForeignKeys: true},
	platform.SQLServer: {GeneratedColumnDefault: "PERSISTED",
		InlineEnum: descriptor.InlineEnum{Type: "NVARCHAR(255)", Check: descriptor.InlineEnumCheckQuoted}},
	platform.Oracle:     {InlineEnum: descriptor.InlineEnum{Type: "VARCHAR2(255)", Check: descriptor.InlineEnumCheckQuoted}},
	platform.ClickHouse: {InlineEnum: descriptor.InlineEnum{Type: descriptor.InlineEnumNumbered}},
	platform.SQLite: {GeneratedColumnDefault: "VIRTUAL",
		InlineEnum: descriptor.InlineEnum{Type: "TEXT", Check: descriptor.InlineEnumCheckQuoted}, ForeignKeysInCreateTable: true},
}

// TestDescriptors_LoweringFactsAgreeWithTheOldSwitches pins every built-in
// descriptor's lowering facts to what the dialect switch it replaces answered,
// and covers every built-in dialect.
func TestDescriptors_LoweringFactsAgreeWithTheOldSwitches(t *testing.T) {
	described := builtindialects.Descriptors()
	c := qt.New(t)
	c.Assert(described, qt.HasLen, len(oldSwitches))
	for _, dialect := range described {
		t.Run(dialect.Name, func(t *testing.T) {
			c := qt.New(t)
			got := loweringFacts{
				GeneratedTimeouts:        dialect.GeneratedTimeouts,
				GeneratedColumnDefault:   dialect.GeneratedColumnDefault,
				InlineEnum:               dialect.InlineEnum,
				ForeignKeysInCreateTable: dialect.ForeignKeysInCreateTable,
				IndexesBeforeForeignKeys: dialect.IndexesBeforeForeignKeys,
				QuotingPaths:             dialect.Quoting.Paths,
			}
			c.Assert(got, qt.CmpEquals(cmpopts.EquateEmpty()), oldSwitches[dialect.Name])
		})
	}
}
