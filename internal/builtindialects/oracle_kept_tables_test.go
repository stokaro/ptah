package builtindialects_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtindialects"
)

// TestOracleKeptTable_NamesEveryMark pins the facts of the catalog the condition reads.
// integration/oracle_kept_tables_e2e_test.go measures each on a server.
func TestOracleKeptTable_NamesEveryMark(t *testing.T) {
	marks := []string{
		"NVL(t.nested, 'NO') = 'YES'",
		"NVL(t.secondary, 'N') = 'Y'",
		"NVL(t.iot_type, 'IOT') <> 'IOT'",
		"m.build_mode <> 'PREBUILT'",
		"l.log_table = t.table_name",
		"t.temporary = 'Y' AND l.primary_key = 'YES' AND t.table_name = 'RUPD$_' || SUBSTR(l.log_table, 7)",
		"x.index_type = 'VECTOR'",
	}
	for _, mark := range marks {
		t.Run(mark, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(builtindialects.OracleKeptTable, qt.Contains, mark)
		})
	}
}

// TestOracleTableConditions_StandInAWhereClause holds each condition to one operand, so a
// query can negate it and join it with AND.
func TestOracleTableConditions_StandInAWhereClause(t *testing.T) {
	c := qt.New(t)
	c.Assert(strings.HasPrefix(builtindialects.OracleKeptTable, "(") && strings.HasSuffix(builtindialects.OracleKeptTable, ")"), qt.IsTrue)
	c.Assert(strings.HasPrefix(builtindialects.OracleViewContainer, "EXISTS (") && strings.HasSuffix(builtindialects.OracleViewContainer, ")"), qt.IsTrue)
}
