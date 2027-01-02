package mysql

// White-box testing required: what TiDB states only in the text of a table
// definition has no exported reader that takes the text without a server.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/google/go-cmp/cmp"

	"ptah.run/catalog"
)

func TestParseTiDBTable(t *testing.T) {
	first, second := "(`a` != _utf8mb4'it''s ) \\\\')", "`x` in (1,2)"
	tests := []struct {
		name       string
		definition string
		want       tidbTable
	}{
		{
			name: "nothing of its own",
			definition: "CREATE TABLE `t` (\n  `id` int NOT NULL COMMENT '/*T![x] NO */',\n  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */,\n" +
				"  KEY `k` (`id`) COMMENT 'CONSTRAINT `z` CHECK (1)'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin",
		},
		{
			name: "two checks",
			definition: "CREATE TABLE `t` (\n  `a` varchar(9) DEFAULT NULL,\nCONSTRAINT `c1` CHECK ((`a` != _utf8mb4'it''s ) \\\\')),\n" +
				"CONSTRAINT `o``d` CHECK (`x` in (1,2)) /*!80016 NOT ENFORCED */,\n  CONSTRAINT `fk` FOREIGN KEY (`a`) REFERENCES `p` (`a`)\n) ENGINE=InnoDB",
			want: tidbTable{checks: []catalog.Constraint{
				{Name: "c1", Type: "CHECK", CheckClause: &first}, {Name: "o`d", Type: "CHECK", CheckClause: &second, NotEnforced: true},
			}},
		},
		{
			name: "options",
			definition: "CREATE TABLE `t` (\n  `id` bigint(20) NOT NULL /*T![auto_rand] AUTO_RANDOM(5) */,\n  PRIMARY KEY (`id`) /*T![clustered_index] NONCLUSTERED */\n" +
				") ENGINE=InnoDB /*T! SHARD_ROW_ID_BITS=4 PRE_SPLIT_REGIONS=2 */ /*T![ttl] TTL=`at` + INTERVAL 3 MONTH */",
			want: tidbTable{options: []string{
				"AUTO_RANDOM(5)", "NONCLUSTERED", "SHARD_ROW_ID_BITS=4 PRE_SPLIT_REGIONS=2", "TTL=`at` + INTERVAL 3 MONTH",
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(parseTiDBTable(test.definition), qt.CmpEquals(cmp.AllowUnexported(tidbTable{})), test.want)
		})
	}
}
