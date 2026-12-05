package parser_test

import (
	"fmt"
	"testing"

	"ptah.run/internal/parser"
)

func TestZZProbe(t *testing.T) {
	for _, row := range [][2]string{
		{"clickhouse", "ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY"},
		{"clickhouse", "ALTER TABLE t MODIFY SETTING index_granularity = 8192"},
		{"clickhouse", "ALTER TABLE t MODIFY ORDER BY a"},
		{"clickhouse", "ALTER TABLE t MODIFY SAMPLE BY u"},
		{"clickhouse", "ALTER TABLE t MODIFY COMMENT 'x'"},
		{"clickhouse", "ALTER TABLE t MODIFY COLUMN n REMOVE CODEC"},
		{"clickhouse", "ALTER TABLE t MODIFY COLUMN n REMOVE TTL"},
		{"clickhouse", "ALTER TABLE t MODIFY COLUMN n Int32 TTL d + INTERVAL 1 DAY"},
		{"clickhouse", "ALTER TABLE t MODIFY COLUMN n Int32 CODEC(ZSTD(1))"},
		{"clickhouse", "ALTER TABLE t MODIFY COLUMN n Decimal(8, 1)"},
		{"postgres", "ALTER TABLE t ALTER COLUMN c DROP IDENTITY"},
		{"postgres", "ALTER TABLE t ALTER COLUMN c SET EXPRESSION AS (a + 1)"},
		{"postgres", "ALTER TABLE t ALTER COLUMN c SET GENERATED ALWAYS"},
		{"postgres", "ALTER TABLE t ALTER c TYPE numeric(8,1)"},
		{"postgres", "ALTER TABLE t ALTER COLUMN c SET DATA TYPE numeric(8,1) USING c::numeric"},
		{"mysql", "ALTER TABLE t MODIFY COLUMN c varchar(20) CHARACTER SET utf8mb4 NULL"},
		{"mysql", "ALTER TABLE t MODIFY COLUMN c varchar(20) CHARSET utf8mb3 NULL"},
		{"mysql", "ALTER TABLE t MODIFY COLUMN c int FIRST"},
		{"mysql", "ALTER TABLE t CHANGE COLUMN a b decimal(8,1)"},
		{"mariadb", "ALTER ONLINE TABLE t MODIFY COLUMN c decimal(8,1)"},
		{"sqlserver", "ALTER TABLE [t] ALTER COLUMN [c] DECIMAL(8,1) NOT NULL"},
	} {
		changes, err := parser.ReadColumnTypeChanges(row[1], parser.WithDialect(row[0]))
		fmt.Printf("%-10s %-75s -> %v | %v\n", row[0], row[1], changes, err)
	}
}
