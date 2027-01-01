package atlasschema_test

import (
	"bytes"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/planext"
	"ptah.run/core/schemaext"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/schemacompare"
)

// explainedTable is table shop.t of ClickHouse with the columns id and v and
// the given extra declarations.
func explainedTable(extra string) string {
	return `
schema "shop" {
}
table "t" {
  schema = schema.shop
  column "id" {
    type = UInt64
  }
  column "v" {
    type = Int32
  }
  primary_key {
    columns = [column.id]
  }
` + extra + `}
`
}

// TestDiff_WritesTheNoteOfAClickHouseCheckUnderItsChange_HappyPath pins where
// `schema diff` writes the note of a ClickHouse ADD CONSTRAINT, which explains
// that statement: under the comment naming the statement's change, next to
// the statement, with the scans and without them. A note that reports
// something else, a change the diff policy left out, stays above the comment
// of the statement it lands on.
func TestDiff_WritesTheNoteOfAClickHouseCheckUnderItsChange_HappyPath(t *testing.T) {
	const wholeRead = "read_overflow_mode = 'throw', read_overflow_mode_leaf = 'throw', timeout_overflow_mode = 'throw'"
	const scan = "SELECT throwIf(count() > 0, 't_held is broken by rows shop.t holds') FROM `shop`.`t` WHERE NOT ifNull((v > 0), 0) SETTINGS " + wholeRead + ";\n"
	const guard = "SELECT throwIf(ifNull(((SELECT sum(total_rows) FROM system.tables WHERE database = 'shop' AND name = 't' AND engine LIKE '%MergeTree') AS stored1) " +
		"> ((SELECT count() FROM `shop`.`t`) AS read1) AND read1 < " +
		"((SELECT sum(total_rows) + 0 FROM system.tables WHERE database = 'shop' AND name = 't' AND engine LIKE '%MergeTree') AS stored2) " +
		"AND stored2 > ((SELECT count() + 0 FROM `shop`.`t`) AS read2) AND read2 < " +
		"((SELECT sum(total_rows) + 0 + 0 FROM system.tables WHERE database = 'shop' AND name = 't' AND engine LIKE '%MergeTree') AS stored3) " +
		"AND stored3 > ((SELECT count() + 0 + 0 FROM `shop`.`t`) AS read3) AND read3 < " +
		"((SELECT sum(total_rows) + 0 + 0 + 0 FROM system.tables WHERE database = 'shop' AND name = 't' AND engine LIKE '%MergeTree') AS stored4), 0), " +
		"'cannot add a CHECK to shop.t: the user running the plan does not read every row shop.t stores, so the scan for rows the CHECK refuses would miss some. " +
		"A row policy, or a table filter in the user''s settings, hides them. " +
		"Run the plan as a user that reads every row, or plan without the scan, with --skip-check-scan or PTAH_SKIP_CHECK_SCAN=1') SETTINGS apply_deleted_mask = 0, final = 0, " + wholeRead + ";\n"
	const add = "ALTER TABLE `shop`.`t` ADD CONSTRAINT `t_held` CHECK (v > 0);\n"
	const check = "  check \"t_held\" {\n    expr = \"v > 0\"\n  }\n"
	tests := []struct {
		name     string
		from, to string
		policy   schemacompare.DiffPolicy
		want     string
	}{
		{
			name: "a CHECK the plan scans for",
			from: explainedTable(""),
			to:   explainedTable(check),
			want: guard + scan + "-- Modify \"t\" table\n" +
				"-- CLICKHOUSE: ADD CONSTRAINT t_held checks only the rows written after it; " +
				"a SELECT ahead of it and one after it scan shop.t for held rows the CHECK refuses\n" +
				add + scan,
		},
		{
			name:   "a CHECK planned without the scans",
			from:   explainedTable(""),
			to:     explainedTable(check),
			policy: schemacompare.DiffPolicy{SkipCheckScan: true},
			want: "-- Modify \"t\" table\n" +
				"-- CLICKHOUSE: ADD CONSTRAINT t_held checks only the rows written after it, " +
				"and the plan has no scan: the rows shop.t already holds are not checked\n" + add,
		},
		{
			name:   "a change the diff policy left out",
			from:   explainedTable("  column \"w\" {\n    type = Int32\n  }\n"),
			to:     explainedTable("  column \"x\" {\n    type = Int32\n  }\n"),
			policy: schemacompare.DiffPolicy{SkipChangeKinds: []planext.ChangeKind{planext.DropColumn}},
			want: "-- SKIP: DROP COLUMN of shop.t.w omitted by diff policy (skip: drop_column)\n" +
				"-- Modify \"t\" table\nALTER TABLE `shop`.`t` ADD COLUMN `x` Int32;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			opts := clickHouseRBACDiffOptions(c, test.from, test.to)
			opts.ChangeComments, opts.SkipUnusedDevURL, opts.Policy = true, true, test.policy

			report, err := atlasschema.Diff(c.Context(), opts)

			c.Assert(err, qt.IsNil)
			var out bytes.Buffer
			c.Assert(atlasreport.WriteSchemaDiff(c.Context(), &out, atlasreport.NormalizeSchemaDiffFormat(""), report, schemaext.Registry{}), qt.IsNil)
			c.Assert(out.String(), qt.Equals, test.want)
		})
	}
}
