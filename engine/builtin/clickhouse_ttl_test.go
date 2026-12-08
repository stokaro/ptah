package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/engine/builtin/internal/dialects/clickhouse"
	"ptah.run/migration/safety"
)

// A table TTL that deletes rows is destructive, since the statement deletes
// the rows already past their time, and one that only moves them, or a TTL
// removed, keeps every row. The rendered statement carries the owner's rating.
func TestClickHouseTTLRenderingRetainsOwnerRisk(t *testing.T) {
	for _, test := range []struct {
		name     string
		after    string
		sql      string
		severity safety.Severity
		reason   string
	}{
		{
			name: "modify", after: "created_at + INTERVAL 30 DAY", sql: "ALTER TABLE `events` MODIFY TTL created_at + INTERVAL 30 DAY;\n",
			severity: safety.Destructive,
			reason:   "a TTL deletes or aggregates the rows already past their time as soon as the statement runs, and restoring the rule does not recover them",
		},
		{
			name: "move", after: "created_at + INTERVAL 30 DAY TO VOLUME 'cold'", sql: "ALTER TABLE `events` MODIFY TTL created_at + INTERVAL 30 DAY TO VOLUME 'cold';\n",
			severity: safety.Warning,
			reason:   "a TTL that only moves or recompresses rows changes where and how the rows already past their time are stored as soon as the statement runs, and keeps every row",
		},
		{
			name: "remove", sql: "ALTER TABLE `events` REMOVE TTL;\n",
			severity: safety.Warning,
			reason:   "without a TTL every row is kept, including the rows already past their time, and nothing deletes, moves or aggregates them",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			before := &chschema.ObservedTable{Engine: "MergeTree", TTL: "created_at + INTERVAL 7 DAY"}
			after := before.Desired()
			after.TTL.Value = test.after
			op := &chast.AlterStorage{Change: chdiff.Table{Before: before, After: after}}
			fragment := &ast.ExtensionAlterOperation{Payload: op}
			parent := &ast.AlterTableNode{Name: "events", Operations: []ast.AlterOperation{fragment}}
			for _, visitor := range []renderer.RenderVisitor{clickhouse.New(), must.Must(builtin.NewRenderer("clickhouse"))} {
				sql, err := visitor.Render(parent)
				c.Assert(err, qt.IsNil)
				c.Assert(sql, qt.Equals, test.sql)
				sql, err = visitor.Render(fragment)
				c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
				c.Assert(sql, qt.Equals, "")
			}
			assessments, err := safety.AssessRendered(t.Context(), must.Must(builtin.New()), []ast.Node{parent}, "clickhouse")
			c.Assert(err, qt.IsNil)
			c.Assert(assessments, qt.HasLen, 1)
			c.Assert(assessments[0].Severity, qt.Equals, test.severity)
			c.Assert(assessments[0].Reason, qt.Equals, test.reason)
		})
	}
}

// Each statement a column storage change renders carries the owner's rating
// of the whole change: the strongest consequence, with a reason for each
// clause. A TTL removed keeps every value, and its statement says so rather
// than giving the codec's reason alone; a TTL set resets the values already
// past their time, which makes the change destructive.
func TestClickHouseColumnStorageRatingReachesEachStatement(t *testing.T) {
	const (
		codec      = "a codec changes how the column's values are compressed and keeps every value"
		setTTL     = "a column TTL resets the values already past their time to the column's default as soon as the statement runs, and nothing recovers them"
		removedTTL = "without a column TTL every value is kept, including the values already past their time, and nothing resets them"
	)
	for _, test := range []struct {
		name       string
		op         *chast.ModifyColumnStorage
		statements []string
		severity   safety.Severity
		reason     string
	}{
		{
			name: "a codec and a TTL removed",
			op: &chast.ModifyColumnStorage{Column: "payload", Change: chdiff.Column{
				Before: chdiff.ColumnClauses{Codec: "ZSTD(3)", TTL: "ts + toIntervalDay(30)"},
			}},
			statements: []string{
				"ALTER TABLE `events` MODIFY COLUMN `payload` REMOVE CODEC",
				"ALTER TABLE `events` MODIFY COLUMN `payload` REMOVE TTL",
			},
			severity: safety.Warning, reason: codec + "; " + removedTTL,
		},
		{
			name: "a TTL added",
			op: &chast.ModifyColumnStorage{Column: "payload", Type: "String", Change: chdiff.Column{
				After: chdiff.ColumnClauses{TTL: "ts + toIntervalDay(30)"},
			}},
			statements: []string{"ALTER TABLE `events` MODIFY COLUMN `payload` String TTL ts + toIntervalDay(30)"},
			severity:   safety.Destructive, reason: setTTL,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			parent := &ast.AlterTableNode{Name: "events", Operations: []ast.AlterOperation{&ast.ExtensionAlterOperation{Payload: test.op}}}

			assessments, err := safety.AssessRendered(t.Context(), must.Must(builtin.New()), []ast.Node{parent}, "clickhouse")

			c.Assert(err, qt.IsNil)
			c.Assert(assessments, qt.HasLen, len(test.statements))
			for i, statement := range test.statements {
				c.Assert(assessments[i].Statement, qt.Equals, statement)
				c.Assert(assessments[i].Severity, qt.Equals, test.severity)
				c.Assert(assessments[i].Reason, qt.Equals, test.reason)
			}
		})
	}
}

func TestClickHouseTTLRefusesMalformedPayloadWithoutPartialSQL(t *testing.T) {
	before := &chschema.ObservedTable{Engine: "MergeTree", TTL: "created_at + INTERVAL 7 DAY"}
	blank := before.Desired()
	blank.TTL.Value = " \t\n"
	for _, payload := range []*chast.AlterStorage{
		nil, {}, {Change: chdiff.Table{Before: before, After: blank}},
	} {
		c := qt.New(t)
		parent := &ast.AlterTableNode{Name: "events", Operations: []ast.AlterOperation{
			&ast.AddColumnOperation{Column: ast.NewColumn("extra", "Int64")},
			&ast.ExtensionAlterOperation{Payload: payload},
		}}
		for _, visitor := range []renderer.RenderVisitor{clickhouse.New(), must.Must(builtin.NewRenderer("clickhouse"))} {
			sql, err := visitor.Render(parent)
			c.Assert(err, qt.IsNotNil)
			c.Assert(sql, qt.Equals, "")
		}
	}
}

func TestClickHouseTTLNonownersRefuseWithoutPartialSQL(t *testing.T) {
	payload := clickhouseTTLFixture().payload
	for _, dialect := range []string{"postgres", "cockroachdb", "mysql", "mariadb", "sqlite", "sqlserver", "oracle"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			parent := &ast.AlterTableNode{Name: "events", Operations: []ast.AlterOperation{
				&ast.AddColumnOperation{Column: ast.NewColumn("extra", "INTEGER")},
				&ast.ExtensionAlterOperation{Payload: payload},
			}}
			sql, err := builtin.RenderSQL(dialect, parent)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(sql, qt.Equals, "")
		})
	}
}
