package chrender

import (
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/internal/chkey"
)

func validateColumnStorage(ctx renderer.ExtensionContext, op *chast.ModifyColumnStorage) error {
	if ctx.Target != platform.ClickHouse {
		return fmt.Errorf("%w: ClickHouse column storage operation on %q", ptaherr.ErrUnsupportedDialect, ctx.Target)
	}
	return op.Validate()
}

// renderColumnStorage writes one MODIFY COLUMN per clause that changes, the
// codec first. Each keeps the type, default, comment and the other clause.
func renderColumnStorage(ctx renderer.ExtensionContext, op *chast.ModifyColumnStorage) ([]string, error) {
	table, column := quoteTable(ctx.Parent.Name), quoteName(op.Column)
	var statements []string
	if change := op.Change; change.CodecChanges() {
		clause := "REMOVE CODEC"
		if change.After.Codec != "" {
			clause = "CODEC(" + change.After.Codec + ")"
		}
		statements = append(statements, fmt.Sprintf("ALTER TABLE %s MODIFY COLUMN %s %s;", table, column, clause))
	}
	if change := op.Change; change.TTLChanges() {
		clause := "REMOVE TTL"
		if op.SetsTTL() {
			if err := chkey.RefuseNullSafeComparison(ctx.Capabilities, fmt.Sprintf("the TTL of column %q", op.Column), change.After.TTL); err != nil {
				return nil, err
			}
			clause = op.Type + " TTL " + change.After.TTL
		}
		statements = append(statements, fmt.Sprintf("ALTER TABLE %s MODIFY COLUMN %s %s;", table, column, clause))
	}
	return statements, nil
}
