package dbexprprobe

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"ptah.run/config"
	"ptah.run/core/platform"
	"ptah.run/internal/probetext"
	"ptah.run/internal/probetx"
)

// Bound the number of temporary relations and locks each savepoint holds.
// Each CREATE still goes through the single-statement protocol separately.
const probeBatchSize = 48

func batchPostgres(dialect string, count int) bool {
	described, ok := platform.Lookup(dialect)
	return ok && described.Comparison.BatchExpressionProbes && count > 1
}

func relationArgs(tables []any) string {
	marks := make([]string, len(tables))
	for i := range tables {
		marks[i] = "$" + strconv.Itoa(i+1) + "::text::regclass"
	}
	return strings.Join(marks, ",")
}

// A batch that PostgreSQL refuses supplies no answers. The individual probe
// path retries those declarations, including its per-column diagnostics.
func columnBatch(ctx context.Context, tx *sql.Tx, dialect string, probes []ColumnSpellingProbe, answers map[string]config.ColumnSpelling) (bool, error) {
	statements := make([]string, len(probes))
	tables := make([]any, len(probes))
	keys := make([]map[string]string, len(probes))
	for i, probe := range probes {
		if probetext.Statement(dialect, probe.Statement) != nil {
			return false, nil
		}
		statements[i], tables[i] = probe.Statement, probe.Table
		keys[i] = make(map[string]string, len(probe.Columns))
		for _, col := range probe.Columns {
			keys[i][col.Name] = col.Key
		}
	}
	batch := make(map[string]config.ColumnSpelling)
	refused, err := runRefusableProbe(ctx, tx, "resolve column spellings", probes[0].Table, "ptah_column_probe", postgresSavepoints, statements, func(ctx context.Context, tx *sql.Tx) error {
		// #nosec G202 -- Only numbered bind markers enter the query.
		query := `SELECT r.ordinality, a.attname, format_type(a.atttypid, a.atttypmod), COALESCE(pg_get_expr(d.adbin, d.adrelid), '')
 FROM unnest(ARRAY[` + relationArgs(tables) + `]) WITH ORDINALITY AS r(rel,ordinality)
 JOIN pg_attribute a ON a.attrelid=r.rel
 LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
 WHERE a.attnum>0 AND NOT a.attisdropped`
		rows, err := tx.QueryContext(ctx, query, tables...)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var pos int
			var name, typ, def string
			if err := rows.Scan(&pos, &name, &typ, &def); err != nil {
				return err
			}
			if pos < 1 || pos > len(keys) {
				return fmt.Errorf("unexpected probe table position %d", pos)
			}
			if key, ok := keys[pos-1][name]; ok {
				batch[key] = config.ColumnSpelling{Type: strings.TrimSpace(typ), Default: strings.TrimSpace(def), Resolved: true}
			}
		}
		return rows.Err()
	})
	if err != nil {
		return false, err
	}
	if err := probetx.Check(ctx); err != nil {
		return false, err
	}
	if refused != nil {
		return false, nil
	}
	maps.Copy(answers, batch)
	return true, nil
}

type tableChecks struct {
	relation    probeRelation
	schema      string
	columns     []CheckProbeColumn
	constraints []string
}

// Keep the table name for qualified references. Same-named relations in
// different schemas cannot share a temporary namespace.
func prepareChecks(dialect string, probes []CheckExpressionProbe) ([]string, []any, map[string]string) {
	var groups []tableChecks
	positions := make(map[string]int)
	keys := make(map[string]string)
	for i, probe := range probes {
		expression := ownSchemaStripped(strings.TrimSpace(probe.Expression), probe.Schema, probe.Table)
		if expression == "" || len(probe.Columns) == 0 || probetext.Fragment(dialect, expression) != nil {
			return nil, nil, nil
		}
		relation := newProbeRelation(probe.Table, "ptah_check_probe", i, dialect)
		pos, found := positions[relation.regclass]
		if !found {
			pos = len(groups)
			positions[relation.regclass] = pos
			groups = append(groups, tableChecks{relation: relation, schema: probe.Schema, columns: probe.Columns})
		}
		group := &groups[pos]
		if group.schema != probe.Schema || !slices.Equal(group.columns, probe.Columns) {
			return nil, nil, nil
		}
		name := "ptah_check_" + strconv.Itoa(i)
		keys[name] = probe.Key
		group.constraints = append(group.constraints, fmt.Sprintf("CONSTRAINT %s CHECK (%s\n)", name, expression))
	}
	statements := []string{searchPathWithTempLast}
	tables := make([]any, len(groups))
	for i, group := range groups {
		tables[i] = group.relation.regclass
		statements = append(statements, fmt.Sprintf("CREATE TEMPORARY TABLE %s (%s, %s)", group.relation.name, checkProbeColumnList(group.columns), strings.Join(group.constraints, ", ")))
	}
	return statements, tables, keys
}

func checkBatch(ctx context.Context, tx *sql.Tx, dialect string, probes []CheckExpressionProbe, answers map[string]config.CheckExpression) (bool, error) {
	statements, tables, keys := prepareChecks(dialect, probes)
	if len(statements) == 0 {
		return false, nil
	}
	batch := make(map[string]config.CheckExpression)
	refused, err := runRefusableProbe(ctx, tx, "resolve check expressions", probes[0].Key, "ptah_check_probe", postgresSavepoints, statements, func(ctx context.Context, tx *sql.Tx) error {
		// #nosec G202 -- Only numbered bind markers enter the query.
		query := `SELECT c.conname, COALESCE(pg_get_expr(c.conbin, c.conrelid), '')
 FROM pg_constraint c
 WHERE c.contype='c' AND c.conrelid IN (` + relationArgs(tables) + `)`
		rows, err := tx.QueryContext(ctx, query, tables...)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var name, expr string
			if err := rows.Scan(&name, &expr); err != nil {
				return err
			}
			if key, ok := keys[name]; ok {
				batch[key] = config.CheckExpression{Resolved: true, Expression: strings.TrimSpace(expr)}
			}
		}
		return rows.Err()
	})
	if err != nil {
		return false, err
	}
	if err := probetx.Check(ctx); err != nil {
		return false, err
	}
	if refused != nil || len(batch) != len(keys) {
		return false, nil
	}
	maps.Copy(answers, batch)
	return true, nil
}

func resolvePostgresChecks(ctx context.Context, conn Session, probes []CheckExpressionProbe) (map[string]config.CheckExpression, error) {
	answers := make(map[string]config.CheckExpression)
	var fallback []CheckExpressionProbe
	dialect := conn.Info().Dialect
	ran, err := conn.WithRolledBackTransaction(ctx, "resolve check expressions", func(ctx context.Context, tx *sql.Tx) error {
		for group := range slices.Chunk(probes, probeBatchSize) {
			ok, err := checkBatch(ctx, tx, dialect, group, answers)
			if err != nil {
				return err
			}
			if !ok {
				fallback = append(fallback, group...)
			}
		}
		return nil
	})
	if err != nil || !ran {
		return nil, err
	}
	if len(fallback) > 0 {
		individual, err := resolveProbes(ctx, conn, dialect, "resolve check expressions", fallback,
			func(p CheckExpressionProbe) (string, string) { return p.Key, p.Object }, resolveOnePostgresCheckExpression)
		if err != nil {
			return nil, err
		}
		maps.Copy(answers, individual)
	}
	return answers, nil
}
