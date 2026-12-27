package dbexprprobe

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"ptah.run/config"
	"ptah.run/internal/probetext"
)

// IndexExpressionProbe is one declared index whose expression or predicate
// needs the target server's own spelling.
type IndexExpressionProbe struct {
	// Key identifies the index to the caller and is never sent to the server.
	Key string
	// Table is the bare name of the table the index is on, as the server stores
	// it. The probe table takes that name, so a declaration naming its own
	// table resolves; see [newProbeRelation]. Empty keeps a numbered name.
	Table string
	// Schema is the schema that holds Table, as the server stores it. The probe
	// takes it out where the expression or the predicate writes it in front of
	// Table and a column; see [ownSchemaStripped]. Empty strips nothing.
	Schema string
	// Columns are the columns of the table the index is on, from the LIVE read.
	Columns []CheckProbeColumn
	// Expressions are the keys of the index that are expressions, in key
	// order. Empty for an index over plain columns, and Parts is then what
	// those columns are.
	Expressions []string
	Parts       []string
	// Predicate is the declared WHERE clause, empty for a full index.
	Predicate string
	// Object names the index in a warning, such as `index idx_lower_code on
	// items`. It is never sent to the server.
	Object string
}

// ResolveIndexExpressions asks the connected server to normalize each declared
// index's expression and predicate.
//
// The third object with the same rewrite. Measured on 17.11, `lower(code)` over
// a varchar column is stored as `lower((code)::text)`, and a partial index's
// `unit >= 0` over numeric as `(unit >= (0)::numeric)`, so an index nobody had
// touched was dropped and rebuilt on every run (stokaro/ptah#2047). A
// connection pinned to a session with a transaction open returns nil, for the
// reason the package documentation gives.
func ResolveIndexExpressions(
	ctx context.Context,
	conn Session,
	probes []IndexExpressionProbe,
) (map[string]config.IndexExpression, error) {
	if conn == nil {
		return nil, fmt.Errorf("resolve index expressions: database connection is nil")
	}
	if len(probes) == 0 {
		return nil, nil
	}
	if !isPostgresFamily(conn.Info().Dialect) {
		return nil, nil
	}
	return resolveProbes(ctx, conn, conn.Info().Dialect, "resolve index expressions", probes,
		func(probe IndexExpressionProbe) (string, string) { return probe.Key, probe.Object },
		resolveOneIndexExpression)
}

func resolveOneIndexExpression(
	ctx context.Context,
	tx *sql.Tx,
	dialect string,
	index int,
	probe IndexExpressionProbe,
) (config.IndexExpression, error) {
	predicate := strings.TrimSpace(probe.Predicate)
	if (len(probe.Expressions) == 0 && predicate == "") || len(probe.Columns) == 0 {
		return config.IndexExpression{}, nil
	}

	relation := newProbeRelation(probe.Table, "ptah_index_probe", index, dialect)
	where := ownSchemaStripped(predicate, probe.Schema, probe.Table)
	keys := quoteProbeParts(probe.Parts)
	fragments := []string{strings.Join(keys, ", "), where}
	if len(probe.Expressions) > 0 {
		keys, fragments = keys[:0], fragments[1:]
		for _, expression := range probe.Expressions {
			over := ownSchemaStripped(strings.TrimSpace(expression), probe.Schema, probe.Table)
			fragments = append(fragments, over)
			keys = append(keys, "("+over+"\n)")
		}
	}
	if len(keys) == 0 {
		return config.IndexExpression{}, nil
	}
	if err := probetext.Fragments(dialect, fragments...); err != nil {
		return config.IndexExpression{}, err
	}
	const probeIndex = "ptah_index_probe_idx"
	create := fmt.Sprintf("CREATE INDEX %s ON %s (%s\n)", probeIndex, relation.name, strings.Join(keys, ", "))
	if predicate != "" {
		create += fmt.Sprintf(" WHERE (%s\n)", where)
	}
	statements := relation.statements(
		fmt.Sprintf("CREATE TEMPORARY TABLE %s (%s)", relation.name, checkProbeColumnList(probe.Columns)),
		create,
	)

	// Each expression is read with `pg_get_indexdef` for its key, and the predicate
	// with `pg_get_expr`, because that is what the reader asks of a live index.
	// The two print the same tree differently: measured on 17.11,
	// `pg_get_expr(indexprs, …)` answers `lower((code)::text)` and
	// `pg_get_indexdef(oid, 1, true)` answers `lower(code::text)`, and a probe
	// that used the first would put a paren between two spellings of one index.
	// Match the probe's own index: on CockroachDB the temporary table also
	// has a primary index on an implicit rowid.
	const query = `
		SELECT COALESCE((
		           SELECT json_agg(pg_get_indexdef(i.indexrelid, keys.position::integer, true) ORDER BY keys.position)::text
		           FROM generate_series(1, $2::integer) AS keys(position)
		       ), '[]'),
		       COALESCE(pg_get_expr(i.indpred, i.indrelid), '')
		FROM pg_index i
		JOIN pg_class index_relation ON index_relation.oid = i.indexrelid
		WHERE i.indrelid = $1::regclass AND index_relation.relname = $3`

	// A probe over plain columns has column names for keys, which offer no
	// replacement for anything the declaration holds.
	var answer config.IndexExpression
	var spelled string
	ok, err := runProbe(ctx, tx, "resolve index expressions", probe.Key, "ptah_index_probe", postgresSavepoints,
		statements, func(ctx context.Context, tx *sql.Tx) error {
			return tx.QueryRowContext(ctx, query, relation.regclass, len(probe.Expressions), probeIndex).
				Scan(&spelled, &answer.Predicate)
		})
	if err != nil || !ok {
		return config.IndexExpression{}, err
	}
	if err := json.Unmarshal([]byte(spelled), &answer.Expressions); err != nil {
		return config.IndexExpression{}, fmt.Errorf("resolve index expressions: read the keys of %s: %w", probe.Object, err)
	}
	answer.Resolved = true
	return answer, nil
}

// quoteProbeParts quotes each plain column an index is over.
func quoteProbeParts(parts []string) []string {
	quoted := make([]string, 0, len(parts))
	for _, part := range parts {
		quoted = append(quoted, quoteCheckProbeIdentifier(part))
	}
	return quoted
}
