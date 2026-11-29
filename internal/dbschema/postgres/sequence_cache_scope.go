package postgres

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
)

// readsCacheScope reports whether the server keeps a sequence's cache per
// node or per session, as CockroachDB does; see [Reader.cachesPerSession].
func (r *Reader) readsCacheScope(cache int64) bool {
	return r.dialect == platform.CockroachDB && cache > 1
}

// readSequenceCacheScopes sets [catalog.Sequence.CachePerSession] on each
// sequence of schemaName that the server caches per session.
func (r *Reader) readSequenceCacheScopes(ctx context.Context, schemaName string, sequences []catalog.Sequence) error {
	for i := range sequences {
		if sequences[i].Cache == nil || !r.readsCacheScope(*sequences[i].Cache) {
			continue
		}
		perSession, err := r.cachesPerSession(ctx, schemaName, sequences[i].Name, *sequences[i].Cache)
		if err != nil {
			return err
		}
		sequences[i].CachePerSession = perSession
	}
	return nil
}

// cachesPerSession reports whether the CockroachDB sequence schema.name keeps
// its cache of cache values per session.
//
// CockroachDB v26.4.1 keeps two caches for a sequence: one per node, which
// CACHE n and PER NODE CACHE n set, and one per session, which PER SESSION
// CACHE n sets and which is the one in effect while it is above 1.
// pg_sequences.cache_size reads the cache in effect, and no catalog column
// says which one that is. SHOW CREATE SEQUENCE ends with it: `PER SESSION
// CACHE 5;` or `PER NODE CACHE 10;`. Only the end is matched, because a quoted
// sequence name earlier in the statement may hold the same words.
func (r *Reader) cachesPerSession(ctx context.Context, schema, name string, cache int64) (bool, error) {
	query := "SELECT create_statement FROM [SHOW CREATE SEQUENCE " + quoteIdent(schema) + "." + quoteIdent(name) + "]"
	var statement string
	if err := r.db.QueryRowContext(ctx, query).Scan(&statement); err != nil {
		return false, fmt.Errorf("failed to read the cache scope of sequence %s.%s: %w", schema, name, err)
	}
	return strings.HasSuffix(strings.TrimSpace(statement), fmt.Sprintf(" PER SESSION CACHE %d;", cache)), nil
}
