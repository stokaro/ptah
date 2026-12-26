package sqlschema

import (
	"ptah.run/core/schemamodel"
	"ptah.run/internal/indexkey"
)

// A CREATE INDEX key list element is more than a column name: package indexkey
// has PostgreSQL's grammar of one, and Ptah's own PostgreSQL renderer writes
// every suffix of it. The
// SQL frontend keeps each element as one opaque string, so a converter that
// classifies anything not a bare identifier as an EXPRESSION reads a file Ptah
// has just written back with the suffix glued to the key. Measured on live
// PostgreSQL 17.10, a database holding
//
//	CREATE INDEX i ON t USING gist (tsv tsvector_ops (siglen = 64))
//
// inspected to `USING gist ("tsv" tsvector_ops(siglen=64))`, and diffing the
// database against that very file planned
//
//	DROP INDEX IF EXISTS "i";
//	CREATE INDEX IF NOT EXISTS "i" ON "t" USING gist (("tsv" tsvector_ops(siglen=64)));
//
// -- a rebuild of an identical index whose CREATE psql refuses with `syntax
// error at or near "tsvector_ops"`, so applying the plan dropped the index and
// put nothing back. The same shape hit `("code" text_pattern_ops)`,
// `("created_at" DESC NULLS LAST)` and `("score" NULLS FIRST)`, which is the
// class: every index key suffix the renderer can write, the SQL surface could
// not read.
//
// The decomposition is deliberately all-or-nothing per key list. An element it
// does not fully understand leaves the whole list on the opaque path, and a
// list where nothing carries a suffix is left there too, so one element's
// suffix cannot change how the rest of the list converts.

// decomposeIndexKeyList converts raw key list elements into structured parts.
//
// It reports nil unless every element decomposes AND at least one of them
// carries a suffix the element text alone cannot express. Both halves matter: a
// partial conversion would silently re-quote or reorder keys nothing asked it
// to touch, and converting a plain key list would change how existing documents
// render for no gain.
func decomposeIndexKeyList(columns []string, sourcePlatform string) []schemamodel.IndexPart {
	parts := make([]schemamodel.IndexPart, 0, len(columns))
	suffixed := false
	for _, column := range columns {
		keys, hasSuffix, ok := indexkey.Read(column, sourcePlatform)
		if !ok {
			return nil
		}
		suffixed = suffixed || hasSuffix
		for _, key := range keys {
			part := schemamodel.IndexPart{
				Expr: key.Expr, Collation: key.Collation, Operator: key.Operator,
				Sharding: key.Sharding, Desc: key.Desc, NullsOrder: key.NullsOrder,
			}
			if key.Column != "" {
				part.Name = normalizeSQLIdentifier(sourcePlatform, key.Column)
			}
			parts = append(parts, part)
		}
	}
	if !suffixed {
		return nil
	}
	return parts
}
