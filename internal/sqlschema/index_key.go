package sqlschema

import (
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/collatedkey"
	"ptah.run/internal/indexkey"
)

// A CREATE INDEX key list element is more than a column name: package indexkey
// has PostgreSQL's grammar of one, and Ptah's own PostgreSQL renderer writes
// every suffix of it. The SQL frontend keeps each element as one opaque string, so a converter that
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
// Each element decomposes on its own. One that is not understood whole keeps
// its text, and a list where nothing carries a suffix stays on the opaque path.

// decomposeIndexKeyList converts raw key list elements into structured parts.
//
// It reports nil unless at least one of them carries a suffix the element text
// alone cannot express: converting a plain key list would change how existing
// documents render for no gain. An element that does not decompose is a part
// that holds its text, as the read of a database gives it, so it does not take
// the direction of its neighbor into a text.
func decomposeIndexKeyList(columns []string, sourcePlatform string) []schemamodel.IndexPart {
	parts := make([]schemamodel.IndexPart, 0, len(columns))
	suffixed := false
	for _, column := range columns {
		if key, ok := collatedkey.Read(sourcePlatform, column); ok {
			parts = append(parts, schemamodel.IndexPart{Expr: key.Text, Desc: key.Desc})
			continue
		}
		keys, hasSuffix, ok := indexkey.Read(column, sourcePlatform)
		if !ok {
			parts = append(parts, schemamodel.IndexPart{Expr: column})
			continue
		}
		// A list of names has no place for NULL either: read as a name, it is
		// a column the table does not have.
		suffixed = suffixed || hasSuffix || strings.EqualFold(keys[0].Expr, "NULL")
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
