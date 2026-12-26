// Package postgrescomparison holds the rules PostgreSQL gives the shared
// schema comparison ([schemacomparison.Rules]): how an index definition and a
// generated column's expression read on PostgreSQL. The built-in runtime
// registers them on its PostgreSQL target, so the shared comparison holds no
// PostgreSQL knowledge of its own.
package postgrescomparison

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/indexkey"
	"ptah.run/internal/normalize"
	"ptah.run/internal/pgindexstorage"
)

// Rules returns PostgreSQL's comparison rules.
func Rules() schemacomparison.Rules {
	return schemacomparison.Rules{Indexes: Indexes{}, GeneratedExpressions: GeneratedExpressions{}}
}

// Indexes compares PostgreSQL index definitions.
//
// Registering the rules has the shared comparison compare the definition the
// reader reports: the uniqueness, each key's column or expression and its
// direction, the INCLUDE columns, and the options below. Measured on
// PostgreSQL 17.10 against the pinned community binary v1.3.0, each of these
// pairs made `schema diff` report "Schemas are synced" while comparing the
// name alone, where the pinned binary planned DROP INDEX and CREATE INDEX
// (stokaro/ptah#1272):
//
//	USING btree (value)        -> USING hash (value)
//	USING gin (tsv)            -> USING gist (tsv)
//	(value)                    -> (value text_pattern_ops)   and the reverse
//	(value)                    -> (value DESC)
//	(value)                    -> (value NULLS FIRST)
//	(value DESC)               -> (value DESC NULLS LAST)
//	(value)                    -> (value COLLATE "C")        and the reverse
//	(a) INCLUDE (b)            -> (a) INCLUDE (c), added, and removed
//	(a)                        -> (lower(a))                 and the reverse
//	(lower(a))                 -> (upper(a))
//	(value)                    -> UNIQUE (value)
//	(a)                        -> (b)
//
// PostgreSQL alters none of them in place: there is no ALTER INDEX form for
// the access method, the key list, an operator class, a key's sort or NULLS
// ordering, or the INCLUDE payload. A changed definition is therefore a DROP
// INDEX and a CREATE INDEX, which is the transition the pinned binary plans
// and the one the server accepts.
type Indexes struct{}

// OptionsEqual reports whether a PostgreSQL index has the access method, the
// storage parameters, and each key the operator class, NULLS ordering and
// collation, declared for it.
func (Indexes) OptionsEqual(desired schemamodel.Index, current catalog.Index) bool {
	return accessMethod(desired.Type) == accessMethod(current.Method) &&
		!storageParamsChanged(desired, current.StorageParams) &&
		indexkey.SameKeys(desired, current, platform.Postgres)
}

// RenameCarries reports that a PostgreSQL index carries no facet through a
// rename, so an index with a facet is dropped and built again rather than
// renamed.
func (Indexes) RenameCarries(schemaext.Kind) bool {
	return false
}

// defaultAccessMethod is the method PostgreSQL uses when CREATE INDEX carries
// no USING clause.
const defaultAccessMethod = "btree"

// accessMethod reduces an access method to a comparison key.
//
// The two sides spell it differently by construction: an annotation or HCL
// source writes BTREE/GIN, while the reader reports pg_am.amname verbatim,
// which PostgreSQL spells btree/gin. An absent method is the default one, so
// `USING btree (x)` and `(x)` are the same index and must not churn.
func accessMethod(method string) string {
	normalized := strings.ToLower(strings.TrimSpace(method))
	if normalized == "" {
		return defaultAccessMethod
	}
	return normalized
}

// storageParamsChanged compares the WITH (...) storage parameters.
//
// The reader records every parameter the server holds, and a SQL file can
// state every one, so there a parameter on one side alone is a difference. A
// source that has no place for a parameter says nothing about it
// ([schemamodel.IndexUnstated]): the live one stays, or a document inspected
// from this database would plan a rebuild that drops it. Such a source still
// states the parameters of [pgindexstorage.HasCompatibleSlot].
//
// The values are compared as the two sides spell them, with case and space
// normalized. PostgreSQL reports pg_class.reloptions as `pages_per_range=32`
// and every writing surface in the chain spells integers the same way, so there
// is no unit or default resolution to do here -- an absent parameter means the
// server's own default, and both sides say so by omitting it.
func storageParamsChanged(desired schemamodel.Index, current map[string]string) bool {
	for name, value := range desired.StorageParams {
		held, ok := current[name]
		if !ok || !strings.EqualFold(strings.TrimSpace(value), strings.TrimSpace(held)) {
			return true
		}
	}
	for name := range current {
		_, declared := desired.StorageParams[name]
		if !declared && (!desired.Unstated.StorageParams || pgindexstorage.HasCompatibleSlot(name)) {
			return true
		}
	}
	return false
}

// GeneratedExpressions reads the expression of a PostgreSQL generated column.
//
// PostgreSQL stores a parse tree and prints it back: with the casts its parser
// inserted, each name parenthesized or quoted as it chooses, and its own
// spacing. A declaration is written without them, so both sides are reduced
// to the expression with the casts removed and the catalog's spelling folded.
type GeneratedExpressions struct{}

// Spelling returns expression without its `::type` casts, folded the way a
// catalog reprints an expression ([normalize.CatalogExpression]), with quoted
// text ended as PostgreSQL's descriptor states. Only a single quote opens a
// string on PostgreSQL; a double-quoted token is a name. A backslash escapes
// the next byte only in an E'...' string, so `'p\'` is a whole string and the
// text after it is read as SQL.
func (GeneratedExpressions) Spelling(expression string) string {
	quoting := normalize.QuotingOf(platform.Postgres)
	return normalize.CatalogExpression(stripTypeCasts(expression, quoting), quoting)
}

// stripTypeCasts removes every `::type` cast outside quoted text, the type's
// own parenthesized arguments included.
func stripTypeCasts(expression string, quoting normalize.Quoting) string {
	var b strings.Builder
	for i := 0; i < len(expression); i++ {
		switch {
		case expression[i] == '"' || quoting.OpensString(expression, i):
			end := quoting.QuotedEnd(expression, i)
			b.WriteString(expression[i : end+1])
			i = end
		case strings.HasPrefix(expression[i:], "::"):
			i = normalize.CastEnd(expression, i) - 1
		default:
			b.WriteByte(expression[i])
		}
	}
	return b.String()
}
