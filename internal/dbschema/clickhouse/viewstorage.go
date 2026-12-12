package clickhouse

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/lexer"
)

// viewStorages reads the storage of each materialized view of database
// dbName the read returns. statements holds each view's create_table_query,
// in the same order. The
// first result holds, for each view, the table a TO clause sends its rows to,
// and nil for a view stored the way Ptah creates one, `ENGINE = MergeTree
// ORDER BY tuple()`; the second records each view stored any other way.
//
// Ptah's model of a view's own storage is that one clause: the renderer
// creates every view without a target with it, and a description of a read
// writes it too. Without the limit, a view the server stores with
// `ENGINE = MergeTree ORDER BY c` reads back as `ORDER BY tuple()`, and a
// comparison against that description reports the database synchronized, so
// the real storage is lost without a word. Each such view is an
// unrepresentable subject of [chschema.ViewStorageKind], and the reason names
// the clause the server stores. A target is modeled: a description writes it
// back, and a comparison compares it.
//
// The clause comes from create_table_query, the one column that holds it:
// system.tables reports both forms with engine MaterializedView and the same
// as_select. Measured on 24.10 and 26.9, the stored statement writes the
// storage after the column list and before an optional DEFINER, SQL SECURITY
// and COMMENT, and the server adds `SETTINGS index_granularity = 8192` to an
// engine that states no settings, so that setting alone is still Ptah's
// storage. Measured on 26.11, CREATE MATERIALIZED VIEW mv TO dst AS SELECT id
// FROM src is stored as `CREATE MATERIALIZED VIEW db.mv TO db.dst (`id`
// Int32) AS SELECT id FROM db.src`: the target qualified by its database,
// which the read leaves out when it is the view's own.
func viewStorages(dbName string, views []catalog.MaterializedView, statements []string) ([]*chschema.ObservedViewStorage, []schemaext.SubjectCoverage) {
	identities := objectidentity.NewBuilder(identifier.ForDialect(platform.ClickHouse))
	targets := make([]*chschema.ObservedViewStorage, len(views))
	var limits []schemaext.SubjectCoverage
	for i, view := range views {
		target, reason, described := viewStorageReason(statements[i], dbName)
		if described {
			targets[i] = target
			continue
		}
		limits = append(limits, schemaext.SubjectCoverage{
			Kind: chschema.ViewStorageKind, Subject: identities.SchemaScopedParts(objectidentity.KindMatView, view.Schema, view.Name),
			Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: reason},
		})
	}
	return targets, limits
}

// viewStorageReason reads the storage of a stored CREATE MATERIALIZED VIEW of
// a view in database viewSchema: the table it sends its rows to, nil for a view that
// keeps them the way Ptah creates a view, and otherwise why the read cannot
// describe its storage.
func viewStorageReason(statement, viewSchema string) (*chschema.ObservedViewStorage, string, bool) {
	clause, engine := storedViewStorage(statement)
	switch {
	case clause == "":
		return nil, "the storage clause of the stored CREATE statement could not be read", false
	case !engine:
		target, ok := storedViewTarget(strings.TrimPrefix(clause, "TO "), viewSchema)
		if !ok {
			return nil, fmt.Sprintf("the target of %s could not be read", clause), false
		}
		return &chschema.ObservedViewStorage{ViewTarget: target}, "", true
	case defaultViewStorage(strings.TrimSpace(strings.TrimPrefix(clause, "ENGINE ="))):
		return nil, "", true
	default:
		return nil, fmt.Sprintf("the view stores its rows with %s, which Ptah does not model", clause), false
	}
}

// storedViewTarget reads the table a stored TO clause names, `table` or
// `database.table`, each part bare or quoted. A database equal to viewSchema
// is left out.
func storedViewTarget(text, viewSchema string) (chschema.ViewTarget, bool) {
	var parts []string
	for i, token := range engineFullTokens(text) {
		switch {
		case i%2 == 1 && token.MatchOperatorValue("."):
		case i%2 == 0 && (token.Type == lexer.TokenIdentifier || token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`)):
			part := token.Value
			if unquoted, ok := chcolumn.UnquoteIdentifier(part); ok {
				part = unquoted
			}
			parts = append(parts, part)
		default:
			return chschema.ViewTarget{}, false
		}
	}
	var target chschema.ViewTarget
	switch len(parts) {
	case 1:
		target = chschema.ViewTarget{Table: parts[0]}
	case 2:
		target = chschema.ViewTarget{Schema: parts[0], Table: parts[1]}
	default:
		return chschema.ViewTarget{}, false
	}
	if target.Schema == viewSchema {
		target.Schema = ""
	}
	return target, chschema.ValidateViewTarget(&target) == nil
}

// storedViewStorage returns the storage clause of a stored CREATE MATERIALIZED
// VIEW, `ENGINE = <engine and its clauses>` or `TO <table>`, and whether it is
// an engine. It returns an empty clause when the statement has neither before
// the AS that begins the query.
func storedViewStorage(statement string) (string, bool) {
	tokens := engineFullTokens(statement)
	depth := 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth != 0, objectNamePart(tokens, i):
		case token.MatchIdentifierValue("AS"):
			return "", false
		case token.MatchIdentifierValue("TO") && i+1 < len(tokens):
			return "TO " + strings.TrimSpace(statement[tokens[i+1].Start:tokens[viewClauseEnd(tokens, i+1, true)].Start]), false
		case token.MatchIdentifierValue("ENGINE") && i+2 < len(tokens) && tokens[i+1].MatchOperatorValue("="):
			return "ENGINE = " + strings.TrimSpace(statement[tokens[i+2].Start:tokens[viewClauseEnd(tokens, i+2, false)].Start]), true
		}
	}
	return "", false
}

// objectNamePart reports whether tokens[i] is part of an object's name rather
// than a keyword: a part of a qualified name, or the name a statement gives
// right after VIEW. The server stores a view or database named to without
// quotes on 24.10 and 26.11, and one named as on 24.10:
// `CREATE MATERIALIZED VIEW db.to (...) ENGINE = ...` and
// `CREATE MATERIALIZED VIEW to.mv (...) ENGINE = ...`. A keyword match alone
// reads that name as the TO of the storage clause, and the cleanup then
// treats a view that owns storage as a view with a target.
func objectNamePart(tokens []lexer.Token, i int) bool {
	return i > 0 && (tokens[i-1].MatchOperatorValue(".") || tokens[i-1].MatchIdentifierValue("VIEW")) ||
		i+1 < len(tokens) && tokens[i+1].MatchOperatorValue(".")
}

// viewClauseEnd returns the index of the first token after a storage clause
// that begins at start: the AS before the query, or a DEFINER, SQL SECURITY or
// COMMENT clause, outside parentheses. A TO target also ends at the column
// list the server writes after it. A statement with none of them has no query,
// which a stored view always has, so the scan stops at the last token.
func viewClauseEnd(tokens []lexer.Token, start int, target bool) int {
	depth := 0
	for i := start; i < len(tokens); i++ {
		token := tokens[i]
		next := func(match func(lexer.Token) bool) bool { return i+1 < len(tokens) && match(tokens[i+1]) }
		switch {
		case depth == 0 && target && token.MatchOperatorValue("("):
			return i
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth != 0, objectNamePart(tokens, i):
		case token.MatchIdentifierValue("AS"),
			token.MatchIdentifierValue("DEFINER") && next(func(t lexer.Token) bool { return t.MatchOperatorValue("=") }),
			token.MatchIdentifierValue("SQL") && next(func(t lexer.Token) bool { return t.MatchIdentifierValue("SECURITY") }),
			token.MatchIdentifierValue("COMMENT") && next(func(t lexer.Token) bool { return t.Type == lexer.TokenString }):
			return i
		}
	}
	return len(tokens) - 1
}

// defaultViewStorage reports whether an engine and its clauses are the
// storage Ptah creates a view with: MergeTree sorted by tuple(), with no other
// clause and no setting but the index_granularity = 8192 the server adds.
func defaultViewStorage(engine string) bool {
	clauses := parseEngineFull(engine)
	return slices.Equal(tokenValues(clauses.Engine), []string{"MergeTree"}) &&
		slices.Equal(tokenValues(clauses.OrderBy), []string{"tuple", "(", ")"}) &&
		clauses.PartitionBy == "" && clauses.PrimaryKey == "" && clauses.SampleBy == "" && clauses.TTL == "" &&
		(clauses.Settings == "" || slices.Equal(tokenValues(clauses.Settings), []string{"index_granularity", "=", "8192"}))
}

func tokenValues(text string) []string {
	var values []string
	for _, token := range engineFullTokens(text) {
		values = append(values, token.Value)
	}
	return values
}
