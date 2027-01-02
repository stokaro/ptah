package schemalineage

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/tableref"
)

// deriveView resolves one view body into edges, or records why it could not.
//
// The shape it resolves is the one that carries most real lineage: a select
// list over a single FROM source, with columns named plainly or aliased. Every
// other shape becomes an [Undecided] naming what stopped it, because a view
// whose dependencies were not resolved must not be indistinguishable from a
// view with none.
func deriveView(name, body string, materialized bool, columns columnIndex, reading bodyReading) Result {
	undecided := func(reason string) Result {
		return Result{Undecided: []Undecided{{View: name, Reason: reason, Materialized: materialized}}}
	}
	tokens := tokenize(body, reading)
	if len(tokens) == 0 {
		return undecided("the body is empty")
	}
	selectStart, fromStart, err := selectAndFrom(tokens, reading)
	if err != nil {
		return undecided(err.Error())
	}
	source, err := singleSource(tokens, fromStart, reading)
	if err != nil {
		return undecided(err.Error())
	}
	resolved, key, ok := columns.resolve(source.table)
	if !ok {
		return undecided(fmt.Sprintf("the source %q names tables in several schemas", source.table))
	}
	source.table, source.columnsKey = resolved, key
	if selectStart > 3 && tokens[1].MatchIdentifierValue("distinct") && tokens[2].MatchIdentifierValue("on") {
		source.clauses = slices.Concat(tokens[4:selectStart-1], source.clauses)
	}
	if slices.ContainsFunc(source.clauses, func(token lexer.Token) bool {
		return token.MatchIdentifierValue("select")
	}) {
		return undecided("the body contains a subquery, which this analysis does not resolve")
	}
	projection := tokens[selectStart:fromStart]
	if slices.ContainsFunc(projection, func(token lexer.Token) bool { return token.MatchIdentifierValue("select") }) {
		return undecided("the select list contains a subquery, which this analysis does not resolve")
	}
	items := splitSelectList(projection)
	if len(items) == 0 {
		return undecided("the select list is empty")
	}

	var edges []Edge
	for _, item := range items {
		itemEdges, err := resolveSelectItem(item, name, source, materialized, columns.fields)
		if err != nil {
			return undecided(err.Error())
		}
		edges = append(edges, itemEdges...)
	}
	_, declared := columns.fields[source.columnsKey]
	result := Result{Edges: edges, Sources: []ViewSource{{
		Relation: source.table, ByView: name, Function: source.call && !declared,
	}}}
	if len(source.clauses) == 0 {
		return result
	}
	names := columns.fields[source.columnsKey]
	if len(names) == 0 {
		return undecided(fmt.Sprintf("the query refers to clauses over %q whose columns are unknown here", source.table))
	}
	referenced, err := expressionColumns(clauseExpressions(source.clauses), source)
	if err != nil {
		return undecided(err.Error())
	}
	for _, column := range names {
		if slices.ContainsFunc(referenced, func(candidate string) bool { return sameName(column, candidate) }) {
			result.Reads = append(result.Reads, ViewRead{
				Table: source.table, Column: column, ByView: name, Materialized: materialized,
			})
		}
	}
	return result
}

// clauseExpressions skips the grammar words that connect grouping and
// ordering expressions. The same words can be names elsewhere.
func clauseExpressions(clauses []lexer.Token) []lexer.Token {
	expressions := slices.Clone(clauses)
	for i, token := range clauses {
		if i > 0 && token.MatchIdentifierValue("by") &&
			(clauses[i-1].MatchIdentifierValue("group") || clauses[i-1].MatchIdentifierValue("order") ||
				clauses[i-1].MatchIdentifierValue("partition")) {
			expressions[i].Type = lexer.TokenWhitespace
		}
		if i+1 < len(clauses) && token.MatchIdentifierValue("nulls") &&
			(clauses[i+1].MatchIdentifierValue("first") || clauses[i+1].MatchIdentifierValue("last")) {
			expressions[i].Type = lexer.TokenWhitespace
			expressions[i+1].Type = lexer.TokenWhitespace
		}
	}
	return expressions
}

// bodyReading is how one dialect's view bodies are read.
type bodyReading struct {
	// options are the lexer's: the scanner of a dialect that has a lexer of
	// its own, or the shared lexer configured for the dialect.
	options lexer.Options
	fold    identifier.Fold
	// dialect names the bodies' dialect, whose names sqlident reads.
	dialect string
	// paths reports that a FROM source is one identifier holding a table's
	// path, as sqlident.NamesArePaths answers for the dialect.
	paths       bool
	qualified   bool
	transactSQL bool
}

// readingFor is the reading of dialect's view bodies. A dialect with a lexer
// of its own, such as the scanner a provider registers for its engine, is
// read by that lexer: on YDB a double-quoted text is a string rather than a
// name, and a quote inside an @@...@@ string opens no other string. Every
// other dialect is read by the shared lexer's lenient rules.
func readingFor(dialect string) bodyReading {
	described, _ := platform.Lookup(dialect)
	reading := bodyReading{dialect: dialect, paths: sqlident.NamesArePaths(dialect), transactSQL: described.Grammar.Routines.Body == descriptor.RoutineTransactSQL}
	reading.fold = identifier.ForDialect(dialect).UnquotedFold
	if reading.fold == "" && described.Comparison.QuotedNamesKeepCase {
		reading.fold = identifier.FoldLower
	}
	reading.options = dialectlexer.Options(dialect)
	if reading.fold != "" || described.Quoting.Style == descriptor.QuoteDouble {
		reading.options.DoubleQuotedNames = true
	}
	return reading
}

// tokenize drops whitespace and comments, which carry no lineage and would
// otherwise have to be skipped at every step below.
func tokenize(body string, reading bodyReading) []lexer.Token {
	return lexer.WithoutSemicolons(lexer.Significant(body, reading.options))
}

// selectAndFrom locates the select list's bounds: the token after SELECT, and
// the FROM that ends it.
//
// Depth tracking is what keeps a subquery's own FROM from being mistaken for
// this statement's. Without it `SELECT (SELECT x FROM inner) AS c FROM outer`
// would read `inner` as the source.
func selectAndFrom(tokens []lexer.Token, reading bodyReading) (selectStart, fromStart int, err error) {
	if !tokens[0].MatchIdentifierValue("select") {
		return 0, 0, fmt.Errorf("the body does not begin with SELECT")
	}
	selectStart, err = projectionStart(tokens, reading)
	if err != nil {
		return 0, 0, err
	}
	depth := 0
	for i := selectStart; i < len(tokens); i++ {
		switch {
		case tokens[i].MatchOperatorValue("("):
			depth++
		case tokens[i].MatchOperatorValue(")"):
			depth--
		case depth == 0 && reading.transactSQL && tokens[i].MatchIdentifierValue("into"):
			return 0, 0, fmt.Errorf("SELECT INTO creates a table")
		case depth == 0 && tokens[i].MatchIdentifierValue("from") && !distinctFrom(tokens, i):
			if i == selectStart {
				return 0, 0, fmt.Errorf("the select list is empty")
			}
			return selectStart, i, nil
		}
	}
	return 0, 0, fmt.Errorf("the body has no top-level FROM")
}

func distinctFrom(tokens []lexer.Token, index int) bool {
	return index >= 2 && tokens[index-1].MatchIdentifierValue("distinct") &&
		(tokens[index-2].MatchIdentifierValue("is") || index >= 3 &&
			tokens[index-2].MatchIdentifierValue("not") && tokens[index-3].MatchIdentifierValue("is"))
}

// singleSource reads the one table the select list draws from.
//
// A join, a subquery source or a set operation is refused rather than guessed
// at: with more than one source in scope, an unqualified column cannot be
// attributed to a table, and attributing it to the wrong one is worse than
// saying so.
func singleSource(tokens []lexer.Token, fromStart int, reading bodyReading) (sourceRef, error) {
	rest := tokens[fromStart+1:]
	if len(rest) == 0 {
		return sourceRef{}, fmt.Errorf("the FROM clause names no source")
	}
	if rest[0].MatchOperatorValue("(") {
		return sourceRef{}, fmt.Errorf("the FROM clause is a subquery, which this analysis does not resolve")
	}
	rest = afterOnly(rest, reading)
	_, consumed, err := qualifiedName(rest)
	if err != nil {
		return sourceRef{}, err
	}
	stored := func(token lexer.Token) string {
		if reading.fold == "" {
			return unquote(token.Value)
		}
		if name := sqlident.UnquoteDoubleQuoted(token.Value); name != token.Value {
			return name
		}
		return reading.fold.Apply(token.Value)
	}
	table := stored(rest[consumed-1])
	source := sourceRef{table: table, alias: table, columnsKey: table}
	if consumed >= 3 {
		source.table = tableref.Canonical(stored(rest[consumed-3]), table)
		source.columnsKey = source.table
	}
	if reading.paths {
		source = pathSource(rest[0], reading.dialect)
		consumed = 1
	}
	rest = rest[consumed:]
	source.call = len(rest) > 0 && rest[0].MatchOperatorValue("(")
	if len(rest) > 0 && rest[0].MatchIdentifierValue("as") {
		rest = rest[1:]
		if len(rest) == 0 {
			return sourceRef{}, fmt.Errorf("the FROM clause ends after AS")
		}
	}
	if len(rest) > 0 && rest[0].Type == lexer.TokenIdentifier && !isClauseKeyword(rest[0]) {
		source.alias = unquote(rest[0].Value)
		rest = rest[1:]
	}
	return sourceWithClauses(source, rest)
}

// afterOnly drops an ONLY in front of the source. ONLY leaves out the tables that
// inherit from the one it names, which may stand in parentheses. In Transact-SQL a
// parenthesis after a table holds its hints, so a table named only is read there.
func afterOnly(rest []lexer.Token, reading bodyReading) []lexer.Token {
	if len(rest) < 2 || !rest[0].MatchIdentifierValue("only") {
		return rest
	}
	named := rest[1:]
	if named[0].Type == lexer.TokenIdentifier && !named[0].MatchIdentifierValue("as") && !isClauseKeyword(named[0]) {
		return named
	}
	if !named[0].MatchOperatorValue("(") || reading.transactSQL {
		return rest
	}
	named = named[1:]
	_, consumed, err := qualifiedName(named)
	if err != nil || consumed == len(named) || !named[consumed].MatchOperatorValue(")") {
		return rest
	}
	return slices.Concat(named[:consumed], named[consumed+1:])
}

// sourceWithClauses keeps clauses following the table and refuses a
// second source that would make an unqualified reference ambiguous.
func sourceWithClauses(source sourceRef, rest []lexer.Token) (sourceRef, error) {
	clauses := false
	depth := 0
	for i, token := range rest {
		depth = trackDepth(token, depth)
		if depth != 0 {
			continue
		}
		if !clauses && isPostSourceClause(token) {
			source.clauses = rest[i:]
			clauses = true
		}
		if !clauses && (token.MatchOperatorValue(",") || isJoinKeyword(token)) {
			return sourceRef{}, fmt.Errorf(
				"the FROM clause names more than one source, so an unqualified column cannot be attributed")
		}
		if token.MatchIdentifierValue("union") || token.MatchIdentifierValue("intersect") ||
			token.MatchIdentifierValue("except") || token.MatchIdentifierValue("minus") {
			return sourceRef{}, fmt.Errorf("the body combines queries, which this analysis does not resolve")
		}
	}
	return source, nil
}

// sourceRef is the single table a select list reads, under the name the body
// refers to it by.
type sourceRef struct {
	table string
	alias string
	// columnsKey is the name the table's declared columns are found under,
	// qualified for a read across schemas.
	columnsKey string
	clauses    []lexer.Token
	// call reports that a parenthesis follows the name. It is the call of a
	// function, or a table hint of SQL Server.
	call bool
}

// pathSource reads a FROM source of a dialect that names a table by one path:
// one identifier, which a dot never qualifies, since YQL reads `dir`.`t` as a
// cluster and a table. The table goes by its Ptah name, its directory as the
// schema, and the path stays the name a column may be qualified with.
func pathSource(token lexer.Token, dialect string) sourceRef {
	value, ok := sqlident.ReadName(dialect, token.Value)
	if !ok {
		value = unquote(token.Value)
	}
	directory, name := sqlident.SplitPath(value)
	return sourceRef{table: tableref.Canonical(directory, name), alias: value, columnsKey: tableref.Canonical(directory, name)}
}

func isJoinKeyword(token lexer.Token) bool {
	return slices.ContainsFunc([]string{"join", "inner", "left", "right", "full", "cross", "natural", "outer", "apply"}, token.MatchIdentifierValue)
}

func isPostSourceClause(token lexer.Token) bool {
	return slices.ContainsFunc([]string{
		"where", "group", "having", "window", "order", "limit", "offset", "fetch", "for",
	}, token.MatchIdentifierValue)
}

func isClauseKeyword(token lexer.Token) bool {
	return isPostSourceClause(token) || isJoinKeyword(token) ||
		slices.ContainsFunc([]string{"union", "intersect", "except", "minus"}, token.MatchIdentifierValue)
}

// qualifiedName reads a possibly schema-qualified name and returns its last
// part, which is the table.
func qualifiedName(tokens []lexer.Token) (string, int, error) {
	if len(tokens) == 0 || tokens[0].Type != lexer.TokenIdentifier {
		return "", 0, fmt.Errorf("the FROM clause names no source")
	}
	name := unquote(tokens[0].Value)
	consumed := 1
	for consumed+1 < len(tokens) && tokens[consumed].MatchOperatorValue(".") &&
		tokens[consumed+1].Type == lexer.TokenIdentifier {
		name = unquote(tokens[consumed+1].Value)
		consumed += 2
	}
	return name, consumed, nil
}

func unquote(value string) string {
	return strings.Trim(value, `"`+"`"+`[]`)
}

// projectionStart leaves modifiers outside the expression and its alias.
func projectionStart(tokens []lexer.Token, reading bodyReading) (int, error) {
	i := 1
	if i < len(tokens) && tokens[i].MatchIdentifierValue("distinct") {
		i++
		if i < len(tokens) && tokens[i].MatchIdentifierValue("on") {
			return afterGroup(tokens, i+1, "DISTINCT ON")
		}
	} else if i < len(tokens) && tokens[i].MatchIdentifierValue("all") {
		i++
	}
	if !reading.transactSQL || i >= len(tokens) || !tokens[i].MatchIdentifierValue("top") {
		return i, nil
	}
	return afterTop(tokens, i+1)
}

func afterTop(tokens []lexer.Token, i int) (int, error) {
	switch {
	case i >= len(tokens):
		return 0, fmt.Errorf("TOP has no row count")
	case tokens[i].MatchOperatorValue("("):
		next, err := afterGroup(tokens, i, "TOP")
		if err != nil {
			return 0, err
		}
		i = next
	case len(tokens[i].Value) > 0 && tokens[i].Value[0] >= '0' && tokens[i].Value[0] <= '9':
		i++
	default:
		return 0, fmt.Errorf("TOP has an unsupported row count")
	}
	if i < len(tokens) && tokens[i].MatchIdentifierValue("percent") {
		i++
	}
	if i+1 < len(tokens) && tokens[i].MatchIdentifierValue("with") && tokens[i+1].MatchIdentifierValue("ties") {
		i += 2
	}
	return i, nil
}

func afterGroup(tokens []lexer.Token, start int, form string) (int, error) {
	if start < len(tokens) && tokens[start].MatchOperatorValue("(") {
		depth := 0
		for i := start; i < len(tokens); i++ {
			depth = trackDepth(tokens[i], depth)
			if depth == 0 && i > start+1 {
				return i + 1, nil
			}
		}
	}
	return 0, fmt.Errorf("%s requires a parenthesized expression", form)
}
