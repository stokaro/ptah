package chsource

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chresolve"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/internal/chsql"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/chengine"
	"ptah.run/internal/chviewsecurity"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// The names of the owner's SQL patterns, which each claim carries back.
const (
	sqlSkippingIndex    = "skipping-index"
	sqlAddSkippingIndex = "add-skipping-index"
	sqlRefresh          = "refresh"
	sqlStorage          = "storage"
	sqlTarget           = "target"
	sqlViewColumns      = "view-columns"
	sqlProjection       = "projection"

	sqlViewDefiner       = "view-definer"
	sqlViewSecurity      = "view-security"
	sqlPlainViewColumns  = "plain-view-columns"
	sqlPlainViewDefiner  = "plain-view-definer"
	sqlPlainViewSecurity = "plain-view-security"
)

// SQL is the owner's contribution to the SQL frontend.
//
// It reads the data-skipping index a table declares inside its column list,
// `INDEX <name> <expression> TYPE <type> [GRANULARITY <n>]`, and the same
// index an ALTER TABLE adds. ClickHouse alone spells an index this way inside
// the column list, where MySQL's `INDEX name (columns)` stands, so that form
// is read only from a document that names ClickHouse. The ALTER form is read
// from a document that names no target too, as the frontend always read it;
// a document that names the MySQL family reads its own ADD INDEX there.
//
// A projection in the column list, `PROJECTION <name> (SELECT ...)`, is
// claimed so that it is refused by name: Ptah models no declared projection,
// and an unclaimed element there would be read as a column named PROJECTION.
//
// It reads what a materialized view states between its name and AS: the
// refresh schedule, through the grammar the Go source uses, so a SQL file and
// an annotation declare the same schedule the same way; the storage clause,
// the engine and clauses of the table the view keeps its rows in; and a TO
// clause, the table the view sends its rows to.
//
// It reads the `DEFINER = <account> SQL SECURITY <mode>` clause of a view and of
// a materialized view, which stands last in front of AS. An account that the
// document does not name, or names as CURRENT_USER, is left to the server.
//
// It reads CREATE RESOURCE and CREATE WORKLOAD as the declaration of a
// workload entity, which belongs to the server rather than to the database;
// see [chschema.WorkloadEntityKind].
//
// It also reads CREATE, ALTER, and DROP ROW POLICY. ALTER amends an earlier
// declaration without filling omitted clauses. DROP stays migration syntax.
// Policy syntax belongs only to an explicitly selected ClickHouse target.
//
// Its claims are [RowPolicyCoverage] and [RefreshCoverage]: a ClickHouse materialized view states its
// schedule in its CREATE statement, so a view without one declares a plain
// view.
func SQL() sqlext.Extension {
	return sqlext.Extension{
		Owner:   chschema.Owner,
		Targets: []string{platform.ClickHouse},
		Facets:  []schemaext.Kind{chschema.RefreshKind, chschema.ViewStorageKind, chschema.ViewSecurityKind, chschema.ColumnKind},
		Kinds:   []schemaext.Kind{chschema.RowPolicyKind, chschema.WorkloadEntityKind},
		Patterns: []sqlext.Pattern{
			{Name: sqlCreateResource, Site: sqlext.Statement, Words: []string{"CREATE", "RESOURCE"}, Targeted: true},
			{Name: sqlCreateWorkload, Site: sqlext.Statement, Words: []string{"CREATE", "WORKLOAD"}, Targeted: true},
			{Name: sqlCreateRowPolicy, Site: sqlext.Statement, Words: []string{"CREATE", "ROW", "POLICY"}, Targeted: true},
			{Name: sqlAlterRowPolicy, Site: sqlext.Statement, Words: []string{"ALTER", "ROW", "POLICY"}, Targeted: true},
			{Name: sqlDropRowPolicy, Site: sqlext.Statement, Words: []string{"DROP", "ROW", "POLICY"}, Targeted: true},
			{Name: sqlSkippingIndex, Site: sqlext.TableElement, Words: []string{"INDEX"}, Targeted: true},
			{Name: sqlProjection, Site: sqlext.TableElement, Words: []string{"PROJECTION"}, Targeted: true},
			{Name: sqlAddSkippingIndex, Site: sqlext.AlterOperation, Words: []string{"ADD", "INDEX"}},
			{Name: sqlRefresh, Site: sqlext.ViewClause, Words: []string{"REFRESH"},
				Stops: []string{"TO", "ENGINE", "EMPTY", "DEFINER", "SQL", "("}, Targeted: true},
			{Name: sqlStorage, Site: sqlext.ViewClause, Words: []string{"ENGINE"}, Targeted: true},
			{Name: sqlTarget, Site: sqlext.ViewClause, Words: []string{"TO"}, Targeted: true},
			{Name: sqlViewColumns, Site: sqlext.ViewClause, Words: []string{"("}, Targeted: true},
			{Name: sqlViewDefiner, Site: sqlext.ViewClause, Words: []string{"DEFINER"}, Targeted: true},
			{Name: sqlViewSecurity, Site: sqlext.ViewClause, Words: []string{"SQL", "SECURITY"}, Targeted: true},
			{Name: sqlPlainViewColumns, Site: sqlext.PlainViewClause, Words: []string{"("}, Targeted: true},
			{Name: sqlPlainViewDefiner, Site: sqlext.PlainViewClause, Words: []string{"DEFINER"}, Targeted: true},
			{Name: sqlPlainViewSecurity, Site: sqlext.PlainViewClause, Words: []string{"SQL", "SECURITY"}, Targeted: true},
			columnPatterns()[0], columnPatterns()[1],
		},
		Parser:   sqlParser{},
		Coverage: sqlCoverage,
	}
}

// sqlCoverage is the owner's claim for a ClickHouse document. The owner reads
// no header entry, so it is handed none. The claim is [columnStatedCoverage].
func sqlCoverage(sqlext.CoverageRequest) (schemaext.Coverage, error) {
	return columnStatedCoverage()
}

// columnStatedCoverage is the claim of a format that states every column's
// CODEC and TTL in the column's own definition, as a SQL document and an HCL
// document do: [ownedCoverage], and complete knowledge of column storage, so
// a column written without a clause declares that it has none.
func columnStatedCoverage() (schemaext.Coverage, error) {
	owned, err := ownedCoverage()
	if err != nil {
		return schemaext.Coverage{}, err
	}
	columns, err := chschema.ColumnCoverage(schemaext.Desired, schemaext.Knowledge{State: schemaext.Complete}, nil)
	if err != nil {
		return schemaext.Coverage{}, err
	}
	// A document makes no claim about a view's storage or security, so a view
	// written without ENGINE and without TO keeps the storage the database
	// holds, and one written without DEFINER and without SQL SECURITY keeps the
	// clause the database holds. An HCL document has no way to state any of
	// them.
	return owned.Combine(columns)
}

// sqlParser reads the spans the owner's patterns claim.
type sqlParser struct{}

// ParseSQL reads every claim of one document.
func (sqlParser) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	if ctx == nil {
		return sqlext.Result{}, fmt.Errorf("%w: ClickHouse SQL requires a context", schemaext.ErrInvalidValue)
	}
	known := make(map[objectidentity.Key]schemaext.Object, len(request.Declared))
	for _, object := range request.Declared {
		known[object.Ref.Key()] = object
	}
	values := make([]sqlext.Value, 0, len(request.Claims))
	var columns columnClaims
	for i, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return sqlext.Result{}, err
		}
		var value sqlext.Value
		var err error
		switch {
		case isColumnClaim(claim):
			err = columns.read(request.Target, i, claim)
		case claim.Pattern == sqlCreateRowPolicy, claim.Pattern == sqlAlterRowPolicy, claim.Pattern == sqlDropRowPolicy:
			value, err = readRowPolicy(claim, known)
		case claim.Pattern == sqlCreateResource, claim.Pattern == sqlCreateWorkload:
			value, err = readWorkloadEntity(claim)
		case claim.Site == sqlext.ViewClause, claim.Site == sqlext.PlainViewClause:
			value, err = readViewClaim(request.Target, claim)
		default:
			value, err = readClaim(request.Target, claim)
		}
		if err != nil {
			return sqlext.Result{}, err
		}
		values = append(values, value)
	}
	if err := columns.values(values); err != nil {
		return sqlext.Result{}, err
	}
	return sqlext.Result{Values: values}, nil
}

// readViewClaim reads a clause of a view and the security clause after it. The
// frontend ends a claim at AS, so the security clause is part of the claim of
// the clause in front of it.
func readViewClaim(target string, claim sqlext.Claim) (sqlext.Value, error) {
	view := "view"
	if claim.Site == sqlext.ViewClause {
		view = "materialized view"
	}
	clause, security, err := chviewsecurity.Split(claim.Text)
	if err != nil {
		return sqlext.Value{}, ptaherr.At(claim.Offset, fmt.Errorf("%w: %s %s: %w", ptaherr.ErrUnsupportedFeature, view, claim.Subject, err))
	}
	var value sqlext.Value
	if strings.TrimSpace(clause) != "" {
		claim.Text = clause
		if value, err = readClaim(target, claim); err != nil {
			return sqlext.Value{}, err
		}
	}
	if security == nil {
		return value, nil
	}
	if claim.Site == sqlext.ViewClause && security.Mode == chschema.SecurityInvoker {
		return sqlext.Value{}, ptaherr.At(claim.Offset, fmt.Errorf("%w: materialized view %s: ClickHouse refuses SQL SECURITY INVOKER on a materialized view; state DEFINER or NONE",
			ptaherr.ErrUnsupportedFeature, claim.Subject))
	}
	facets, err := schemaext.NewFacets(&chschema.DesiredViewSecurity{ViewSecurity: *security})
	if err != nil {
		return sqlext.Value{}, err
	}
	value.Facets, err = value.Facets.Merge(facets)
	return value, err
}

func readClaim(target string, claim sqlext.Claim) (sqlext.Value, error) {
	tokens := newSQLTokens(target, claim)
	switch claim.Pattern {
	case sqlSkippingIndex:
		index, err := tokens.skippingIndex(listedIndex)
		if err != nil {
			return sqlext.Value{}, err
		}
		// The type and granularity are the owner's settings, not the common
		// index type, so they travel as its declaration.
		facets, err := index.DeclaredFacets()
		if err != nil {
			return sqlext.Value{}, err
		}
		return sqlext.Value{Index: &sqlext.Index{Name: index.Name, Expression: index.Expression, Facets: facets}}, nil
	case sqlAddSkippingIndex:
		tokens.next() // ADD
		index, err := tokens.skippingIndex(addedIndex)
		if err != nil {
			return sqlext.Value{}, err
		}
		facets, err := index.DeclaredFacets()
		if err != nil {
			return sqlext.Value{}, err
		}
		return sqlext.Value{
			Operation: index,
			Index:     &sqlext.Index{Name: index.Name, Expression: index.Expression, Facets: facets},
		}, nil
	case sqlRefresh:
		tokens.next() // REFRESH
		facets, err := RefreshFacets(tokens.rest())
		if err != nil {
			return sqlext.Value{}, fmt.Errorf("materialized view %s: REFRESH: %w", claim.Subject, err)
		}
		return sqlext.Value{Facets: facets}, nil
	case sqlStorage:
		inner, err := tokens.viewStorage(claim.Subject)
		if err != nil {
			return sqlext.Value{}, err
		}
		return viewStorageValue(&chschema.DesiredViewStorage{Inner: &inner})
	case sqlPlainViewColumns:
		inner, err := tokens.viewColumns(claim.Subject, true)
		if err != nil {
			return sqlext.Value{}, err
		}
		return viewStorageValue(&chschema.DesiredViewStorage{PlainColumns: inner.Columns})
	case sqlViewColumns:
		inner, err := tokens.viewColumns(claim.Subject, false)
		if err != nil {
			return sqlext.Value{}, err
		}
		return viewStorageValue(&chschema.DesiredViewStorage{Inner: &inner})
	case sqlTarget:
		target, err := tokens.viewTarget(claim.Subject)
		if err != nil {
			return sqlext.Value{}, err
		}
		return viewStorageValue(&chschema.DesiredViewStorage{ViewTarget: target})
	case sqlProjection:
		return sqlext.Value{}, tokens.projection(claim.Subject)
	default:
		return sqlext.Value{}, fmt.Errorf("%w: ClickHouse SQL pattern %q", schemaext.ErrInvalidValue, claim.Pattern)
	}
}

func viewStorageValue(storage *chschema.DesiredViewStorage) (sqlext.Value, error) {
	facets, err := schemaext.NewFacets(storage)
	if err != nil {
		return sqlext.Value{}, err
	}
	return sqlext.Value{Facets: facets}, nil
}

// sqlTokens is a claim's text as the frontend's lexer reads it for the
// document's target, positioned against the document.
type sqlTokens struct {
	text   string
	offset int
	tokens []lexer.Token
	pos    int
	// named is the token after the name of the index being read.
	named int
}

func newSQLTokens(target string, claim sqlext.Claim) *sqlTokens {
	options := lexer.Options{}
	if target != "" {
		options = dialectlexer.Options(target)
	}
	scan := lexer.NewLexerWithOptions(claim.Text, options)
	tokens := &sqlTokens{text: claim.Text, offset: claim.Offset}
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		tokens.tokens = append(tokens.tokens, token)
	}
	return tokens
}

// current is the token at the cursor, an EOF token at the end of the span.
func (t *sqlTokens) current() lexer.Token {
	if t.pos >= len(t.tokens) {
		return lexer.Token{Type: lexer.TokenEOF, Start: len(t.text), End: len(t.text)}
	}
	return t.tokens[t.pos]
}

// position is where token stands in the document.
func (t *sqlTokens) position(token lexer.Token) int {
	return t.offset + token.Start
}

func (t *sqlTokens) next() {
	t.skipWhitespace()
	if t.pos < len(t.tokens) {
		t.pos++
	}
}

func (t *sqlTokens) skipWhitespace() {
	for t.pos < len(t.tokens) {
		switch t.tokens[t.pos].Type {
		case lexer.TokenWhitespace, lexer.TokenComment, lexer.TokenUnknown:
			t.pos++
		default:
			return
		}
	}
}

func (t *sqlTokens) keyword(word string) bool {
	token := t.current()
	return token.Type == lexer.TokenIdentifier && strings.EqualFold(token.Value, word)
}

// rest is the source text from the cursor to the end of the span.
func (t *sqlTokens) rest() string {
	if t.pos >= len(t.tokens) {
		return ""
	}
	return lexer.SourceText(t.tokens[t.pos:])
}

// identifier reads a name: a plain or double-quoted identifier, or a
// bracketed one.
func (t *sqlTokens) identifier() (string, error) {
	t.skipWhitespace()
	token := t.current()
	if token.MatchOperatorValue("[") {
		return t.bracketedIdentifier()
	}
	if token.Type != lexer.TokenIdentifier && (token.Type != lexer.TokenString || !strings.HasPrefix(token.Value, `"`)) {
		return "", ptaherr.At(t.position(token), fmt.Errorf("expected identifier, got %s", token.Type))
	}
	t.pos++
	return token.Value, nil
}

func (t *sqlTokens) bracketedIdentifier() (string, error) {
	start := t.position(t.current())
	var value strings.Builder
	for {
		token := t.current()
		if token.Type == lexer.TokenEOF {
			return "", ptaherr.At(start, fmt.Errorf("unterminated bracketed identifier"))
		}
		value.WriteString(token.Value)
		t.pos++
		if token.MatchOperatorValue("]") {
			return value.String(), nil
		}
	}
}

// expression returns the source text from the cursor to the first top-level
// token stop accepts, or the end of the span, and the document position it
// started at. Parenthesised sub-expressions are stepped over, because
// `TYPE set(100)` carries the stop keywords' company inside brackets that are
// part of the value. The text ends at the last token and holds no line
// comment ([lexer.SourceText]): `INDEX i v -- note` written back would
// comment out the TYPE after it.
func (t *sqlTokens) expression(stop func() bool) (string, int) {
	t.skipWhitespace()
	start := t.current().Start
	from := t.pos
	depth := 0
	for t.pos < len(t.tokens) {
		token := t.tokens[t.pos]
		if token.MatchOperatorValue("(") {
			depth++
		}
		if token.MatchOperatorValue(")") {
			depth--
			if depth < 0 {
				break
			}
		}
		if depth == 0 && stop() {
			break
		}
		t.pos++
	}
	return lexer.SourceText(t.tokens[from:t.pos]), t.offset + start
}

// projection refuses the projection a table's column list declares. Ptah
// models no declared projection: a plan leaves the projections a table holds
// as they are, and a rebuild copies them, so the schema file leaves the
// projection out rather than declaring one Ptah would not create.
func (t *sqlTokens) projection(table string) error {
	t.skipWhitespace()
	at := t.position(t.current())
	t.next() // PROJECTION
	name, err := t.identifier()
	if err != nil {
		return fmt.Errorf("expected a projection name after PROJECTION: %w", err)
	}
	return ptaherr.At(at, fmt.Errorf("%w: table %s declares PROJECTION %s; Ptah models no declared ClickHouse projection, "+
		"so a schema file cannot state one: leave it out of the file, and a plan keeps the projections the table holds",
		ptaherr.ErrUnsupportedFeature, table, name))
}

// indexClause is the clause that declares a skipping index, as a message names
// it.
type indexClause string

const (
	// listedIndex stands in the list of a CREATE TABLE.
	listedIndex indexClause = "INDEX"
	// addedIndex is an operation of an ALTER TABLE.
	addedIndex indexClause = "ADD INDEX"
)

// skippingIndex reads `INDEX <name> <expression> TYPE <type> [GRANULARITY
// <n>]`, the form an index has in a table's list. The operation of an ALTER
// TABLE also takes `IF NOT EXISTS` before the name
// and `FIRST` or `AFTER <name>` at the end. Neither changes what the index is,
// so neither reaches the result: a name the table already declares keeps its
// first index, and Ptah compares no order of indexes.
//
// The expression and the type are both kept as source text: an expression is
// arbitrary, and a type carries its own parameters -- `set(100)`,
// `bloom_filter(0.01)`, `tokenbf_v1(256, 2, 0)` -- so neither survives being
// rebuilt from tokens. TYPE ends the expression only where an operand has ended,
// so a column named type is a column: `INDEX i type TYPE minmax`. GRANULARITY is
// optional and, when present, a positive unsigned 64-bit number; a missing one
// is zero here, which asks for the default of the declared index type.
func (t *sqlTokens) skippingIndex(clause indexClause) (*chast.AddSkippingIndex, error) {
	t.next() // INDEX
	if err := t.ifNotExists(clause); err != nil {
		return nil, err
	}
	name, err := t.identifier()
	if err != nil {
		return nil, fmt.Errorf("expected an index name after %s: %w", clause, err)
	}
	t.named = t.pos
	t.skipWhitespace()
	opensWithType := t.keyword("TYPE")
	expression, start := t.expression(func() bool { return t.keyword("TYPE") && t.afterOperand() })
	t.skipWhitespace()
	typed := t.keyword("TYPE")
	if expression == "" || opensWithType && !typed {
		return nil, ptaherr.At(start, fmt.Errorf("expected an indexed expression after %s %s", clause, name))
	}
	if !typed {
		token := t.current()
		return nil, fmt.Errorf("expected TYPE after the expression of index %s: %w", name,
			ptaherr.At(t.position(token), fmt.Errorf("expected %s, got %s", lexer.TokenIdentifier, token.Type)))
	}
	t.pos++
	indexType, typeStart := t.expression(func() bool { return t.keyword("GRANULARITY") || t.keyword("FIRST") || t.keyword("AFTER") })
	if indexType == "" {
		return nil, ptaherr.At(typeStart, fmt.Errorf("expected an index type after TYPE"))
	}
	operation := &chast.AddSkippingIndex{Name: name, Expression: expression, IndexType: indexType}
	t.skipWhitespace()
	if t.keyword("GRANULARITY") {
		t.pos++
		granularity, err := t.identifier()
		if err != nil {
			return nil, fmt.Errorf("expected a value after GRANULARITY on index %s: %w", name, err)
		}
		parsed, err := strconv.ParseUint(granularity, 10, 64)
		if err != nil || parsed == 0 {
			return nil, fmt.Errorf("GRANULARITY on index %s must be a positive number, got %q", name, granularity)
		}
		operation.Granularity = parsed
	}
	if err := t.indexPosition(clause, name); err != nil {
		return nil, err
	}
	t.skipWhitespace()
	if token := t.current(); token.Type != lexer.TokenEOF {
		return nil, ptaherr.At(t.position(token), fmt.Errorf("unexpected %q after index %s", token.Value, name))
	}
	return operation, nil
}

// ifNotExists steps over an IF NOT EXISTS in front of an index name. The name
// if is legal, so IF alone is a name, but IF EXISTS is a guard no index creation
// takes: read as an index named if over a column named exists, it would hide the
// mistake. A table's list takes no IF NOT EXISTS: the server reads IF as the
// name there and refuses the rest.
func (t *sqlTokens) ifNotExists(clause indexClause) error {
	t.skipWhitespace()
	from := t.pos
	for _, word := range []string{"IF", "NOT", "EXISTS"} {
		t.skipWhitespace()
		if !t.keyword(word) {
			if word == "NOT" && t.keyword("EXISTS") {
				return ptaherr.At(t.position(t.current()), fmt.Errorf("expected NOT in IF NOT EXISTS after %s", clause))
			}
			t.pos = from
			return nil
		}
		t.pos++
	}
	if clause == listedIndex {
		return ptaherr.At(t.position(t.tokens[from]), fmt.Errorf("the column list of a table takes no IF NOT EXISTS before the name of an INDEX"))
	}
	return nil
}

// indexPosition steps over the FIRST or AFTER <name> that ends an ADD INDEX. It
// leaves the cursor where it is for an index in a table's list, which has no
// position to state.
func (t *sqlTokens) indexPosition(clause indexClause, name string) error {
	t.skipWhitespace()
	switch {
	case clause == listedIndex:
	case t.keyword("FIRST"):
		t.pos++
	case t.keyword("AFTER"):
		t.pos++
		if _, err := t.identifier(); err != nil {
			return fmt.Errorf("expected an index name after AFTER on index %s: %w", name, err)
		}
	}
	return nil
}

// operandWords are the word operators, after which an operand follows.
var operandWords = []string{"AND", "OR", "NOT", "LIKE", "ILIKE", "IN", "BETWEEN", "DIV", "MOD", "REGEXP", "INTERVAL", "CASE", "WHEN", "THEN", "ELSE"}

// afterOperand reports whether the token before the cursor ends an operand: a
// name, a literal or a closing bracket. A word at the cursor is then a clause
// keyword or an operator, and otherwise an operand.
func (t *sqlTokens) afterOperand() bool {
	for i := t.pos - 1; i >= 0; i-- {
		switch token := t.tokens[i]; token.Type {
		case lexer.TokenWhitespace, lexer.TokenComment, lexer.TokenUnknown:
			continue
		case lexer.TokenOperator:
			return token.Value == ")" || token.Value == "]"
		case lexer.TokenIdentifier:
			return i >= t.named && !slices.ContainsFunc(operandWords, func(word string) bool { return strings.EqualFold(word, token.Value) })
		default:
			return true
		}
	}
	return false
}

// viewStorage reads the storage clause of a materialized view, `ENGINE [=]
// <engine>` and the clauses after it, into the storage of the table the view
// keeps its rows in. It holds the clause to what a table's has to be: a
// MergeTree engine needs a sorting key, and a key stated once stands for both
// the sorting key and the primary key there, which is how the server stores it.
// Another engine has the keys it states: EmbeddedRocksDB takes PRIMARY KEY and
// no ORDER BY.
//
// The default storage is a value like any other. Read as no statement, a file
// that says `ORDER BY tuple()` would adopt whatever storage the database holds,
// and a comparison would report the two synchronized.
func (t *sqlTokens) viewStorage(view string) (chschema.InnerStorage, error) {
	t.next() // ENGINE
	t.skipWhitespace()
	first := t.current()
	at := t.position(first)
	if first.MatchOperatorValue("=") {
		t.next()
	}
	refuse := func(err error) (chschema.InnerStorage, error) {
		return chschema.InnerStorage{}, ptaherr.At(at, fmt.Errorf("%w: materialized view %s: %w", ptaherr.ErrUnsupportedFeature, view, err))
	}
	clauses, err := chengine.Written(t.rest())
	if err != nil {
		return refuse(err)
	}
	if chresolve.IsMergeTree(clauses.Engine) {
		clauses.OrderBy = cmp.Or(clauses.OrderBy, clauses.PrimaryKey)
		clauses.PrimaryKey = cmp.Or(clauses.PrimaryKey, clauses.OrderBy)
		if clauses.OrderBy == "" {
			return refuse(fmt.Errorf("ENGINE = %s requires ORDER BY; write ORDER BY tuple() for a view with no sorting key", clauses.Engine))
		}
	}
	inner := chschema.InnerStorage{
		Engine: clauses.Engine, OrderBy: clauses.OrderBy, PrimaryKey: clauses.PrimaryKey, PartitionBy: clauses.PartitionBy,
		SampleBy: clauses.SampleBy, TTL: clauses.TTL, Settings: clauses.Settings,
	}
	if err := chschema.ValidateInnerStorage(&inner); err != nil {
		return refuse(err)
	}
	return inner, nil
}

// viewColumns reads a column list and the storage clause after it, `(<name>
// <type>, ...) ENGINE [=] <engine>` and its clauses, into the storage of the
// table the view keeps its rows in. The list is kept as it is written: whether
// it repeats the columns the query gives is known to the server alone, and the
// comparison takes it from the read. A plain view states the list alone.
// A materialized view list with no ENGINE after it is refused,
// as is one in front of TO: Ptah does not model the columns of a view that
// sends its rows to a table.
func (t *sqlTokens) viewColumns(view string, plain bool) (chschema.InnerStorage, error) {
	at := t.position(t.current())
	refuse := func(message string) (chschema.InnerStorage, error) {
		kind := "materialized view"
		if plain {
			kind = "view"
		}
		return chschema.InnerStorage{}, ptaherr.At(at, fmt.Errorf("%w: %s %s: %s", ptaherr.ErrUnsupportedFeature, kind, view, message))
	}
	t.next() // (
	list, _ := t.expression(func() bool { return false })
	if closing := t.current(); !closing.MatchOperatorValue(")") {
		return refuse("the column list has no closing parenthesis")
	}
	if list == "" {
		return refuse("the column list is empty")
	}
	list, err := chsql.ColumnList(list)
	if err != nil {
		return refuse(err.Error())
	}
	t.next() // )
	t.skipWhitespace()
	if plain {
		if strings.TrimSpace(t.rest()) != "" {
			return refuse("unexpected clause after the column list")
		}
		return chschema.InnerStorage{Columns: list}, nil
	}
	if next := t.current(); !next.MatchIdentifierValue("ENGINE") {
		return refuse("a column list is read only in front of ENGINE; state the engine after it, or leave the list out")
	}
	inner, err := t.viewStorage(view)
	if err != nil {
		return chschema.InnerStorage{}, err
	}
	inner.Columns = list
	return inner, nil
}

// viewTarget reads a TO clause, `TO [database.]table`, into the table the
// view sends its rows to. A column list or an ENGINE after the table is
// refused: Ptah does not model the columns of such a view, and ClickHouse takes
// no storage beside a target.
func (t *sqlTokens) viewTarget(view string) (chschema.ViewTarget, error) {
	t.next() // TO
	first, err := t.identifier()
	if err != nil {
		return chschema.ViewTarget{}, fmt.Errorf("materialized view %s: TO: %w", view, err)
	}
	target := chschema.ViewTarget{Table: unquoteName(first)}
	t.skipWhitespace()
	if dot := t.current(); dot.MatchOperatorValue(".") {
		t.next()
		second, err := t.identifier()
		if err != nil {
			return chschema.ViewTarget{}, fmt.Errorf("materialized view %s: TO: %w", view, err)
		}
		target = chschema.ViewTarget{Schema: target.Table, Table: unquoteName(second)}
	}
	t.skipWhitespace()
	if token := t.current(); token.Type != lexer.TokenEOF {
		return chschema.ViewTarget{}, ptaherr.At(t.position(token), fmt.Errorf(
			"%w: materialized view %s: %q after %s is not modeled; a ClickHouse schema file may state only the target table after TO",
			ptaherr.ErrUnsupportedFeature, view, strings.TrimSpace(t.rest()), target.Clause()))
	}
	if err := chschema.ValidateViewTarget(&target); err != nil {
		return chschema.ViewTarget{}, fmt.Errorf("materialized view %s: %w", view, err)
	}
	return target, nil
}

// unquoteName returns the name a ClickHouse identifier spells.
func unquoteName(identifier string) string {
	if unquoted, ok := chcolumn.UnquoteIdentifier(identifier); ok {
		return unquoted
	}
	return identifier
}
