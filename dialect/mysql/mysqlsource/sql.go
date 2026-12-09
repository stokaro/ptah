package mysqlsource

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/mysqlpartition"
)

// The names of the owner's SQL patterns, which each claim carries back.
const (
	sqlCharset      = "charset"
	sqlCharacterSet = "character-set"
	sqlOnUpdate     = "on-update"
	sqlBlockSize    = "key-block-size"
	sqlWithParser   = "parser"
	sqlPartitionBy  = "partition-by"
	// sqlAlterPartition opens the name of each pattern that claims an ALTER
	// TABLE statement whose first operation changes or maintains the table's
	// partitions. The rest of the name is the operation's opening words, which
	// the refusal names it by.
	sqlAlterPartition = "alter-partition: "
)

// SQL is the owner's contribution to the SQL frontend.
//
// A column's character set, `CHARSET name` or `CHARACTER SET name`, and its
// `ON UPDATE <expression>` are read as the column's
// [mysqlschema.ColumnSettings]. A key's `KEY_BLOCK_SIZE [=] n` is read as its
// [mysqlschema.IndexBlockSize] hint, on an index or a PRIMARY KEY, and a
// FULLTEXT index's `WITH PARSER name` as its [mysqlschema.DesiredIndex]
// parser, bare or inside the version guard MySQL writes it in. The patterns
// are read in a MySQL or MariaDB document and in one that names no target,
// and a document of another target refuses them as syntax it does not read.
//
// The options of one column or one key share a facet, so the owner combines
// the claims of one element: an option written twice keeps the last, as MySQL
// 8.4 and MariaDB 11.8 do, and the element's last claim carries the facets
// while the others add nothing. An option ends where the element's next
// option begins, so the patterns list no stop words of their own.
//
// A table's `PARTITION BY` in a MySQL or MariaDB document is read as the
// table's [mysqlschema.DesiredPartition] by [mysqlpartition.Parse], which
// refuses by name a form the model does not hold. An ALTER TABLE statement
// that opens with an operation that changes or maintains a table's
// partitions ([partitionOperations]) is refused: a schema document declares
// the partitioning in CREATE TABLE, and the grammar would otherwise refuse the
// operation as one it does not know, or read it as a column named PARTITION.
// The claim is a statement rather than an ALTER TABLE operation, because a
// statement is what the owner may claim on MariaDB, a target another provider
// registers; an operation later in the statement is refused by the grammar. A
// document that names no target leaves them to the grammar every target
// shares.
//
// Its claim is [BlockSizeCoverage] and [PartitionCoverage]: a MySQL or
// MariaDB document states every index's block size and every table's
// partitioning, so an index it declares without a block size has none, and a
// table it declares without PARTITION BY is not partitioned.
func SQL() sqlext.Extension {
	return sqlext.Extension{
		Owner:   mysqlschema.Owner,
		Targets: mysqlschema.Targets(),
		Facets:  []schemaext.Kind{mysqlschema.ColumnSettingsKind, mysqlschema.IndexBlockSizeKind, mysqlschema.IndexKind, mysqlschema.PartitionKind},
		Patterns: append([]sqlext.Pattern{
			{Name: sqlCharset, Site: sqlext.ColumnOption, Words: []string{"CHARSET"}},
			{Name: sqlCharacterSet, Site: sqlext.ColumnOption, Words: []string{"CHARACTER", "SET"}},
			{Name: sqlOnUpdate, Site: sqlext.ColumnOption, Words: []string{"ON", "UPDATE"}},
			{Name: sqlBlockSize, Site: sqlext.IndexOption, Words: []string{"KEY_BLOCK_SIZE"}},
			{Name: sqlWithParser, Site: sqlext.IndexOption, Words: []string{"WITH", "PARSER"}},
			{Name: sqlPartitionBy, Site: sqlext.TableOption, Words: []string{"PARTITION", "BY"}, Targeted: true},
		}, partitionOperations()...),
		Parser:   sqlParser{},
		Coverage: func(sqlext.CoverageRequest) (schemaext.Coverage, error) { return sourceCoverage() },
	}
}

// sqlParser reads the column and key options the owner's patterns claim.
type sqlParser struct{}

// ParseSQL reads every claim of one document. The claims of one element are
// combined, and the element's last claim carries the facets they leave.
func (sqlParser) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	elements := make(map[int]*elementOptions)
	var order []int
	values := make([]sqlext.Value, len(request.Claims))
	for i, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return sqlext.Result{}, err
		}
		if claim.Pattern == sqlPartitionBy {
			facets, err := readPartitionBy(claim)
			if err != nil {
				return sqlext.Result{}, err
			}
			values[i] = sqlext.Value{Facets: facets}
			continue
		}
		element := elements[claim.Definition]
		if element == nil {
			element = &elementOptions{}
			elements[claim.Definition] = element
			order = append(order, claim.Definition)
		}
		if err := element.read(request.Target, claim); err != nil {
			return sqlext.Result{}, err
		}
		element.last = i
	}
	for _, definition := range order {
		element := elements[definition]
		facets, err := element.facets()
		if err != nil {
			return sqlext.Result{}, err
		}
		values[element.last] = sqlext.Value{Facets: facets}
	}
	return sqlext.Result{Values: values}, nil
}

// elementOptions are the options one column definition or one key carries so
// far.
type elementOptions struct {
	key       bool
	column    mysqlschema.ColumnSettings
	blockSize uint64
	parser    string
	// last is the element's last claim, which carries its facets.
	last int
}

// read reads one claim onto the options of its element.
// partitionOperations claims an ALTER TABLE statement whose first operation
// changes or maintains the table's partitions on MySQL or MariaDB, by the
// operation's opening words, in a document that names either target.
func partitionOperations() []sqlext.Pattern {
	operations := [][]string{
		{"PARTITION", "BY"}, {"REMOVE", "PARTITIONING"}, {"ADD", "PARTITION"}, {"DROP", "PARTITION"},
		{"TRUNCATE", "PARTITION"}, {"COALESCE", "PARTITION"}, {"REORGANIZE", "PARTITION"}, {"EXCHANGE", "PARTITION"},
		{"ANALYZE", "PARTITION"}, {"CHECK", "PARTITION"}, {"OPTIMIZE", "PARTITION"}, {"REBUILD", "PARTITION"},
		{"REPAIR", "PARTITION"}, {"DISCARD", "PARTITION"}, {"IMPORT", "PARTITION"}, {"CONVERT", "PARTITION"},
		{"CONVERT", "TABLE"},
	}
	patterns := make([]sqlext.Pattern, 0, len(operations))
	for _, words := range operations {
		patterns = append(patterns, sqlext.Pattern{
			Name: sqlAlterPartition + strings.Join(words, " "), Site: sqlext.Statement, Words: []string{"ALTER", "TABLE"},
			AfterName: words, Targeted: true,
		})
	}
	return patterns
}

func (e *elementOptions) read(target string, claim sqlext.Claim) error {
	if operation, ok := strings.CutPrefix(claim.Pattern, sqlAlterPartition); ok {
		return ptaherr.At(claim.Offset, mysqlpartition.Refusal(operation+" in an ALTER TABLE statement of a schema document, on table "+
			alteredTable(target, claim)+"; declare the partitioning with PARTITION BY in its CREATE TABLE"))
	}
	switch claim.Pattern {
	case sqlCharset, sqlCharacterSet, sqlOnUpdate:
		settings, err := readColumnOption(target, claim, e.column)
		e.column = settings
		return err
	case sqlBlockSize:
		e.key = true
		size, err := readBlockSize(target, claim)
		e.blockSize = size
		return err
	case sqlWithParser:
		e.key = true
		name, err := readParser(target, claim)
		e.parser = name
		return err
	default:
		return fmt.Errorf("%w: MySQL SQL pattern %q", schemaext.ErrInvalidValue, claim.Pattern)
	}
}

// facets are the facets the element's options leave: a key's block size and
// parser, or a column's settings.
func (e *elementOptions) facets() (schemaext.Facets, error) {
	if !e.key {
		return mysqlschema.WithColumnSettings(schemaext.Facets{}, e.column)
	}
	facets, err := mysqlschema.WithIndexBlockSize(schemaext.Facets{}, e.blockSize)
	if err != nil || e.parser == "" {
		return facets, err
	}
	return mysqlschema.WithIndexOptions(facets, mysqlschema.DesiredIndex{Parser: e.parser})
}

// readColumnOption reads one claim onto the settings its column carries so
// far.
func readColumnOption(target string, claim sqlext.Claim, settings mysqlschema.ColumnSettings) (mysqlschema.ColumnSettings, error) {
	tokens := newOptionTokens(target, claim)
	switch claim.Pattern {
	case sqlCharset:
		tokens.next() // CHARSET
		name, err := tokens.name()
		if err != nil {
			return mysqlschema.ColumnSettings{}, fmt.Errorf("expected charset name: %w", err)
		}
		settings.Charset = name
	case sqlCharacterSet:
		tokens.next() // CHARACTER
		tokens.next() // SET
		current := tokens.current()
		if current.Type != lexer.TokenIdentifier {
			return mysqlschema.ColumnSettings{}, ptaherr.At(tokens.position(), fmt.Errorf("expected a character set name after CHARACTER SET"))
		}
		settings.Charset = current.Value
		tokens.next()
	default: // sqlOnUpdate
		tokens.next() // ON
		tokens.next() // UPDATE
		expression := strings.TrimSpace(tokens.rest())
		if expression == "" {
			return mysqlschema.ColumnSettings{}, ptaherr.At(tokens.position(), fmt.Errorf("expected an expression after ON UPDATE"))
		}
		settings.OnUpdate = expression
		return settings, nil
	}
	if rest := tokens.current(); rest.Type != lexer.TokenEOF {
		return mysqlschema.ColumnSettings{}, ptaherr.At(tokens.position(), fmt.Errorf("unexpected %q after the character set", rest.Value))
	}
	return settings, nil
}

// readBlockSize reads `KEY_BLOCK_SIZE [=] n`, a hint the target's server
// keeps as written.
func readBlockSize(target string, claim sqlext.Claim) (uint64, error) {
	tokens := newOptionTokens(target, claim)
	start := tokens.position()
	tokens.next() // KEY_BLOCK_SIZE
	if equals := tokens.current(); equals.MatchOperatorValue("=") {
		tokens.next()
	}
	size, err := strconv.ParseUint(tokens.current().Value, 10, 64)
	if err != nil {
		return 0, ptaherr.At(start, fmt.Errorf("KEY_BLOCK_SIZE: expected a non-negative integer"))
	}
	if err := mysqlindex.ValidateBlockSize(target, size); err != nil {
		return 0, err
	}
	tokens.next()
	if rest := tokens.current(); rest.Type != lexer.TokenEOF {
		return 0, ptaherr.At(tokens.position(), fmt.Errorf("unexpected %q after the block size", rest.Value))
	}
	return size, nil
}

// readParser reads `WITH PARSER name`, the plugin a FULLTEXT index tokenizes
// its text with. The name is kept without the backticks a dump writes around
// it.
//
// The clause belongs to FULLTEXT alone, and is refused on any other key
// rather than ignored. MySQL 26.7 and MariaDB 12.3 both answer `ERROR 1064`
// to `KEY k (a) WITH PARSER ngram`, and the renderer writes the clause
// whatever the type, so reading it would write DDL neither engine takes.
func readParser(target string, claim sqlext.Claim) (string, error) {
	tokens := newOptionTokens(target, claim)
	tokens.next() // WITH
	tokens.next() // PARSER
	name, err := tokens.name()
	if err != nil {
		return "", fmt.Errorf("expected a parser name after WITH PARSER: %w", err)
	}
	if claim.IndexType != "FULLTEXT" {
		return "", fmt.Errorf("WITH PARSER belongs to a FULLTEXT index, and this one is %s", describeIndexType(claim.IndexType))
	}
	if rest := tokens.current(); rest.Type != lexer.TokenEOF {
		return "", ptaherr.At(tokens.position(), fmt.Errorf("unexpected %q after the parser name", rest.Value))
	}
	return unquoteBackticks(name), nil
}

// describeIndexType names a key's type for a diagnostic, and says "an
// ordinary index" rather than printing an empty string for the plain one.
func describeIndexType(indexType string) string {
	if indexType == "" {
		return "an ordinary index"
	}
	return indexType
}

// unquoteBackticks is name without the backticks that quote it, a doubled
// backtick standing for one inside, and name itself when it is not quoted.
func unquoteBackticks(name string) string {
	if len(name) < 2 || name[0] != '`' || name[len(name)-1] != '`' {
		return name
	}
	return strings.ReplaceAll(name[1:len(name)-1], "``", "`")
}

// alteredTable is the table an ALTER TABLE statement claim names, as the
// statement writes it.
func alteredTable(target string, claim sqlext.Claim) string {
	tokens := newOptionTokens(target, claim)
	tokens.skipSpace()
	tokens.next()
	tokens.next()
	first, last := tokens.current(), tokens.current()
	for tokens.next(); tokens.current().Value == "."; tokens.next() {
		tokens.next()
		last = tokens.current()
	}
	return claim.Text[first.Start:last.End]
}

// optionTokens is a claimed option as the frontend's lexer reads it for the
// document's target, positioned against the document.
type optionTokens struct {
	text   string
	offset int
	tokens []lexer.Token
	pos    int
}

func newOptionTokens(target string, claim sqlext.Claim) *optionTokens {
	options := lexer.Options{}
	if target != "" {
		options = dialectlexer.Options(target)
	}
	scan := lexer.NewLexerWithOptions(claim.Text, options)
	tokens := &optionTokens{text: claim.Text, offset: claim.Offset}
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		tokens.tokens = append(tokens.tokens, token)
	}
	return tokens
}

// current is the token at the cursor, an EOF token at the end of the option.
func (t *optionTokens) current() lexer.Token {
	if t.pos >= len(t.tokens) {
		return lexer.Token{Type: lexer.TokenEOF, Start: len(t.text), End: len(t.text)}
	}
	return t.tokens[t.pos]
}

// next steps past the token at the cursor and the whitespace, comments and
// version-guarded spans after it, as the frontend steps over them.
func (t *optionTokens) next() {
	t.pos++
	t.skipSpace()
}

// skipSpace steps over whitespace, comments and version-guarded spans at the
// cursor.
func (t *optionTokens) skipSpace() {
	for {
		switch t.current().Type {
		case lexer.TokenWhitespace, lexer.TokenComment, lexer.TokenUnknown:
			t.pos++
		default:
			return
		}
	}
}

// position is where the token at the cursor stands in the document.
func (t *optionTokens) position() int {
	return t.offset + t.current().Start
}

// rest is the option's text from the cursor to its end.
func (t *optionTokens) rest() string {
	return t.text[t.current().Start:]
}

// name reads a name as the frontend reads an identifier: a word, a
// double-quoted name, or a bracketed one, as written.
func (t *optionTokens) name() (string, error) {
	current := t.current()
	if current.MatchOperatorValue("[") {
		return t.bracketed()
	}
	if current.Type != lexer.TokenIdentifier && (current.Type != lexer.TokenString || !strings.HasPrefix(current.Value, `"`)) {
		return "", ptaherr.At(t.position(), fmt.Errorf("expected identifier, got %s", current.Type))
	}
	t.next()
	return current.Value, nil
}

// bracketed reads a bracketed name, `]]` standing for a bracket inside it,
// every token between the brackets kept as written.
func (t *optionTokens) bracketed() (string, error) {
	start := t.position()
	var value strings.Builder
	value.WriteString(t.current().Value)
	t.pos++
	for {
		current := t.current()
		if current.Type == lexer.TokenEOF {
			return "", ptaherr.At(start, fmt.Errorf("unterminated bracketed identifier"))
		}
		value.WriteString(current.Value)
		t.pos++
		if !current.MatchOperatorValue("]") {
			continue
		}
		if next := t.current(); !next.MatchOperatorValue("]") {
			t.skipSpace()
			return value.String(), nil
		}
		value.WriteString(t.current().Value)
		t.pos++
	}
}

// readPartitionBy reads a claimed `PARTITION BY` table option as the table's
// declared partitioning, with each refusal placed in the document.
func readPartitionBy(claim sqlext.Claim) (schemaext.Facets, error) {
	partitioning, err := mysqlpartition.ParseForEngine(claim.Text, claim.TableOptions["ENGINE"])
	if err != nil {
		if located, ok := errors.AsType[*mysqlpartition.Error](err); ok {
			return schemaext.Facets{}, ptaherr.At(claim.Offset+located.Offset, fmt.Errorf("PARTITION BY on table %s: %w", claim.Subject, located.Err))
		}
		return schemaext.Facets{}, ptaherr.At(claim.Offset, err)
	}
	declared := mysqlschema.DesiredPartition(partitioning)
	return mysqlschema.WithDesiredPartition(schemaext.Facets{}, &declared)
}
