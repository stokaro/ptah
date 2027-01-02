package pgaggregatesource

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/feature/pgaggregate"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tableref"
)

// The names of the owner's SQL patterns.
const (
	createPattern  = "create-aggregate"
	replacePattern = "create-or-replace-aggregate"
	commentPattern = "comment-aggregate"
	dropPattern    = "drop-aggregate"
)

// SQL reads CREATE [OR REPLACE] AGGREGATE and COMMENT ON AGGREGATE. A later
// CREATE OR REPLACE of a declared aggregate takes its place and keeps its
// comment, as the server's does. DROP AGGREGATE is read as the command of a
// migration, which no schema file declares an aggregate with.
func SQL() sqlext.Extension {
	return sqlext.Extension{Owner: pgaggregate.Owner, Targets: pgaggregate.Targets(), Kinds: []schemaext.Kind{pgaggregate.Kind},
		Patterns: []sqlext.Pattern{
			{Name: createPattern, Site: sqlext.Statement, Words: []string{"CREATE", "AGGREGATE"}},
			{Name: replacePattern, Site: sqlext.Statement, Words: []string{"CREATE", "OR", "REPLACE", "AGGREGATE"}},
			{Name: commentPattern, Site: sqlext.Statement, Words: []string{"COMMENT", "ON", "AGGREGATE"}},
			{Name: dropPattern, Site: sqlext.Statement, Words: []string{"DROP", "AGGREGATE"}},
		},
		Parser:   statements{},
		Coverage: func(sqlext.CoverageRequest) (schemaext.Coverage, error) { return complete() },
	}
}

// statements reads the claimed statements of one document in order.
type statements struct{}

// ParseSQL reads each claim, so a COMMENT ON finds the aggregate a CREATE
// before it declared, in the document or in an earlier one of the load.
func (statements) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	if ctx == nil {
		return sqlext.Result{}, fmt.Errorf("%w: aggregate SQL requires a context", schemaext.ErrInvalidValue)
	}
	known := make(map[objectidentity.Key]schemaext.Object, len(request.Declared))
	for _, object := range request.Declared {
		known[object.Ref.Key()] = object
	}
	result := sqlext.Result{Values: make([]sqlext.Value, 0, len(request.Claims))}
	for _, claim := range request.Claims {
		if err := ctx.Err(); err != nil {
			return sqlext.Result{}, err
		}
		statement := newStatement(request.Target, claim)
		var value sqlext.Value
		var err error
		switch claim.Pattern {
		case commentPattern:
			value, err = statement.comment(known)
		case dropPattern:
			value, err = statement.drop()
		default:
			value, err = statement.create(claim.Pattern, known)
		}
		if err != nil {
			return sqlext.Result{}, err
		}
		for _, object := range slices.Concat(value.Objects, value.Replaces) {
			known[object.Ref.Key()] = object
		}
		result.Values = append(result.Values, value)
	}
	return result, ctx.Err()
}

// statement is one claimed statement as the target's lexer reads it.
type statement struct {
	text      string
	offset    int
	selection sqlext.Selection
	lexing    lexer.Options
	tokens    []lexer.Token
	pos       int
}

func newStatement(target string, claim sqlext.Claim) *statement {
	s := &statement{text: claim.Text, offset: claim.Offset, selection: claim.Selection, lexing: dialectlexer.Options(platform.Postgres)}
	if platform.NormalizeDialect(target) == "" {
		s.lexing = lexer.Options{BackslashEscapes: true}
	}
	scan := lexer.NewLexerWithOptions(claim.Text, s.lexing)
	for token := scan.NextToken(); token.Type != lexer.TokenEOF && token.Type != lexer.TokenSemicolon; token = scan.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			s.tokens = append(s.tokens, token)
		}
	}
	return s
}

func (s *statement) current() lexer.Token {
	if s.pos >= len(s.tokens) {
		return lexer.Token{Type: lexer.TokenEOF, Start: len(s.text), End: len(s.text)}
	}
	return s.tokens[s.pos]
}

func (s *statement) errorf(format string, values ...any) error {
	return ptaherr.At(s.offset+s.current().Start, fmt.Errorf(format, values...))
}

func (s *statement) operator(text string) bool {
	token := s.current()
	return token.MatchOperatorValue(text)
}

func (s *statement) expect(text string) error {
	if !s.operator(text) {
		return s.errorf("expected %q in the aggregate statement, got %q", text, s.current().Value)
	}
	s.pos++
	return nil
}

func (s *statement) skipWords(count int) { s.pos += count }

// name reads the name of an aggregate the document holds and the schema that
// holds it: the written one, the one the document selected, or none for the
// default one.
func (s *statement) name() (schema, name string, err error) {
	return s.nameIn(s.selection.Written, s.selection.Refusal)
}

// createdName is [statement.name] for an aggregate the statement creates, which
// a path of several schemas puts in the first of them; see
// [sqlext.Selection.Created].
func (s *statement) createdName() (schema, name string, err error) {
	if s.selection.Created != "" {
		return s.nameIn(s.selection.Created, nil)
	}
	return s.name()
}

// nameIn reads a name, and puts one of one part in the schema selected, or
// refuses it with refusal.
func (s *statement) nameIn(selected string, refusal error) (schema, name string, err error) {
	start := s.offset + s.current().Start
	first, err := s.identifier()
	if err != nil {
		return "", "", err
	}
	if s.operator(".") {
		s.pos++
		if name, err = s.identifier(); err != nil {
			return "", "", err
		}
		return first, name, nil
	}
	if refusal != nil {
		return "", "", ptaherr.At(start, refusal)
	}
	if selected == "" {
		return "", first, nil
	}
	return storedName(selected), first, nil
}

func (s *statement) identifier() (string, error) {
	token := s.current()
	if token.Type != lexer.TokenIdentifier && (token.Type != lexer.TokenString || !strings.HasPrefix(token.Value, `"`)) {
		return "", s.errorf("expected a name in the aggregate statement, got %q", token.Value)
	}
	s.pos++
	return storedName(token.Value), nil
}

// storedName is the name the server stores for one a statement writes: without
// its double quotes, or in lower case where it has none.
func storedName(written string) string {
	if len(written) > 1 && written[0] == '"' && written[len(written)-1] == '"' {
		return strings.ReplaceAll(written[1:len(written)-1], `""`, `"`)
	}
	return strings.ToLower(written)
}

// group reads a parenthesized list and returns the text and the tokens of each
// of its elements, the cursor on the opening parenthesis.
func (s *statement) group(label string) ([][]lexer.Token, error) {
	if err := s.expect("("); err != nil {
		return nil, err
	}
	var elements [][]lexer.Token
	var element []lexer.Token
	depth := 0
	for {
		token := s.current()
		switch {
		case token.Type == lexer.TokenEOF:
			return nil, s.errorf("the %s of the aggregate statement is not closed", label)
		case depth == 0 && token.MatchOperatorValue(")"):
			s.pos++
			if len(element) > 0 || len(elements) > 0 {
				elements = append(elements, element)
			}
			return elements, nil
		case depth == 0 && token.MatchOperatorValue(","):
			elements, element = append(elements, element), nil
			s.pos++
			continue
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		}
		element = append(element, token)
		s.pos++
	}
}

// source is the text the tokens stand in, as written.
func (s *statement) source(tokens []lexer.Token) string {
	if len(tokens) == 0 {
		return ""
	}
	return s.text[tokens[0].Start:tokens[len(tokens)-1].End]
}

// argumentList is the text of an argument list, its elements joined as the
// model writes them.
func (s *statement) argumentList(elements [][]lexer.Token) string {
	written := make([]string, len(elements))
	for i, element := range elements {
		written[i] = s.source(element)
	}
	return normalizedArguments(strings.Join(written, ", "))
}

// argumentsOnPath is an argument list whose types are written as [onPath]
// writes them.
func (s *statement) argumentsOnPath(arguments string) (string, error) {
	if !s.selects() {
		return arguments, nil
	}
	list := pgaggregate.ParseArguments(arguments)
	for _, half := range [][]pgaggregate.Argument{list.Direct, list.Aggregated} {
		for i := range half {
			named, err := s.onPath(half[i].Type, builtInType)
			if err != nil {
				return "", err
			}
			half[i].Type = named
		}
	}
	return list.String(), nil
}

// selects reports a document that selected a schema, or a search path the
// reader cannot follow, before the statement.
func (s *statement) selects() bool { return s.selection.Written != "" || s.selection.Refusal != nil }

// onPath writes the schema the document selected in front of a name of one
// part, which the server looks up along that path when it runs the statement.
// A name pg_catalog holds stays as written, since every path searches it first.
func (s *statement) onPath(written string, builtIn func(name string) bool) (string, error) {
	ref, ok := tableref.Parse(written)
	if !s.selects() || ok && ref.Qualified || builtIn(written) {
		return written, nil
	}
	if s.selection.Refusal != nil {
		return "", s.selection.Refusal
	}
	return s.selection.Written + "." + written, nil
}

func builtInType(name string) bool { return schemaprep.NamesBuiltInType(platform.Postgres, name) }

func builtInFunction(name string) bool {
	return schemaprep.NamesBuiltInFunction(platform.Postgres, storedName(name))
}

// builtInOrdering reports an operator pg_catalog's operator classes order by.
func builtInOrdering(name string) bool {
	return slices.Contains([]string{"<", ">", "~<~", "~>~", "*<", "*>"}, name)
}

// create reads CREATE [OR REPLACE] AGGREGATE. The form of old releases, whose
// one argument is the BASETYPE among the options, is read as the current one.
func (s *statement) create(pattern string, known map[objectidentity.Key]schemaext.Object) (sqlext.Value, error) {
	replace := pattern == replacePattern
	s.skipWords(2)
	if replace {
		s.skipWords(2)
	}
	schema, name, err := s.createdName()
	if err != nil {
		return sqlext.Value{}, err
	}
	elements, err := s.group("argument list")
	if err != nil {
		return sqlext.Value{}, err
	}
	arguments, oldStyle := "", s.current().Type == lexer.TokenEOF
	if !oldStyle {
		if len(elements) == 0 {
			return sqlext.Value{}, s.errorf("an aggregate over no argument is written with (*)")
		}
		arguments = s.argumentList(elements)
		if elements, err = s.group("option list"); err != nil {
			return sqlext.Value{}, err
		}
	}
	if s.current().Type != lexer.TokenEOF {
		return sqlext.Value{}, s.errorf("unexpected %q after the options of CREATE AGGREGATE", s.current().Value)
	}
	written, baseType, err := s.optionValues(elements)
	if err != nil {
		return sqlext.Value{}, err
	}
	switch {
	case oldStyle && baseType == "":
		return sqlext.Value{}, s.errorf("CREATE AGGREGATE %s needs its argument list, or BASETYPE in the form of old releases", name)
	case oldStyle && !strings.EqualFold(strings.Trim(baseType, `"'`), "any"):
		arguments = baseType
	case !oldStyle && baseType != "":
		return sqlext.Value{}, s.errorf("CREATE AGGREGATE %s states its arguments twice, in its argument list and in BASETYPE", name)
	}
	if arguments, err = s.argumentsOnPath(arguments); err != nil {
		return sqlext.Value{}, ptaherr.At(s.offset, err)
	}
	object, err := declare(schema, name, arguments, "", "", written, nil)
	if err != nil {
		return sqlext.Value{}, ptaherr.At(s.offset, fmt.Errorf("CREATE AGGREGATE %s: %w", name, err))
	}
	operation := &pgaggregate.Operation{Action: pgaggregate.Create, Schema: schema, Name: name, Aggregate: *object.Value.(*pgaggregate.Desired)}
	if !replace {
		return sqlext.Value{Statement: operation, Objects: []schemaext.Object{object}}, nil
	}
	operation.Action = pgaggregate.Replace
	held, declared := known[object.Ref.Key()]
	if !declared {
		return sqlext.Value{Statement: operation, Objects: []schemaext.Object{object}}, nil
	}
	replacement := object.Value.(*pgaggregate.Desired).Copy()
	if before, ok := held.Value.(*pgaggregate.Desired); ok {
		replacement.Comment = before.Comment
	}
	object.Value, object.Targets = replacement, held.Targets
	return sqlext.Value{Statement: operation, Replaces: []schemaext.Object{object}}, nil
}

// optionValues reads the options of CREATE AGGREGATE by the names of
// [options], and the BASETYPE of the form of old releases.
func (s *statement) optionValues(elements [][]lexer.Token) (written map[string]string, baseType string, err error) {
	written = make(map[string]string)
	for _, element := range elements {
		if len(element) == 0 {
			return nil, "", s.errorf("expected an option of CREATE AGGREGATE before the comma")
		}
		at := s.offset + element[0].Start
		key := strings.ToUpper(storedName(element[0].Value))
		value := ""
		if len(element) > 1 {
			if !element[1].MatchOperatorValue("=") || len(element) == 2 {
				return nil, "", ptaherr.At(at, fmt.Errorf("expected %s = value in CREATE AGGREGATE", key))
			}
			value = s.source(element[2:])
		}
		if key == "BASETYPE" {
			baseType = value
			continue
		}
		index := slices.IndexFunc(options, func(option option) bool { return slices.Contains(option.sql, key) })
		if index < 0 {
			return nil, "", ptaherr.At(at, fmt.Errorf("%w: CREATE AGGREGATE has no option %s", ptaherr.ErrUnsupportedFeature, key))
		}
		if _, twice := written[options[index].name]; twice {
			return nil, "", ptaherr.At(at, fmt.Errorf("CREATE AGGREGATE states %s twice", key))
		}
		if value, err = s.optionValue(options[index], value, element[min(2, len(element)):]); err != nil {
			return nil, "", ptaherr.At(at, err)
		}
		switch {
		case options[index].value == functionValue:
			value, err = s.onPath(value, builtInFunction)
		case options[index].value == typeValue:
			value, err = s.onPath(value, builtInType)
		case key == "SORTOP":
			value, err = s.onPath(value, builtInOrdering)
		}
		if err != nil {
			return nil, "", ptaherr.At(at, err)
		}
		written[options[index].name] = value
	}
	return written, baseType, nil
}

// optionValue is the value of an option without the quotes a string constant
// has. A flag without a value is set.
func (s *statement) optionValue(option option, value string, tokens []lexer.Token) (string, error) {
	if value == "" {
		if option.value == flagValue {
			return "true", nil
		}
		return "", fmt.Errorf("%w: %s of CREATE AGGREGATE needs a value", schemaext.ErrInvalidValue, option.sql[0])
	}
	if len(tokens) == 1 && tokens[0].Type == lexer.TokenString && !strings.HasPrefix(value, `"`) {
		text, ok := lexer.StringValue(value, s.lexing)
		if !ok {
			return "", fmt.Errorf("%w: %s of CREATE AGGREGATE has an invalid string constant", schemaext.ErrInvalidValue, option.sql[0])
		}
		return text, nil
	}
	return value, nil
}

// comment reads COMMENT ON AGGREGATE name (arguments) IS 'text'. An aggregate
// nothing declared before is refused by the reader of the load.
func (s *statement) comment(known map[objectidentity.Key]schemaext.Object) (sqlext.Value, error) {
	s.skipWords(3)
	schema, name, err := s.name()
	if err != nil {
		return sqlext.Value{}, err
	}
	elements, err := s.group("argument list")
	if err != nil {
		return sqlext.Value{}, err
	}
	arguments, err := s.argumentsOnPath(s.argumentList(elements))
	if err != nil {
		return sqlext.Value{}, ptaherr.At(s.offset, err)
	}
	if token := s.current(); !token.MatchIdentifierValue("IS") {
		return sqlext.Value{}, s.errorf("expected IS after COMMENT ON AGGREGATE %s", name)
	}
	s.pos++
	text := ""
	if token := s.current(); !token.MatchIdentifierValue("NULL") {
		value, ok := lexer.StringValue(token.Value, s.lexing)
		if token.Type != lexer.TokenString || !ok {
			return sqlext.Value{}, s.errorf("expected a string constant or NULL after IS")
		}
		text = value
	}
	s.pos++
	if s.current().Type != lexer.TokenEOF {
		return sqlext.Value{}, s.errorf("unexpected %q after COMMENT ON AGGREGATE", s.current().Value)
	}
	ref := pgaggregate.Ref(schema, name, arguments)
	held, found := known[ref.Key()]
	declared, ok := held.Value.(*pgaggregate.Desired)
	if !found || !ok {
		return sqlext.Value{}, ptaherr.At(s.offset, fmt.Errorf("%w: COMMENT ON AGGREGATE %s names an aggregate this schema does not declare before it",
			sqlext.ErrUndeclared, cmp.Or(pgaggregate.Name(ref), tableref.CanonicalExact(schema, name))))
	}
	commented := declared.Copy()
	commented.Comment = text
	held.Value = commented
	operation := &pgaggregate.Operation{Action: pgaggregate.SetComment, Schema: schema, Name: name, Aggregate: *commented}
	return sqlext.Value{Statement: operation, Replaces: []schemaext.Object{held}}, nil
}

// drop reads DROP AGGREGATE [IF EXISTS] name (arguments) [CASCADE | RESTRICT]
// of one aggregate.
func (s *statement) drop() (sqlext.Value, error) {
	s.skipWords(2)
	if token := s.current(); token.MatchIdentifierValue("IF") {
		s.skipWords(1)
		if token := s.current(); !token.MatchIdentifierValue("EXISTS") {
			return sqlext.Value{}, s.errorf("expected EXISTS after DROP AGGREGATE IF")
		}
		s.skipWords(1)
	}
	schema, name, err := s.name()
	if err != nil {
		return sqlext.Value{}, err
	}
	elements, err := s.group("argument list")
	if err != nil {
		return sqlext.Value{}, err
	}
	arguments, err := s.argumentsOnPath(s.argumentList(elements))
	if err != nil {
		return sqlext.Value{}, ptaherr.At(s.offset, err)
	}
	if token := s.current(); token.MatchIdentifierValue("CASCADE") || token.MatchIdentifierValue("RESTRICT") {
		s.pos++
	}
	if s.current().Type != lexer.TokenEOF {
		return sqlext.Value{}, s.errorf("unexpected %q after DROP AGGREGATE %s", s.current().Value, name)
	}
	return sqlext.Value{Statement: &pgaggregate.DropCommand{Schema: schema, Name: name, Arguments: arguments},
		UnmodeledReason: "DROP AGGREGATE is a migration operation; a schema file leaves the aggregate out"}, nil
}
