package mysqlpartition

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/lexer"
)

// Parse reads a partitioning clause: the text after PARTITION BY, or the
// whole clause with its opening words, as a SQL document writes it.
//
//	RANGE (expr) | RANGE COLUMNS (col, ...) (partition, ...)
//	LIST (expr) | LIST COLUMNS (col, ...) (partition, ...)
//	[LINEAR] HASH (expr) [PARTITIONS n] [(partition, ...)]
//	[LINEAR] KEY (col, ...) [PARTITIONS n] [(partition, ...)]
//
// A partition is `PARTITION name [VALUES LESS THAN {(list) | MAXVALUE} |
// VALUES IN (list)] [COMMENT [=] 'text']`. The bound of a RANGE or LIST partition that is not a
// COLUMNS form is a list of whole numbers, NULL in a LIST, or MAXVALUE: the
// server stores an expression there as the number it evaluates to, which
// no comparison could read back as the expression written.
//
// A form the model does not hold is refused with [Refusal]: SUBPARTITION BY,
// SYSTEM_TIME, KEY ALGORITHM, MariaDB's DEFAULT partition of a LIST table,
// partition options except COMMENT (see [ParseForEngine] for ENGINE),
// and a version guard inside the clause. Every error is an [*Error] that says where the
// refusal stands.
func Parse(text string) (mysqlschema.Partitioning, error) {
	return parse(&scanner{text: text})
}

// ParseForEngine reads text as [Parse] does, in a CREATE TABLE statement whose
// table states engine, empty where it states none. It also accepts a
// partition's `[STORAGE] ENGINE [=] name` naming that engine, as mysqldump
// and SHOW CREATE TABLE write on every partition, and reads it as absent: the
// server keeps every partition of a table in one engine, and refuses a mix,
// so the option says nothing the table does not. A partition engine that
// differs from the table's, or one on a table that states no engine, is
// refused with [Refusal], since it decides the table's engine.
func ParseForEngine(text, engine string) (mysqlschema.Partitioning, error) {
	return parse(&scanner{text: text, engine: engine, engineOption: true})
}

func parse(s *scanner) (mysqlschema.Partitioning, error) {
	text, err := partitionWithoutComments(s.text)
	if err != nil {
		return mysqlschema.Partitioning{}, err
	}
	s.text = text
	if s.peekWords("PARTITION", "BY") {
		s.word()
		s.word()
	}
	p, err := s.partitioning()
	if err != nil {
		return mysqlschema.Partitioning{}, err
	}
	if err := p.Validate(); err != nil {
		return mysqlschema.Partitioning{}, &Error{Offset: 0, Err: err}
	}
	return p, nil
}

// partitionWithoutComments masks comments before the parser reads groups and
// lists. The offsets still point into the written clause.
func partitionWithoutComments(text string) (string, error) {
	var masked []byte
	scan := lexer.NewLexerWithOptions(text, partitionLexing)
	for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
		if strings.HasPrefix(token.Value, "/*!") || strings.HasPrefix(token.Value, "/*M!") {
			return "", &Error{Offset: token.Start, Err: Refusal("a version-guarded comment inside PARTITION BY")}
		}
		if token.Type != lexer.TokenComment {
			continue
		}
		if masked == nil {
			masked = []byte(text)
		}
		blank(masked, token.Start, token.End)
	}
	if masked != nil {
		return string(masked), nil
	}
	return text, nil
}

func (s *scanner) partitioning() (mysqlschema.Partitioning, error) {
	var p mysqlschema.Partitioning
	start := s.skip()
	method := strings.ToUpper(s.word())
	if method == "LINEAR" {
		p.Linear = true
		method = strings.ToUpper(s.word())
	}
	switch method {
	case mysqlschema.PartitionRange, mysqlschema.PartitionList, mysqlschema.PartitionHash, mysqlschema.PartitionKey:
		p.Method = method
	case "SYSTEM_TIME":
		return p, s.refuse(start, "PARTITION BY SYSTEM_TIME")
	case "":
		return p, s.fail(start, "expected RANGE, LIST, HASH or KEY after PARTITION BY")
	default:
		return p, s.fail(start, "expected RANGE, LIST, HASH or KEY after PARTITION BY, got %q", method)
	}
	if err := s.key(&p); err != nil {
		return p, err
	}
	if s.peekWords("PARTITIONS") {
		s.word()
		at := s.skip()
		count, err := strconv.ParseUint(s.word(), 10, 64)
		if err != nil || count == 0 {
			return p, s.fail(at, "PARTITIONS: expected a positive whole number")
		}
		p.Count = count
	}
	if s.peekWords("SUBPARTITION") {
		return p, s.refuse(s.skip(), "SUBPARTITION BY")
	}
	if s.peek() == '(' {
		partitions, err := s.definitions(p)
		if err != nil {
			return p, err
		}
		p.Partitions = partitions
		if p.Count > 0 && uint64(len(partitions)) != p.Count {
			return p, s.fail(start, "PARTITIONS %d does not match the %d partitions defined", p.Count, len(partitions))
		}
		p.Count = 0
	}
	if at := s.skip(); at < len(s.text) {
		return p, s.fail(at, "unexpected %q after the partitioning", s.text[at:])
	}
	return p, nil
}

// key reads what the method partitions by: an expression, or COLUMNS and
// a column list, or KEY's column list.
func (s *scanner) key(p *mysqlschema.Partitioning) error {
	at := s.skip()
	columns := p.Method == mysqlschema.PartitionKey
	if p.Method == mysqlschema.PartitionKey && s.peekWords("ALGORITHM") {
		return s.refuse(at, "PARTITION BY KEY ALGORITHM")
	}
	if (p.Method == mysqlschema.PartitionRange || p.Method == mysqlschema.PartitionList) && s.peekWords("COLUMNS") {
		s.word()
		columns = true
		at = s.skip()
	}
	if s.peek() != '(' {
		return s.fail(at, "expected ( after PARTITION BY %s", p.Method)
	}
	inner, err := s.group()
	if err != nil {
		return err
	}
	if !columns {
		p.Expr = strings.TrimSpace(inner)
		if p.Expr == "" {
			return s.fail(at, "PARTITION BY %s needs an expression", p.Method)
		}
		return nil
	}
	for _, item := range splitTopLevel(inner) {
		name, ok := identifier(strings.TrimSpace(item))
		if !ok {
			return s.fail(at, "expected a column name, got %q", strings.TrimSpace(item))
		}
		p.Columns = append(p.Columns, name)
	}
	if len(p.Columns) == 0 && p.Method != mysqlschema.PartitionKey {
		return s.fail(at, "PARTITION BY %s COLUMNS needs a column", p.Method)
	}
	return nil
}

// definitions reads the parenthesized partition definitions.
func (s *scanner) definitions(p mysqlschema.Partitioning) ([]mysqlschema.PartitionDefinition, error) {
	at := s.skip()
	inner, err := s.group()
	if err != nil {
		return nil, err
	}
	base := at + 1
	var result []mysqlschema.PartitionDefinition
	for _, item := range splitTopLevelOffsets(inner) {
		definition, err := (&scanner{text: item.text, engine: s.engine, engineOption: s.engineOption}).definition(p)
		if located, ok := errors.AsType[*Error](err); ok {
			located.Offset += base + item.offset
		}
		if err != nil {
			return nil, err
		}
		result = append(result, definition)
	}
	return result, nil
}

// definition reads one `PARTITION name [VALUES ...]`.
func (s *scanner) definition(p mysqlschema.Partitioning) (mysqlschema.PartitionDefinition, error) {
	var d mysqlschema.PartitionDefinition
	at := s.skip()
	if !s.peekWords("PARTITION") {
		return d, s.fail(at, "expected PARTITION name")
	}
	s.word()
	at = s.skip()
	name, ok := identifier(s.token())
	if !ok {
		return d, s.fail(at, "expected a partition name")
	}
	d.Name = name
	at = s.skip()
	if s.peekWords("DEFAULT") {
		return d, s.refuse(at, "the DEFAULT partition "+name)
	}
	if s.peekWords("VALUES") {
		s.word()
		values, err := s.bound(p, at)
		if err != nil {
			return d, err
		}
		d.Values = values
	}
	if err := s.partitionOptions(&d); err != nil {
		return d, err
	}
	if at := s.skip(); at < len(s.text) {
		if s.peekWords("SUBPARTITION") {
			return d, s.refuse(at, "SUBPARTITION of partition "+name)
		}
		return d, s.refuse(at, fmt.Sprintf("partition option %s on partition %s", strings.ToUpper(s.word()), name))
	}
	ranged := p.Method == mysqlschema.PartitionRange || p.Method == mysqlschema.PartitionList
	if ranged && d.Values == "" {
		return d, s.fail(at, "partition %s of PARTITION BY %s needs VALUES", name, p.Method)
	}
	return d, nil
}

// partitionOptions accepts COMMENT before or after a matching ENGINE.
func (s *scanner) partitionOptions(d *mysqlschema.PartitionDefinition) error {
	before := s.peekWords("COMMENT")
	if before {
		if err := s.partitionComment(d); err != nil {
			return err
		}
	}
	if err := s.partitionEngine(d.Name); err != nil {
		return err
	}
	if !before && s.peekWords("COMMENT") {
		return s.partitionComment(d)
	}
	return nil
}

func (s *scanner) partitionComment(d *mysqlschema.PartitionDefinition) error {
	s.word()
	if s.peek() == '=' {
		s.pos++
	}
	at := s.skip()
	if s.peek() != '\'' && s.peek() != '"' {
		return s.fail(at, "partition %s needs a quoted COMMENT", d.Name)
	}
	s.pos = quotedEnd(s.text, at)
	value, ok := lexer.StringValue(s.text[at:s.pos], partitionLexing)
	if !ok {
		return s.fail(at, "partition %s has an invalid COMMENT", d.Name)
	}
	d.Comment = value
	return nil
}

// partitionEngine reads a `[STORAGE] ENGINE [=] name` after the bound of
// partition name where [ParseForEngine] accepts one, and leaves any other
// text for the caller to refuse.
func (s *scanner) partitionEngine(name string) error {
	at := s.skip()
	if !s.engineOption || !s.peekWords("ENGINE") && !s.peekWords("STORAGE", "ENGINE") {
		return nil
	}
	if s.peekWords("STORAGE") {
		s.word()
	}
	s.word()
	if s.skip() < len(s.text) && s.text[s.pos] == '=' {
		s.pos++
	}
	stated, _ := identifier(s.token())
	table, _ := identifier(s.engine)
	switch {
	case table == "":
		return s.refuse(at, fmt.Sprintf("partition option ENGINE %s on partition %s of a table that states no ENGINE", stated, name))
	case !strings.EqualFold(stated, table):
		return s.refuse(at, fmt.Sprintf("partition option ENGINE %s on partition %s, which differs from the table's ENGINE %s", stated, name, table))
	}
	return nil
}

// bound reads what follows VALUES for the method p has.
func (s *scanner) bound(p mysqlschema.Partitioning, at int) (string, error) {
	switch {
	case p.Method == mysqlschema.PartitionRange && s.peekWords("LESS", "THAN"):
		s.word()
		s.word()
		if s.peekWords("MAXVALUE") {
			s.word()
			return "MAXVALUE", nil
		}
	case p.Method == mysqlschema.PartitionList && s.peekWords("IN"):
		s.word()
	case p.Method == mysqlschema.PartitionRange:
		return "", s.fail(at, "a RANGE partition is bounded with VALUES LESS THAN")
	case p.Method == mysqlschema.PartitionList:
		return "", s.fail(at, "a LIST partition is bounded with VALUES IN")
	default:
		return "", s.fail(at, "a %s partition takes no VALUES", p.Method)
	}
	open := s.skip()
	if s.peek() != '(' {
		return "", s.fail(open, "expected ( after VALUES")
	}
	inner, err := s.group()
	if err != nil {
		return "", err
	}
	values := strings.TrimSpace(inner)
	if values == "" {
		return "", s.fail(open, "VALUES needs a value")
	}
	if len(p.Columns) == 0 {
		for _, item := range splitTopLevel(values) {
			if !wholeBound.MatchString(strings.TrimSpace(item)) {
				return "", s.fail(open, "the bound %q of a %s partition is not a whole number; the server stores an expression "+
					"as the number it evaluates to, so write that number, or use %s COLUMNS", strings.TrimSpace(item), p.Method, p.Method)
			}
		}
	}
	return values, nil
}

// wholeBound is a bound a RANGE or LIST partition that is not a COLUMNS form
// may state: a whole number, NULL or MAXVALUE.
var wholeBound = regexp.MustCompile(`(?i)^(-?\s*[0-9]+|NULL|MAXVALUE)$`)

// scanner reads the clause one token at a time.
type scanner struct {
	text string
	pos  int
	// engine is the engine the table states, which a partition's ENGINE
	// option must name where engineOption accepts one.
	engine       string
	engineOption bool
}

func (s *scanner) fail(at int, format string, args ...any) error {
	return &Error{Offset: at, Err: fmt.Errorf(format, args...)}
}

func (s *scanner) refuse(at int, subject string) error {
	return &Error{Offset: at, Err: Refusal(subject)}
}

// skip steps over white space and comments, and returns the position.
func (s *scanner) skip() int {
	for s.pos < len(s.text) {
		rest := s.text[s.pos:]
		switch {
		case rest[0] == ' ' || rest[0] == '\t' || rest[0] == '\n' || rest[0] == '\r':
			s.pos++
		case strings.HasPrefix(rest, "/*") && !strings.HasPrefix(rest, "/*!"):
			end := strings.Index(rest[2:], "*/")
			if end < 0 {
				s.pos = len(s.text)
				return s.pos
			}
			s.pos += end + 4
		case strings.HasPrefix(rest, "-- ") || rest[0] == '#':
			end := strings.IndexByte(rest, '\n')
			if end < 0 {
				s.pos = len(s.text)
				return s.pos
			}
			s.pos += end + 1
		default:
			return s.pos
		}
	}
	return s.pos
}

func (s *scanner) peek() byte {
	s.skip()
	if s.pos >= len(s.text) {
		return 0
	}
	return s.text[s.pos]
}

// peekWords reports whether the next words are words, without consuming
// them.
func (s *scanner) peekWords(words ...string) bool {
	saved := s.pos
	defer func() { s.pos = saved }()
	for _, want := range words {
		if !strings.EqualFold(s.word(), want) {
			return false
		}
	}
	return true
}

// word reads a bare word of letters, digits, underscores and dollar signs,
// and returns "" where none stands.
func (s *scanner) word() string {
	s.skip()
	start := s.pos
	for s.pos < len(s.text) && isWordByte(s.text[s.pos]) {
		s.pos++
	}
	return s.text[start:s.pos]
}

// token reads a word or a quoted name, as written.
func (s *scanner) token() string {
	s.skip()
	if s.pos < len(s.text) && (s.text[s.pos] == '`' || s.text[s.pos] == '"') {
		end := quotedEnd(s.text, s.pos)
		token := s.text[s.pos:end]
		s.pos = end
		return token
	}
	return s.word()
}

// group reads a parenthesized group and returns the text inside it.
func (s *scanner) group() (string, error) {
	start := s.skip()
	if start >= len(s.text) || s.text[start] != '(' {
		return "", s.fail(start, "expected (")
	}
	depth := 0
	for i := start; i < len(s.text); {
		switch c := s.text[i]; c {
		case '\'', '"', '`':
			i = quotedEnd(s.text, i)
			continue
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				s.pos = i + 1
				return s.text[start+1 : i], nil
			}
		}
		i++
	}
	return "", s.fail(start, "unbalanced parenthesis")
}

func isWordByte(c byte) bool {
	return c == '_' || c == '$' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= 0x80
}

// quotedEnd returns the position after the quoted text that opens at start,
// a doubled quote and, in a string, a backslash escaping the next byte.
func quotedEnd(text string, start int) int {
	quote := text[start]
	for i := start + 1; i < len(text); i++ {
		switch {
		case text[i] == '\\' && quote != '`':
			i++
		case text[i] == quote && i+1 < len(text) && text[i+1] == quote:
			i++
		case text[i] == quote:
			return i + 1
		}
	}
	return len(text)
}

// identifier reads a name, bare or quoted with backticks or double quotes,
// and reports whether text is exactly one.
func identifier(text string) (string, bool) {
	if text == "" {
		return "", false
	}
	if text[0] == '`' || text[0] == '"' {
		if quotedEnd(text, 0) != len(text) || len(text) < 2 {
			return "", false
		}
		quote := string(text[0])
		return strings.ReplaceAll(text[1:len(text)-1], quote+quote, quote), true
	}
	for i := range len(text) {
		if !isWordByte(text[i]) {
			return "", false
		}
	}
	return text, true
}

// piece is one top-level item of a comma-separated list and where it starts.
type piece struct {
	text   string
	offset int
}

// BoundValues splits a partition bound into its SQL values, keeping tuples and quoted commas intact.
func BoundValues(text string) []string { return splitTopLevel(text) }

func splitTopLevel(text string) []string {
	var result []string
	for _, item := range splitTopLevelOffsets(text) {
		result = append(result, item.text)
	}
	return result
}

// splitTopLevelOffsets splits text at the commas outside parentheses and
// quotes. Blank text has no items.
func splitTopLevelOffsets(text string) []piece {
	if strings.TrimSpace(text) == "" {
		return nil
	}
	var result []piece
	depth, start := 0, 0
	for i := 0; i < len(text); {
		switch c := text[i]; {
		case c == '\'' || c == '"' || c == '`':
			i = quotedEnd(text, i)
			continue
		case c == '(':
			depth++
		case c == ')':
			depth--
		case c == ',' && depth == 0:
			result = append(result, piece{text: text[start:i], offset: start})
			start = i + 1
		}
		i++
	}
	return append(result, piece{text: text[start:], offset: start})
}

// Columns reads a column list as information_schema.PARTITIONS reports the
// expression of a COLUMNS form and of KEY: names quoted with backticks and
// separated by commas. Empty text is no column.
func Columns(text string) ([]string, error) {
	var columns []string
	for _, item := range splitTopLevel(text) {
		name, ok := identifier(strings.TrimSpace(item))
		if !ok {
			return nil, fmt.Errorf("expected a column name, got %q", strings.TrimSpace(item))
		}
		columns = append(columns, name)
	}
	return columns, nil
}
