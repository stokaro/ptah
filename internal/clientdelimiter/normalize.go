package clientdelimiter

import (
	"slices"
	"sort"
	"strings"
	"unicode"

	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlbatch"
)

// Origins maps an offset in the text [Normalize] returned to the offset in the
// text it was given. The zero value is the identity: a script with no directive
// comes back unchanged. A refusal of the rewritten text reports its place in the
// file through it, since a removed directive line moves everything below it.
type Origins []origin

// origin says that the rewritten text from output on stands at input on in the
// written text, byte for byte up to the next origin.
type origin struct{ output, input int }

func (o *Origins) add(output, input int) {
	*o = append(*o, origin{output: output, input: input})
}

// Of returns the offset in the written text of offset in the rewritten text.
func (o Origins) Of(offset int) int {
	at := sort.Search(len(o), func(i int) bool { return o[i].output > offset }) - 1
	if at < 0 {
		return offset
	}
	return o[at].input + offset - o[at].output
}

// Rules says how the dialect a script is written for spells a quoted literal,
// which decides where a literal ends and so whether a line that looks like a
// directive stands inside one.
type Rules struct {
	// BackslashEscapes reads a backslash inside a quoted literal as an escape
	// (MySQL, MariaDB, ClickHouse). Where it is false, a backslash is an
	// ordinary character and `'a\'` is a whole literal.
	BackslashEscapes bool
	// EscapeStrings reads an E'...' literal, whose backslashes escape even
	// where BackslashEscapes is false (the PostgreSQL family).
	EscapeStrings bool
	// DollarQuotes reads $tag$...$tag$ as a literal (the PostgreSQL family).
	// Elsewhere a dollar sign is an ordinary character, as in the MySQL name
	// `a$b$`.
	DollarQuotes bool
	// DollarTags is how the tag of such a literal is spelled, by the rule the
	// shared lexer reads, so the rewrite and the statement splitter agree on
	// where a body opens. The zero value is the PostgreSQL family's.
	DollarTags lexer.DollarTagRule
	// DollarParameters reads a dollar sign followed by a digit as a positional
	// parameter that ends with its digits ([lexer.ParameterEnd]), as the
	// shared lexer reads it for the PostgreSQL family, so a dollar sign right
	// after the digits may open a body.
	DollarParameters bool
	// LineComments are the markers, beside "--", that open a comment running
	// to the end of the line: "#" for MySQL and MariaDB, "#" and "//" for
	// ClickHouse. Elsewhere "#" is an operator or a temporary-name prefix.
	LineComments []string
	// LineCommentsDeclared says LineComments comes from a dialect and is the
	// whole list: each marker opens a comment whatever follows it. Unset, the
	// rules are those of a script with no dialect, where a "#" followed by an
	// operator character is not a comment.
	LineCommentsDeclared bool
	// ExecutableCommentEnd reads a dump guard starting at the beginning of
	// text, returning its end offset or zero when it is an ordinary comment.
	ExecutableCommentEnd func(text string) int
	// BracketIdentifiers reads [name] as one quoted name (SQL Server), so a
	// quote inside the brackets opens no literal.
	BracketIdentifiers bool
	// BatchSeparator is the word that ends a batch alone on its line, such
	// as GO, and TerminatorLine the text that ends a statement alone on its
	// line, such as the "/" of SQL*Plus. Either ends the statement before it.
	BatchSeparator string
	TerminatorLine string
	// KeepsSemicolon reports whether the last semicolon of script, which is
	// read from the start of a statement, is a line of a compound body and so
	// ends nothing. Set it where a line of a body may begin with a name, as a
	// PL/SQL declaration does; nil means a semicolon ends a statement.
	KeepsSemicolon func(script string) bool
}

// legacyRules is what a script with no dialect is read with: a backslash
// escapes in every kind of literal, $tag$ quotes and # starts a comment.
var legacyRules = Rules{BackslashEscapes: true, EscapeStrings: true, DollarQuotes: true, LineComments: []string{"#"}}

// Normalize rewrites a script's client delimiter directives into regular
// semicolon-terminated SQL, and returns where each part of the result came from.
// core/sqlutil.NormalizeClientDelimiters documents the rewrite. A script with
// no dialect is read with a backslash as an escape in every literal; use
// [NormalizeFor] where the dialect is known.
func Normalize(input string) (string, Origins) {
	return NormalizeFor(input, legacyRules)
}

// NormalizeFor is [Normalize] for a script whose literals are spelled by rules.
//
// A directive is honored only where a statement could begin to be read: a line
// inside a quoted literal, a dollar-quoted body or a block comment is text
// that happens to look like one, and stays where it was written. So does a
// DELIMITER line inside an open statement, such as a column named delimiter:
// as in the mysql client, the line is read only where nothing but white space
// and comments stands after the last terminator, which under a delimiter a
// directive declared is that delimiter and not a semicolon. The Atlas form is
// a comment, so it is read wherever it stands outside a literal.
func NormalizeFor(input string, rules Rules) (string, Origins) {
	script := ReadFor(input, rules)
	return script.Text, script.Origins
}

// Script is a script whose client delimiter directives were read: the text
// [NormalizeFor] rewrites it into, where each part of that text was written,
// and the statements the script delimits itself.
//
// The zero value is a script with no text. A script with no directive is
// Script{Text: input}: its text is what was written, and it delimits nothing.
type Script struct {
	// Text is the script rewritten into semicolon-terminated SQL.
	Text string
	// Origins maps an offset in Text to the offset in the written script.
	Origins Origins
	// pieces are the statements the script delimits itself, in order.
	pieces []Piece
	// boundaries are the spans of the written script that end a statement
	// and belong to none, in order: each directive line, and each delimiter
	// a directive declared.
	boundaries []Span
}

// Span is a range of the written script, Start included and End excluded.
type Span struct {
	Start, End int
}

// Boundaries returns the spans of the written script that end a statement and
// belong to none, in order: each directive line, its line break included, and
// each delimiter a directive declared. A reader that reads the written script
// rather than [Script.Text], as the lint scanner does, ends a statement at
// each, as [Script.Statement] ends one in the rewrite. A script with no
// directive has none.
func (s Script) Boundaries() []Span {
	return slices.Clone(s.boundaries)
}

// Piece is a statement a script delimits itself: one that stands under a
// delimiter a directive declared, such as `DELIMITER //`, and runs from the
// directive or the delimiter before it to the next delimiter, the next
// directive or the end of the script. Offsets are in [Script.Text].
//
// Text[Start:End] is the statement as the script wrote it, the delimiter left
// out. A semicolon written before the delimiter, as in `END;//`, is part of
// it, since the mysql client sends the text before the delimiter as it stands.
// Leading and trailing white space and comments are part of it too.
type Piece struct {
	Start, End int
	// Next is where the text after the statement begins. It is past the
	// semicolon the rewrite wrote for the delimiter, and equals End where the
	// rewrite wrote none: after a semicolon, and at the end of the script or
	// before a directive.
	Next int
}

// Statement reports whether the script states where the statement that
// offset of Text stands in ends, and returns that statement.
//
// It is the rule every reader of a script follows, the statement splitter of
// `migrations up`, the lint scanner and the SQL schema reader alike: under a
// delimiter the script declared, a statement ends at the delimiter at the
// latest, whatever a compound body the block tracker reads in it holds open,
// and the next statement starts with no body open. Inside the piece the
// tracker still ends a statement at a semicolon outside any body, because a
// MySQL connection runs one statement per query: `SELECT 1; SELECT 2//` is two
// statements.
//
// A piece of text that holds only white space and comments is not a
// statement, and offset stands in no statement there.
func (s Script) Statement(offset int) (Piece, bool) {
	at := sort.Search(len(s.pieces), func(i int) bool { return s.pieces[i].End > offset })
	if at == len(s.pieces) || offset < s.pieces[at].Start {
		return Piece{}, false
	}
	return s.pieces[at], true
}

// Statements returns the statements the script delimits itself that stand in
// Text[start:end], in order, for a reader that walks the text by its pieces
// rather than by its tokens; see [Script.Statement]. One that stands there only
// in part is included, with the offsets of its part in the range.
func (s Script) Statements(start, end int) []Piece {
	var pieces []Piece
	for _, piece := range s.pieces {
		if piece.Next <= start || piece.Start >= end {
			continue
		}
		pieces = append(pieces, Piece{Start: max(piece.Start, start), End: min(piece.End, end), Next: min(piece.Next, end)})
	}
	return pieces
}

// Read is [ReadFor] for a script with no dialect, read as [Normalize] reads
// it.
func Read(input string) Script {
	return ReadFor(input, legacyRules)
}

// ReadFor reads a script's client delimiter directives, the literals spelled
// by rules: it rewrites the script as [NormalizeFor] does, and records the
// statements it delimits itself ([Script.Statement]).
func ReadFor(input string, rules Rules) Script {
	tags := lexer.NewDollarQuotes(rules.DollarTags, input)
	delimiter := ";"
	allowCommentDelimiter := false
	var output strings.Builder
	var script Script

	for read := 0; read < len(input); {
		region := rewriteStatements(input[read:], delimiter, allowCommentDelimiter, rules, tags, &script, read, output.Len())
		output.WriteString(region.text)
		read += region.stop
		if read >= len(input) {
			break
		}
		lineEnd := len(input)
		if nl := strings.IndexByte(input[read:], '\n'); nl >= 0 {
			lineEnd = read + nl + 1
		}
		next, form, _ := Parse(input[read:lineEnd])
		script.boundaries = append(script.boundaries, Span{Start: read, End: lineEnd})
		read = lineEnd
		script.Origins.add(output.Len(), read)
		delimiter, allowCommentDelimiter = next, form == Atlas
	}
	script.Text = output.String()
	return script
}

// region is what [rewriteStatements] returns: the rewritten text of a region
// of the script, and the offset the directive line after it starts at, or the
// length of the input where there is none.
type region struct {
	text string
	stop int
}

// rewriteStatements rewrites input up to the first directive line. The
// statements a delimiter terminates come back terminated by semicolons. Each
// terminator it drops or shortens moves what follows, and script records that
// against the offsets input and the rewrite start at, together with each
// statement the delimiter ends ([Script.Statement]).
//
// The scan runs under the default delimiter too, which rewrites nothing and
// delimits no statement: it is how a directive line is told from the text of a
// literal.
func rewriteStatements(input, delimiter string, allowCommentDelimiter bool, rules Rules, tags *lexer.DollarQuotes, script *Script, inputStart, outputStart int) region {
	rewrite := delimiter != "" && delimiter != ";"
	replacement := ";"
	if strings.ContainsAny(delimiter, "\r\n") {
		replacement = ";\n"
	}

	var output strings.Builder
	var names nameScan
	pieces := pieceScan{declared: rewrite, start: outputStart}
	for pos := 0; pos < len(input); {
		if pieces.directiveAt(input, pos, rules) {
			pieces.end(script, &output, outputStart)
			return region{text: output.String(), stop: pos}
		}
		names.visit(input, pos)
		switch {
		case rewrite && allowCommentDelimiter && isCommentDelimiterAt(input, pos, delimiter):
			pieces.delimit(script, &output, outputStart, replacement)
			script.boundaries = append(script.boundaries, Span{Start: inputStart + pos, End: inputStart + pos + len(delimiter)})
			pos += len(delimiter)
			script.Origins.add(outputStart+output.Len(), inputStart+pos)
		case strings.HasPrefix(input[pos:], "--"):
			pos = writeUntilLineEnd(&output, input, pos)
		case strings.HasPrefix(input[pos:], "/*"):
			pieces.comment(input, pos)
			pos = rules.writeBlockComment(&output, input, pos)
		case rules.opensLineComment(input, pos) && (!rewrite || !strings.HasPrefix(input[pos:], delimiter)):
			pos = writeUntilLineEnd(&output, input, pos)
		case isQuotedAt(input, pos, rules):
			pieces.hold()
			pos = writeQuoted(&output, input, pos, rules)
		case rewrite && strings.HasPrefix(input[pos:], delimiter):
			pieces.delimit(script, &output, outputStart, replacement)
			script.boundaries = append(script.boundaries, Span{Start: inputStart + pos, End: inputStart + pos + len(delimiter)})
			pos += len(delimiter)
			script.Origins.add(outputStart+output.Len(), inputStart+pos)
		case rules.DollarQuotes && input[pos] == '$':
			pieces.hold()
			pos = writeDollarSign(&output, input, pos, inputStart, rules, tags, &names)
		default:
			pos = pieces.write(&output, input, pos, rules)
		}
	}
	pieces.end(script, &output, outputStart)
	return region{text: output.String(), stop: len(input)}
}

func (r Rules) writeBlockComment(output *strings.Builder, input string, pos int) int {
	if r.ExecutableCommentEnd != nil && executableCommentAt(input, pos) {
		if end := r.ExecutableCommentEnd(input[pos:]); end > 0 {
			output.WriteString(input[pos : pos+end])
			return pos + end
		}
	}
	return writeUntilBlockCommentEnd(output, input, pos)
}

// pieceScan follows the statement a declared delimiter will end while
// [rewriteStatements] reads its region of the script.
type pieceScan struct {
	// declared reports that the region stands under a delimiter a directive
	// declared. A region under the default delimiter delimits nothing.
	declared bool
	// start is the offset in the rewritten text the statement starts at.
	start int
	// holds reports that the statement holds something other than white space
	// and comments, which is what makes it a statement.
	holds bool
	// open reports that something other than white space and comments stands
	// after the last terminator: the declared delimiter, or a semicolon, a
	// separator line or a terminator line under the default one.
	open bool
	// separated is the offset of the input past the last separator or
	// terminator line.
	separated int
}

// hold notes text of the statement, which leaves it open.
func (p *pieceScan) hold() {
	p.holds, p.open = true, true
}

// directiveAt reports whether the line at pos of input is a directive that is
// read there: the Atlas form wherever it stands, the mysql client's only where
// no statement is open.
func (p *pieceScan) directiveAt(input string, pos int, rules Rules) bool {
	form, ok := directiveLineAt(input, pos)
	return ok && (form == Atlas || !p.openAt(input, pos, rules))
}

// openAt reports whether a statement is open where the line at pos of input
// starts. A body keeps a semicolon under the default delimiter alone.
func (p *pieceScan) openAt(input string, pos int, rules Rules) bool {
	if p.open || p.declared || rules.KeepsSemicolon == nil {
		return p.open
	}
	read := input[p.separated:pos]
	return strings.Contains(read, ";") && rules.KeepsSemicolon(read)
}

// write copies what starts at pos of input, outside any literal or comment: a
// batch separator or terminator line, which ends the statement, a use command,
// or a byte of the statement. It returns the offset after what it copied.
func (p *pieceScan) write(output *strings.Builder, input string, pos int, rules Rules) int {
	if end, ok := rules.separatorLineAt(input, pos); ok {
		output.WriteString(input[pos:end])
		p.holds, p.open, p.separated = true, false, end
		return end
	}
	if end, ok := rules.useCommandAt(input, pos); ok && !p.open {
		output.WriteString(input[pos:end])
		p.holds = true
		return end
	}
	p.byteAt(input, pos)
	output.WriteByte(input[pos])
	return pos + 1
}

// comment notes the block comment at pos of input: an executable comment, which
// the server runs, makes the statement hold something.
func (p *pieceScan) comment(input string, pos int) {
	if executableCommentAt(input, pos) {
		p.hold()
	}
}

// byteAt notes the byte at pos of input, read outside any literal or comment.
// A semicolon alone is no statement: the mysql client sends one, and the
// server reports the query empty.
func (p *pieceScan) byteAt(input string, pos int) {
	switch {
	case input[pos] == ';':
		p.open = p.open && p.declared
	case !isSpaceByte(input[pos]):
		p.hold()
	}
}

// delimit ends the statement at a delimiter, writing the semicolon the
// delimiter is read as into output, which the rewrite of the region writes
// from outputStart on.
func (p *pieceScan) delimit(script *Script, output *strings.Builder, outputStart int, replacement string) {
	end := statementEnd(output, outputStart)
	writeDelimiterReplacement(output, replacement)
	p.record(script, end, outputStart+output.Len())
}

// end ends the statement at the end of the region, where the next directive
// line starts or the script ends: the mysql client sends the text it holds at
// the end of a script, and an Atlas directive ends the statement above it.
func (p *pieceScan) end(script *Script, output *strings.Builder, outputStart int) {
	p.record(script, statementEnd(output, outputStart), outputStart+output.Len())
}

// statementEnd is where the statement output holds ends: through the
// semicolon it ends with, where only white space follows one, since that
// semicolon is the statement's own, and at the end of output otherwise.
func statementEnd(output *strings.Builder, outputStart int) int {
	if builderEndsWithSemicolon(output) {
		return outputStart + strings.LastIndexByte(output.String(), ';') + 1
	}
	return outputStart + output.Len()
}

// record keeps the statement that ends at end, if it is one, and starts the
// next at next.
func (p *pieceScan) record(script *Script, end, next int) {
	if p.declared && p.holds {
		script.pieces = append(script.pieces, Piece{Start: p.start, End: end, Next: next})
	}
	p.start, p.holds, p.open = next, false, false
}

// executableCommentAt reports whether the block comment that opens at pos is
// one the MySQL family runs, `/*!...*/` or MariaDB's `/*M!...*/`. Its text is
// a statement's, so a statement made of such comments alone, as mysqldump
// writes a trigger, is a statement.
func executableCommentAt(input string, pos int) bool {
	return strings.HasPrefix(input[pos:], "/*!") || strings.HasPrefix(input[pos:], "/*M!")
}

func isSpaceByte(ch byte) bool {
	switch ch {
	case ' ', '\t', '\n', '\r', '\f', '\v':
		return true
	default:
		return false
	}
}

// isQuotedAt reports whether a quoted literal or name opens at pos.
func isQuotedAt(input string, pos int, rules Rules) bool {
	switch input[pos] {
	case '\'', '"', '`':
		return true
	case '[':
		return rules.BracketIdentifiers
	default:
		return false
	}
}

// writeQuoted copies the quoted literal or name that opens at pos.
func writeQuoted(output *strings.Builder, input string, pos int, rules Rules) int {
	if input[pos] == '[' {
		return writeBracketedName(output, input, pos)
	}
	return writeQuotedSQL(output, input, pos, input[pos], rules)
}

// directiveLineAt reports whether the line that starts at pos is a directive,
// and returns its form. A line starts at pos only where the text before it
// ends a line.
func directiveLineAt(input string, pos int) (Form, bool) {
	if pos != 0 && input[pos-1] != '\n' {
		return 0, false
	}
	lineEnd := len(input)
	if nl := strings.IndexByte(input[pos:], '\n'); nl >= 0 {
		lineEnd = pos + nl + 1
	}
	_, form, ok := Parse(input[pos:lineEnd])
	return form, ok
}

// separatorLineAt reports whether a batch separator or a terminator line
// stands at pos, and returns the offset past it, a repeat count included.
func (r Rules) separatorLineAt(input string, pos int) (int, bool) {
	if sqlbatch.TerminatorLineAt(input, pos, r.TerminatorLine) {
		return pos + len(r.TerminatorLine), true
	}
	end := pos + len(r.BatchSeparator)
	if r.BatchSeparator == "" || end > len(input) || !strings.EqualFold(input[pos:end], r.BatchSeparator) {
		return 0, false
	}
	if end < len(input) && isWordByte(input[end]) {
		return 0, false
	}
	if _, ok := sqlbatch.SeparatorAt(input, pos, end); !ok {
		return 0, false
	}
	return len(input) - len(strings.TrimLeft(input[end:], " \t0123456789")), true
}

// useCommandAt reports whether a use command starts at pos with no terminator,
// alone on its line but for a comment, and returns the offset of the end of
// that line. The mysql client reads it with none, so a DELIMITER line may
// follow it.
func (r Rules) useCommandAt(input string, pos int) (int, bool) {
	const keyword = "use"
	rest := input[pos:]
	if len(rest) <= len(keyword) || !strings.EqualFold(rest[:len(keyword)], keyword) || !isSpaceByte(rest[len(keyword)]) {
		return 0, false
	}
	if strings.TrimSpace(input[strings.LastIndexByte(input[:pos], '\n')+1:pos]) != "" {
		return 0, false
	}
	line, _, _ := strings.Cut(rest, "\n")
	name := strings.TrimLeftFunc(line[len(keyword):], unicode.IsSpace)
	tail := name[useNameLength(name):]
	if len(tail) == len(name) || tail != "" && !isSpaceByte(tail[0]) {
		return 0, false
	}
	end := pos + len(line)
	tail = strings.TrimLeftFunc(tail, unicode.IsSpace)
	return end, tail == "" || r.trailingCommentAt(input, end-len(tail), end)
}

// useNameLength returns the length of the name, bare or in backquotes, that
// text starts with, or 0.
func useNameLength(text string) int {
	if strings.HasPrefix(text, "`") {
		// The offset of the closing backquote behind the opening one.
		if end := strings.IndexByte(text[1:], '`'); end > 0 {
			return end + 2
		}
		return 0
	}
	for i := range len(text) {
		if !isWordByte(text[i]) && text[i] != '$' {
			return i
		}
	}
	return len(text)
}

// trailingCommentAt reports whether input[pos:end], the rest of a line, is one
// comment. A comment that holds a semicolon ends the statement for the mysql
// client, which then sends the line to the server instead of reading it.
func (r Rules) trailingCommentAt(input string, pos, end int) bool {
	text := strings.TrimSpace(input[pos:end])
	switch {
	case strings.Contains(text, ";"):
		return false
	case strings.HasPrefix(text, "--"):
		return len(text) == 2 || isSpaceByte(text[2])
	case strings.HasPrefix(text, "/*!"), strings.HasPrefix(text, "/*M!"):
		return false
	case strings.HasPrefix(text, "/*"):
		return strings.Index(text[2:], "*/") == len(text)-4
	default:
		return r.opensLineComment(input, pos)
	}
}

// opensLineComment reports whether a line comment other than "--" opens at pos.
func (r Rules) opensLineComment(input string, pos int) bool {
	for _, marker := range r.LineComments {
		if !strings.HasPrefix(input[pos:], marker) {
			continue
		}
		if r.LineCommentsDeclared || marker != "#" || !isClientHashOperatorContinuation(input, pos) {
			return true
		}
	}
	return false
}

// escapesAt reports whether a backslash escapes inside the quoted literal
// opening at input[pos].
func (r Rules) escapesAt(input string, pos int) bool {
	if r.BackslashEscapes {
		return true
	}
	if !r.EscapeStrings || input[pos] != '\'' || pos == 0 {
		return false
	}
	if prefix := input[pos-1]; prefix != 'E' && prefix != 'e' {
		return false
	}
	// E is a prefix only where it does not end a longer word.
	return pos == 1 || !isWordByte(input[pos-2])
}

func isWordByte(ch byte) bool {
	return ch == '_' || ch >= '0' && ch <= '9' || ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= 0x80
}

func isCommentDelimiterAt(input string, pos int, delimiter string) bool {
	if !strings.HasPrefix(input[pos:], delimiter) {
		return false
	}
	if strings.ContainsAny(delimiter, "\r\n") {
		return true
	}

	lineStart := strings.LastIndexAny(input[:pos], "\r\n") + 1
	if strings.TrimSpace(input[lineStart:pos]) != "" {
		return false
	}

	lineEnd := pos + len(delimiter)
	for lineEnd < len(input) && input[lineEnd] != '\n' && input[lineEnd] != '\r' {
		lineEnd++
	}
	return strings.TrimSpace(input[pos:lineEnd]) == delimiter
}

func writeDelimiterReplacement(output *strings.Builder, replacement string) {
	if builderEndsWithSemicolon(output) {
		return
	}
	output.WriteString(replacement)
}

func builderEndsWithSemicolon(output *strings.Builder) bool {
	text := output.String()
	for i := len(text) - 1; i >= 0; i-- {
		switch text[i] {
		case ' ', '\t', '\n', '\r':
			continue
		case ';':
			return true
		default:
			return false
		}
	}
	return false
}

func isClientHashOperatorContinuation(input string, pos int) bool {
	if pos+1 >= len(input) {
		return false
	}
	switch input[pos+1] {
	case '!', '#', '%', '&', '*', '+', '-', '/', '<', '=', '>', '?', '@', '^', '|', '~':
		return true
	default:
		return false
	}
}

func writeUntilLineEnd(output *strings.Builder, input string, pos int) int {
	for pos < len(input) {
		output.WriteByte(input[pos])
		pos++
		if input[pos-1] == '\n' {
			return pos
		}
	}
	return pos
}

func writeUntilBlockCommentEnd(output *strings.Builder, input string, pos int) int {
	for pos < len(input) {
		if pos+1 < len(input) && input[pos] == '*' && input[pos+1] == '/' {
			output.WriteString("*/")
			return pos + 2
		}
		output.WriteByte(input[pos])
		pos++
	}
	return pos
}

func writeQuotedSQL(output *strings.Builder, input string, pos int, quote byte, rules Rules) int {
	backslashEscapes := rules.escapesAt(input, pos)
	output.WriteByte(input[pos])
	pos++
	for pos < len(input) {
		output.WriteByte(input[pos])
		if backslashEscapes && input[pos] == '\\' && pos+1 < len(input) {
			pos++
			output.WriteByte(input[pos])
			pos++
			continue
		}
		if input[pos] == quote {
			if pos+1 < len(input) && input[pos+1] == quote {
				pos++
				output.WriteByte(input[pos])
				pos++
				continue
			}
			return pos + 1
		}
		pos++
	}
	return pos
}

// writeBracketedName copies a [name], where ]] stands for a closing bracket in
// the name.
func writeBracketedName(output *strings.Builder, input string, pos int) int {
	output.WriteByte(input[pos])
	pos++
	for pos < len(input) {
		output.WriteByte(input[pos])
		pos++
		if input[pos-1] == ']' {
			if pos < len(input) && input[pos] == ']' {
				output.WriteByte(input[pos])
				pos++
				continue
			}
			return pos
		}
	}
	return pos
}

// nameScan is where the last name a scan met ends. A dollar sign before that
// stands inside the name and opens no body ([lexer.NameStart]). The scan still
// steps through a name byte by byte, since a delimiter is matched wherever it
// is written.
type nameScan struct {
	end int
}

// visit records the name that begins at input[pos], where one begins outside
// the last name.
func (n *nameScan) visit(input string, pos int) {
	if pos >= n.end && lexer.NameStart(input[pos]) {
		n.end = lexer.NameEnd(input, pos)
	}
}

// writeDollarSign copies the dollar sign at pos, with the body it opens where
// it stands outside a name, and returns the offset after what it copied. A
// sign that begins a positional parameter where rules read them is copied
// with its digits, and a sign that opens no body begins a name when the bytes
// after it continue one.
func writeDollarSign(output *strings.Builder, input string, pos, base int, rules Rules, tags *lexer.DollarQuotes, names *nameScan) int {
	if pos >= names.end {
		if end := lexer.ParameterEnd(input, pos); rules.DollarParameters && end > pos {
			output.WriteString(input[pos:end])
			return end
		}
		if nextPos, ok := writeDollarQuotedSQL(output, input, pos, base, rules.DollarTags, tags); ok {
			return nextPos
		}
		names.end = lexer.NameEnd(input, pos+1)
	}
	output.WriteByte(input[pos])
	return pos + 1
}

// writeDollarQuotedSQL copies a dollar-quoted body that opens at pos, when
// tags says the tag closes later in the text.
func writeDollarQuotedSQL(output *strings.Builder, input string, pos, base int, rule lexer.DollarTagRule, tags *lexer.DollarQuotes) (int, bool) {
	length, ok := rule.OpeningTag(input[pos:])
	if !ok {
		return pos, false
	}
	tagEnd := pos + length - 1

	tag := input[pos : tagEnd+1]
	if !tags.Closes(tag, base+tagEnd+1) {
		return pos, false
	}
	closeStart := strings.Index(input[tagEnd+1:], tag)
	if closeStart < 0 {
		return pos, false
	}
	nextPos := tagEnd + 1 + closeStart + len(tag)
	output.WriteString(input[pos:nextPos])
	return nextPos, true
}
