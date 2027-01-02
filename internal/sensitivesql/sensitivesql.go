// Package sensitivesql hides the statements of a migration that its author
// marked with `-- atlas:sensitive`.
//
// The directive stands above a statement that carries a secret, usually a
// password that a template filled in. The statement runs as written, and every
// text about it shows it without its values: a report, a log line, an error and
// the row of a revision table. [Marks] is the one owner of that form, so the
// texts agree. Which statements a directive marks is
// [sqlutil.SourceStatement.Sensitive].
//
// ClickHouse takes the credentials of an integration in the text of a statement,
// as in s3('url', 'key', 'secret'), and the values of a named collection, and
// hides them in its own logs. So such a statement needs no directive: its secrets
// are hidden wherever a marked statement's are ([chsecret.Shown]).
package sensitivesql

import (
	"cmp"
	"errors"
	"index/suffixarray"
	"maps"
	"slices"
	"sort"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/chsecret"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/rolepassword"
	"ptah.run/internal/secretmask"
)

// Mask stands in place of what is hidden.
const Mask = "***"

// Marks are the marked statements of one migration body. The zero value marks
// none, and its methods return what they are given.
//
// [Of] reads the whole body, so a caller that shows its statements one by one
// asks for the marks once and keeps them.
type Marks struct {
	// shown is what stands in place of a marked statement, by its spelling.
	shown map[string]string
	// statements writes the shown form of each marked statement in a text.
	statements *strings.Replacer
	// values takes the literals of the marked statements out of a text, and
	// quoted those too short to be taken out anywhere but between quotes.
	values *secretmask.Masker
	quoted *strings.Replacer
	// regions finds a piece of what the marked statements hide: the text from
	// the first hidden token of each to its last.
	regions *suffixarray.Index
}

// Of reads the marked statements of body, split by the rules of dialect, and the
// ones that hold the credentials of a ClickHouse integration.
func Of(body, dialect string) Marks {
	_, integrationSecrets := chsecret.Shown(dialect, body)
	if len(integrationSecrets) == 0 && !strings.Contains(strings.ToLower(body), "atlas:sensitive") {
		return Marks{}
	}
	reader := reading{options: lexer.Options{}, doubleQuotes: true}
	if name := platform.NormalizeDialect(dialect); name != "" {
		described, _ := platform.Lookup(name)
		reader.options = dialectlexer.Options(name)
		reader.doubleQuotes = described.Quoting.Style != descriptor.QuoteDouble && described.Quoting.Style != descriptor.QuoteBracket
	}
	shown := make(map[string]string)
	var values, regions []string
	for _, source := range sqlutil.SplitSourceStatements(body, dialect) {
		written := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(source.Text), ";"))
		for _, spelling := range []string{written, strings.TrimSpace(sqlutil.StripCommentsForDialect(written, dialect))} {
			if _, read := shown[spelling]; read {
				continue
			}
			if !source.Sensitive {
				if text, secrets := chsecret.Shown(dialect, spelling); len(secrets) > 0 {
					shown[spelling] = text
					values = append(values, secrets...)
				}
				regions = append(regions, chsecret.Cuttable(dialect, spelling)...)
				continue
			}
			hidden := reader.hiddenIn(spelling)
			if len(hidden.regions) == 0 {
				continue
			}
			shown[spelling] = hidden.shown
			values = append(values, hidden.values...)
			regions = append(regions, hidden.regions...)
		}
	}
	if len(shown) == 0 {
		return Marks{}
	}
	return newMarks(shown, values, regions)
}

func newMarks(shown map[string]string, values, regions []string) Marks {
	longestFirst := slices.SortedFunc(maps.Keys(shown), func(a, b string) int {
		return cmp.Or(cmp.Compare(len(b), len(a)), cmp.Compare(a, b))
	})
	statements := make([]string, 0, 2*len(shown))
	for _, spelling := range longestFirst {
		statements = append(statements, spelling, shown[spelling])
	}
	slices.Sort(values)
	values = slices.Compact(values)
	slices.SortStableFunc(values, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	quoted := make([]string, 0, 2*len(quotes)*len(values))
	for _, value := range values {
		for _, quote := range quotes {
			quoted = append(quoted, string(quote)+value+string(quote), string(quote)+Mask+string(quote))
		}
	}
	return Marks{
		shown: shown, statements: strings.NewReplacer(statements...),
		values: secretmask.NewMasker(values, nil, nil, Mask), quoted: strings.NewReplacer(quoted...),
		regions: suffixarray.New([]byte(strings.Join(regions, "\x00"))),
	}
}

// None reports that the body marks no statement that hides anything.
func (m Marks) None() bool { return len(m.shown) == 0 }

// Statement returns one statement of the body as it is shown, and a statement
// that is not marked as it is. The text may be the statement as the file spells
// it or as the migrator sent it, with or without its terminator.
func (m Marks) Statement(text string) string {
	if m.None() {
		return text
	}
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";"))
	shown, marked := m.shown[trimmed]
	if !marked {
		return text
	}
	return strings.Replace(text, trimmed, shown, 1)
}

// Text returns text without the values of the marked statements. It shows a
// marked statement as [Marks.Statement] does, and hides a value, and a piece of
// one that a database server quotes: MySQL cuts the text it quotes after eighty
// characters, and a server that refused a token quotes that token alone.
func (m Marks) Text(text string) string {
	if m.None() || text == "" {
		return text
	}
	text = m.quoted.Replace(m.values.Mask(m.statements.Replace(text)))
	return m.withoutQuotedPieces(text)
}

// Error returns err with the message [Marks.Text] makes of its own, or err
// itself when the message holds nothing to hide. Each error below it that
// [errors.Unwrap] reaches reads the same way, and [errors.Is] and [errors.As]
// answer for the original chain, whose own fields still hold what the server
// sent.
//
// The messages are made here rather than when one is read, so that the error a
// caller hands to a log does not carry the values it hides.
func (m Marks) Error(err error) error {
	if err == nil {
		return nil
	}
	text := m.Text(err.Error())
	if text == err.Error() {
		return err
	}
	return &hiddenError{text: text, below: m.Error(errors.Unwrap(err)), err: err}
}

type hiddenError struct {
	// text is the message without the values, and below the next error of the
	// chain in the same form.
	text  string
	below error
	err   error
}

func (e *hiddenError) Error() string        { return e.text }
func (e *hiddenError) Unwrap() error        { return e.below }
func (e *hiddenError) Is(target error) bool { return errors.Is(e.err, target) }
func (e *hiddenError) As(target any) bool   { return errors.As(e.err, target) }

// quotes are the characters a server quotes a piece of a statement in.
const quotes = "'\"`"

// The lengths from which a piece of a hidden text is hidden: one that begins
// with its own quote, one that a quote opens, and one that a quote opens and
// closes. A shorter one is more likely a word of the server's.
const (
	shortestQuotePiece  = 3
	shortestOpenPiece   = 4
	shortestQuotedPiece = 2
)

// withoutQuotedPieces hides each piece of a region that follows a quote.
func (m Marks) withoutQuotedPieces(text string) string {
	var shown strings.Builder
	for at := 0; at < len(text); {
		if !strings.ContainsRune(quotes, rune(text[at])) {
			shown.WriteByte(text[at])
			at++
			continue
		}
		if width := m.piece(text[at:]); width >= shortestQuotePiece {
			shown.WriteString(Mask)
			at += width
			continue
		}
		shown.WriteByte(text[at])
		at++
		width := m.piece(text[at:])
		closed := at+width < len(text) && text[at+width] == text[at-1]
		if width >= shortestOpenPiece || closed && width >= shortestQuotedPiece {
			shown.WriteString(Mask)
			at += width
		}
	}
	return shown.String()
}

// piece returns how many bytes at the start of text stand in a region.
func (m Marks) piece(text string) int {
	end := strings.IndexByte(text, 0)
	if end < 0 {
		end = len(text)
	}
	return sort.Search(end, func(width int) bool {
		return len(m.regions.Lookup([]byte(text[:width+1]), 1)) == 0
	})
}

// reading is how a dialect spells the parts of a statement.
type reading struct {
	options lexer.Options
	// doubleQuotes reports that "..." may be a string rather than a name.
	doubleQuotes bool
}

// hiddenText is what a statement hides.
type hiddenText struct {
	shown string
	// values are what it gives, and regions the hidden text in the spellings a
	// server may quote a piece of it in.
	values, regions []string
}

// hiddenIn finds the values and the comments of a statement and hides the text
// from the first to the last of them, up to the last quote. A password that
// holds a quote of its own ends its literal early, and the rest of it then reads
// as names and operators between two quotes. An account name, 'bob'@'%', is not
// hidden before the first value.
//
// The author marked the statement because it holds a secret, which need not be a
// string: a password in double quotes is a name to PostgreSQL. So a statement in
// which no value can be told is hidden behind its first words, unless it names
// the variable of a password in place of one.
func (r reading) hiddenIn(sql string) hiddenText {
	all := r.tokens(sql)
	words := slices.DeleteFunc(slices.Clone(all), isComment)
	if len(words) == 0 {
		return hiddenText{shown: sql}
	}
	clauses := r.clausesOf(words)
	start, end := len(sql), 0
	told, folds := false, false
	var values []string
	hide := func(token lexer.Token) {
		start, end = min(start, token.Start), max(end, token.End)
	}
	for index, token := range words {
		hidden, value := clauses.hides(index)
		if !hidden {
			continue
		}
		hide(token)
		told = told || value
		if token.Type != lexer.TokenOperator {
			values = append(values, r.spelled(token)...)
		}
		folds = folds || token.Type == lexer.TokenIdentifier
	}
	switch {
	case !told && slices.ContainsFunc(words, isReference):
		return hiddenText{shown: sql}
	case !told:
		return hiddenBehindFirstWords(sql, words)
	case clauses.toTheEnd:
		end = len(sql)
	}
	for _, token := range all {
		if isComment(token) {
			hide(token)
		}
	}
	end = max(end, strings.LastIndexAny(sql, `'"`)+1)
	regions := []string{sql[start:end]}
	if folds {
		regions = spellings(sql[start:end])
	}
	values = slices.DeleteFunc(values, func(value string) bool { return strings.TrimSpace(value) == "" })
	return hiddenText{shown: sql[:start] + Mask + sql[end:], regions: regions, values: values}
}

// spelled is each spelling of the value token holds: without its quotes, as the
// server reads it, and for a name in the letter case a server folds it to.
func (r reading) spelled(token lexer.Token) []string {
	written := strings.Trim(token.Value, quotes+"$")
	if value, ok := lexer.StringValue(token.Value, r.options); ok {
		return []string{written, value}
	}
	if token.Type == lexer.TokenIdentifier {
		return spellings(written)
	}
	return []string{written}
}

// spellings is text as it is and in the letter case a server folds a name to.
func spellings(text string) []string {
	return []string{text, strings.ToLower(text), strings.ToUpper(text)}
}

// hiddenBehindFirstWords shows the first words of a statement: its verb, and
// after CREATE, ALTER or DROP the kind of object.
func hiddenBehindFirstWords(sql string, words []lexer.Token) hiddenText {
	count := 1
	if isAny(words[0], "CREATE", "ALTER", "DROP") {
		for count < len(words) && isAny(words[count], "OR", "REPLACE", "TEMP", "TEMPORARY", "UNIQUE", "UNLOGGED", "MATERIALIZED", "EXTERNAL") {
			count++
		}
		count++
	}
	if words[0].Type != lexer.TokenIdentifier {
		count = 0
	}
	if count >= len(words) {
		return hiddenText{shown: sql}
	}
	var shown strings.Builder
	for _, word := range words[:count] {
		shown.WriteString(word.Value + " ")
	}
	return hiddenText{shown: shown.String() + Mask, regions: spellings(sql[words[count].Start:])}
}

// tokens are the tokens of sql without its white space.
func (r reading) tokens(sql string) []lexer.Token {
	var tokens []lexer.Token
	scanner := lexer.NewLexerWithOptions(sql, r.options)
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type != lexer.TokenWhitespace {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

// clauses say which words of a marked statement stand where it gives a value.
type clauses struct {
	reading
	words []lexer.Token
	// given are the words a clause makes a value: true for one that must be one,
	// such as the word after PASSWORD, and false for one that may be a name, such
	// as an argument of a call.
	given map[int]bool
	// listed are the words in the list of an OPTIONS clause.
	listed map[int]bool
	// toTheEnd reports that nothing tells where the last value ends.
	toTheEnd bool
}

func (r reading) clausesOf(words []lexer.Token) clauses {
	read := clauses{reading: r, words: words, given: make(map[int]bool), listed: make(map[int]bool), toTheEnd: isAny(words[0], "CALL", "EXEC", "EXECUTE")}
	depth, valuesDepth, optionsDepth := 0, -1, -1
	for index, word := range words {
		read.listed[index] = optionsDepth >= 0 && depth > optionsDepth
		switch {
		case word.MatchOperatorValue("("):
			depth++
		case word.MatchOperatorValue(")"):
			depth--
		case word.MatchOperatorValue(","), word.Type == lexer.TokenSemicolon, isReference(word):
		case word.MatchIdentifierValue("VALUES"):
			valuesDepth = depth
		case word.MatchIdentifierValue("OPTIONS"):
			optionsDepth = depth
		case valuesDepth >= 0 && depth > valuesDepth:
			read.given[index] = true
		case read.followsPassword(index), read.followsSecretName(index):
			read.given[index] = true
			read.toTheEnd = read.toTheEnd || word.Type != lexer.TokenString && !isNumber(words, index)
		case isAny(words[0], "SELECT") && depth > 0, isAny(words[0], "UPDATE", "DELETE", "MERGE") && index > 0 && words[index-1].MatchOperatorValue("="):
			read.given[index] = false
		}
	}
	return read
}

// setsAPassword reports a statement whose PASSWORD clause names the password of
// an account: CREATE or ALTER of a role, a user or a login, and SET PASSWORD.
func (c clauses) setsAPassword() bool {
	return isAny(c.words[0], "SET") || isAny(c.words[0], "CREATE", "ALTER") &&
		slices.ContainsFunc(c.words[1:min(len(c.words), 5)], func(word lexer.Token) bool {
			return isAny(word, "ROLE", "USER", "GROUP", "LOGIN")
		})
}

// followsPassword reports the word that a PASSWORD clause gives: the one after
// PASSWORD, with an "=", a "(" or a TO between them, unless it is a word of the
// clause itself.
func (c clauses) followsPassword(index int) bool {
	between := func(word lexer.Token) bool {
		return word.MatchOperatorValue("=") || word.MatchOperatorValue("(") || isAny(word, "TO")
	}
	if !c.setsAPassword() || between(c.words[index]) || isAny(c.words[index], "DISABLE", "EXPIRE", "FOR", "HISTORY", "NULL", "REQUIRE", "REUSE") {
		return false
	}
	before := index - 1
	for before >= 0 && between(c.words[before]) {
		before--
	}
	return before >= 0 && isAny(c.words[before], "PASSWORD")
}

// followsSecretName reports the word that an option whose name says it is a
// secret gives, such as SECRET = x of a credential: the one after the name and
// an "=", and in the list of an OPTIONS clause the one right after the name.
func (c clauses) followsSecretName(index int) bool {
	name, value := index-1, c.words[index]
	if name >= 0 && c.words[name].MatchOperatorValue("=") {
		name--
	} else if !c.listed[index] {
		return false
	}
	if name < 0 || value.Type == lexer.TokenOperator || c.words[name].Type != lexer.TokenIdentifier || isAny(c.words[name], "KEY", "CREDENTIAL") {
		return false
	}
	return secretmask.IsSecretParameter(strings.Trim(c.words[name].Value, quotes+"[]"), value.Value) && !secretmask.IsFlagValue(value.Value)
}

// hides reports a word that may hold a value, and whether it tells where the
// secret is: a string, a password, or what stands where a value must. A number,
// or a name in a call, says nothing of that.
func (c clauses) hides(index int) (hidden, value bool) {
	word := c.words[index]
	if isNamedPassword(c.words, index) {
		return true, true
	}
	if must, given := c.given[index]; given {
		return true, must || c.isLiteral(index)
	}
	if c.isLiteral(index) {
		return true, true
	}
	return word.Type == lexer.TokenUnknown || isNumber(c.words, index), false
}

// isLiteral reports a string that is not the name of an object or an account.
func (c clauses) isLiteral(index int) bool {
	word := c.words[index]
	return word.Type == lexer.TokenString && (c.doubleQuotes || word.Value[0] != '"') && word.Value[0] != '`' && !isAccount(c.words, index)
}

func isComment(token lexer.Token) bool { return token.Type == lexer.TokenComment }

// isReference reports the variable of a password, $PTAH_SECRET_X, which stands
// in place of the password and holds no value.
func isReference(token lexer.Token) bool {
	_, ok := rolepassword.ReferenceVariable(token.Value)
	return ok
}

// isAny reports an unquoted word that is one of words.
func isAny(token lexer.Token, words ...string) bool {
	return slices.ContainsFunc(words, token.MatchIdentifierValue)
}

// isNumber reports a token that begins with a digit, or that continues one with
// nothing between them, as the rest of 0x1F does.
func isNumber(tokens []lexer.Token, index int) bool {
	token := tokens[index]
	if '0' <= token.Value[0] && token.Value[0] <= '9' {
		return true
	}
	return token.Type == lexer.TokenIdentifier && index > 0 && tokens[index-1].End == token.Start && isNumber(tokens, index-1)
}

// isNamedPassword reports the password of an IDENTIFIED clause, which Oracle
// takes as a name: after BY, also behind the plugin of IDENTIFIED WITH, after the
// AS or USING that gives the hash of one, and after REPLACE. It reports each part
// of a password that the grammar reads as several words too, such as Hunter!2.
func isNamedPassword(tokens []lexer.Token, index int) bool {
	token := tokens[index]
	switch {
	case isReference(token), token.Type == lexer.TokenSemicolon:
		return false
	case follows(tokens, index, "BY"), follows(tokens, index, "REPLACE"),
		(follows(tokens, index, "AS") || follows(tokens, index, "USING")) && !isAny(token, "PASSWORD"):
		return slices.ContainsFunc(tokens[:index], func(token lexer.Token) bool { return token.MatchIdentifierValue("IDENTIFIED") })
	}
	return index > 0 && tokens[index-1].End == token.Start && tokens[index-1].Type != lexer.TokenString && isNamedPassword(tokens, index-1)
}

// isAccount reports a string that names an account: the first one after USER,
// ROLE or LOGIN, and each side of the "@" of a MySQL account.
func isAccount(tokens []lexer.Token, index int) bool {
	if follows(tokens, index, "USER") || follows(tokens, index, "ROLE") || follows(tokens, index, "LOGIN") ||
		follows(tokens, index, "EXISTS") {
		return true
	}
	if index > 1 && tokens[index-1].Value == "@" && tokens[index-2].Type == lexer.TokenString {
		return isAccount(tokens, index-2) || nameBefore(tokens, index-2)
	}
	return index+1 < len(tokens) && tokens[index+1].Value == "@" && nameBefore(tokens, index)
}

// nameBefore reports that the string at index stands where a statement names an
// account rather than where it gives a value.
func nameBefore(tokens []lexer.Token, index int) bool {
	return !slices.ContainsFunc([]string{"BY", "PASSWORD", "AS", "VALUES"}, func(keyword string) bool {
		return follows(tokens, index, keyword)
	}) && (index == 0 || tokens[index-1].Value != "=" && tokens[index-1].Value != "(")
}

// follows reports that keyword stands right before index.
func follows(tokens []lexer.Token, index int, keyword string) bool {
	return index > 0 && index <= len(tokens) && tokens[index-1].MatchIdentifierValue(keyword)
}
