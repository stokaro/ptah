package clickhousereplay

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"

	"ptah.run/core/platform"
	"ptah.run/internal/chnamedcollection"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/lexer"
)

// The guard reads a statement with its own lexer, and the server reads it with
// its parser. Wherever the two disagree, the guard decides a statement the
// server does not run: a comment the lexer closes earlier than the server, a
// quote the lexer does not know, or a heredoc tag only one release line reads
// hides an engine clause or a replica path from the guard, and the server
// creates the table with it. Each such spelling can be read once it is known,
// and the lexer reads every one measured; the server reading below is what
// holds for the ones nobody has measured yet.
//
// The dev server reads the statement first, with formatQuery, which parses it
// as the server parses a statement it runs, prints it back without comments,
// with every string and name in one quoting, and runs nothing. A text with two
// statements in it is refused there. The guard then reads the printed text as
// it read the text as written: it refuses a printed reading it refuses, and a
// statement whose two readings name another object, UUID, engine clause,
// string argument of an engine, written-to name or target of a DROP, TRUNCATE,
// REPLACE, RENAME or EXCHANGE. The run still sends the
// statement as written, so the checksums and the text a run records stay the
// migration's own; the printed text is only read.
//
// formatQuery parses the statement the run sends: where [rewriteReplicatedTable]
// gives it a table UUID, the rewritten statement is read too, and the server
// must read the UUID where the guard put it. The UUID a run sends is another
// fresh one, which reads the same.

// formatQueryStatement asks the server for its reading of the statement bound
// to the placeholder. 24.10, the oldest release line Ptah declares, and 26.11
// read with it every statement kind a replay sends that the server itself
// parses: a window view on 26.11 and a workload on 24.10 are syntax errors to
// formatQuery and to a run alike.
const formatQueryStatement = "SELECT formatQuery(?)"

// defaultMaxQuerySize is the max_query_size of 24.10 and 26.11, in bytes.
const defaultMaxQuerySize = 262144

// probeContext is ctx with a max_query_size that fits the question about
// text. The bound literal escapes each backslash and quote of text, so the
// question is at most twice as long as text and a few bytes more, and a
// statement close to the server's limit, which the server runs, would not fit
// in the question. The setting goes with the query rather than in a SETTINGS
// clause, which the server reads only after it has parsed the question.
// Measured on 24.10 and 26.11, the setting sent with the query lifts the limit
// for the question and for the statement formatQuery parses: a 150 KB statement
// of backslashes is refused "Max query size exceeded" without it and printed
// with it. A question within the server's default limit goes as it is, so a
// server whose profile forbids changing the setting still reads it.
func probeContext(ctx context.Context, text string) context.Context {
	size := 2*len(text) + 1024
	if size <= defaultMaxQuerySize {
		return ctx
	}
	return clickhousedriver.Context(ctx, clickhousedriver.WithSettings(clickhousedriver.Settings{"max_query_size": size}))
}

// emptyStatementProbe follows a statement the guard reads no token in, such as
// one that is all comments, so formatQuery has a statement to print. The
// server prints the probe alone when it reads the text before it as comments
// too.
const emptyStatementProbe = "SELECT 1"

// serverReader asks the dev server how it reads a statement.
//
// It keeps the context of the run it reads for: [replay.Guard.Validate] takes
// none, because migrator.StatementValidator, the public interface every
// caller validates a statement through, takes none. [guard.ValidateSession]
// builds one for each run, on that run's context and session, and the guard
// that holds it lives as long as the run. A canceled run cancels the reading,
// which refuses the statement.
type serverReader struct {
	ctx     context.Context
	session replay.Session
	// settings are the types of the session's settings, read once for the
	// run; see [refuseUntypedSetting].
	settings settingCatalog
}

// read returns the server's printed reading of stmt. The values of a named
// collection are not asked about: a statement names a variable in their place,
// which the server cannot read, and nothing the guard decides rests on them.
func (r serverReader) read(stmt string) (string, error) {
	stmt = chnamedcollection.WithoutValues(stmt)
	var printed string
	if err := r.session.QueryRowContext(probeContext(r.ctx, stmt), formatQueryStatement, stmt).Scan(&printed); err != nil {
		return "", err
	}
	return printed, nil
}

// confirm refuses stmt, whose tokens are tokens and which the guard accepted
// under scope and placement, when the server reads it otherwise; see the note
// at the top of this file. An error that is not a refusal says the server
// could not be asked, or could not read the statement, and stops the run as
// well: the guard accepts no statement it could not confirm.
func (r serverReader) confirm(stmt string, tokens []lexer.Token, scope replay.Scope, placement keeperPlacement) error {
	if len(tokens) == 0 {
		return r.confirmEmpty(stmt)
	}
	text := serverText(stmt, tokens)
	written := tokens
	if len(text) < len(stmt) {
		written = replay.Tokens(text, lexerOptions())
	}
	printed, err := r.readBack(text)
	if err != nil {
		return err
	}
	printedTokens := replay.Tokens(printed, lexerOptions())
	if err := validateClickHouseReplayStatement(printedTokens, scope, placement); err != nil {
		return readsOtherwise(printedRefusal(err))
	}
	if err := refuseUntypedSetting(printedTokens, scope, r.settings); err != nil {
		return readsOtherwise(printedRefusal(err))
	}
	want := readStatement(printedTokens)
	if got := readStatement(written); !got.equal(want) {
		return readsOtherwise(got.difference(want))
	}
	return r.confirmRewrite(stmt, want, placement)
}

// confirmRewrite refuses stmt when the server does not read the UUID
// [rewriteReplicatedTable] gives it on the table the guard reads, with the
// rest of the statement as want, the server's reading of stmt as written.
func (r serverReader) confirmRewrite(stmt string, want statementReading, placement keeperPlacement) error {
	probe := freshUUID()
	sent := rewriteReplicatedTableWith(stmt, placement, probe)
	if sent == stmt {
		return nil
	}
	printed, err := r.readBack(sent)
	if err != nil {
		return err
	}
	want.uuid = probe
	if got := readStatement(replay.Tokens(printed, lexerOptions())); !got.equal(want) {
		return readsOtherwise(differsIn("the table name and the text after it",
			"with the table UUID the replay adds after the table name, "+want.difference(got).how))
	}
	return nil
}

// confirmEmpty refuses stmt, in which the guard reads no token, unless the
// server reads it as comments too.
func (r serverReader) confirmEmpty(stmt string) error {
	printed, err := r.readBack(stmt + "\n" + emptyStatementProbe)
	if err != nil {
		return err
	}
	if printed != emptyStatementProbe {
		return readsOtherwise(reading{
			how:    "the server reads a statement in text the guard reads as comments",
			remedy: "remove the text, or write it as a statement outside the comments",
		})
	}
	return nil
}

// readBack is [serverReader.read], with an error that says what the guard
// could not do.
func (r serverReader) readBack(text string) (string, error) {
	printed, err := r.read(text)
	if err != nil {
		return "", fmt.Errorf("ClickHouse could not print the statement back with formatQuery, "+
			"so the replay guard cannot confirm that the server reads it as the guard does: %w", err)
	}
	return printed, nil
}

// reading is how the server's reading of a statement differs from the
// guard's, and what to change so the two agree.
type reading struct {
	how    string
	remedy string
}

// readsOtherwise is the refusal of a statement the server reads otherwise
// than the guard, as differs says.
func readsOtherwise(differs reading) error {
	return &replay.Refusal{
		Dialect:   platform.ClickHouse,
		Operation: "statement the server reads otherwise",
		Reason:    "ClickHouse prints it back without comments and in its own quoting, and " + differs.how,
		Remedy:    differs.remedy,
	}
}

// printedRefusal says why the guard refuses the server's reading of a
// statement it accepted as written, with that refusal's remedy.
func printedRefusal(err error) reading {
	var refusal *replay.Refusal
	if !errors.As(err, &refusal) {
		return reading{
			how:    "the guard cannot read that reading: " + err.Error(),
			remedy: "write the statement as formatQuery prints it back",
		}
	}
	reason := refusal.Reason
	if reason == "" {
		reason = "its effects cannot be confined to the dev database"
	}
	remedy := refusal.Remedy
	if remedy == "" {
		remedy = "write the statement as formatQuery prints it back, and confine what it does to the dev database"
	}
	return reading{
		how:    fmt.Sprintf("in that reading the guard refuses %s, because %s", refusal.Operation, reason),
		remedy: remedy,
	}
}

// serverText is the part of stmt the server is asked to read: all of it, or,
// for an INSERT whose rows follow VALUES or a FORMAT name in the statement,
// the text up to them ([insertHeaderEnd]). The server reads such rows with the
// input format rather than the parser, so formatQuery prints none of them, and
// a statement whose rows are longer than max_query_size, which the server
// runs, would not fit in the query that asks. The cut is where the guard reads
// the rows begin. Where the server's statement ends later, the text before the
// cut ends inside a comment, a quote or a parenthesis for the server and is
// refused; where it ends earlier, the server reads the rest of the text before
// the cut as rows and prints the statement it runs, which the guard reads.
//
// The second reading catches a disagreement only where the printed text reads
// differently: the guard reads it with the same lexer and the same readers, so
// a token the lexer splits where the server does not is split in both readings
// and the two agree. So no check may trust a boundary a split could move: the
// storage settings are found by a scan of the whole statement
// ([externalStorageSetting]), which reads no boundary between values, and an
// INSERT header the guard cannot read to VALUES or FORMAT is read as SQL to
// the end of the statement.
func serverText(stmt string, tokens []lexer.Token) string {
	if end, ok := insertHeaderEnd(tokens); ok {
		return stmt[:tokens[end].End]
	}
	return stmt
}

// statementReading is what the guard's decision on a statement rests on, as
// the guard reads it from one text: the object a DDL statement acts on, the
// UUID a created table names, the engine clauses with their string arguments,
// every name after INTO or TO, which is where a statement names the table it
// writes to or renames into, and the targets of a DROP, TRUNCATE, REPLACE,
// RENAME or EXCHANGE ([clickHouseTargets]).
type statementReading struct {
	object  string
	uuid    string
	engines []string
	targets []string
	writes  []string
}

// readStatement reads tokens as [statementReading] describes.
func readStatement(tokens []lexer.Token) statementReading {
	var reading statementReading
	if replay.IsDDLAction(tokens) {
		if kind := replay.StatementObjectKindIndex(tokens); kind != replay.MutationTargetNotFound {
			name, _ := qualifiedName(tokens, replay.ObjectNameIndex(tokens, kind))
			reading.object = replay.NormalizedIdentifier(tokens[kind]) + " " + name
		}
	}
	if object, ok := readCreatedObject(tokens); ok {
		if clickHouseKeywordSequenceAt(tokens, object.afterName, "UUID") && object.afterName+1 < len(tokens) {
			reading.uuid = tokenText(tokens[object.afterName+1])
		}
		for _, engine := range topLevelEngineNameIndexes(tokens, object.afterName) {
			reading.engines = append(reading.engines, engineReading(tokens, engine))
		}
	}
	for index := range tokens {
		if !clickHouseKeywordSequenceAt(tokens, index, "INTO") && !clickHouseKeywordSequenceAt(tokens, index, "TO") {
			continue
		}
		next := index + 1
		if clickHouseKeywordSequenceAt(tokens, next, "TABLE") {
			next++
		}
		if name, after := qualifiedName(tokens, next); after > next {
			reading.targets = append(reading.targets, name)
		}
	}
	reading.writes = writeReading(tokens)
	return reading
}

// writeReading is the targets of a DROP, TRUNCATE, REPLACE, RENAME or
// EXCHANGE, each quoted and dotted. A statement whose targets the guard does
// not read this way reads as none.
func writeReading(tokens []lexer.Token) []string {
	if len(tokens) == 0 {
		return nil
	}
	switch replay.NormalizedIdentifier(tokens[0]) {
	case "DROP", "TRUNCATE", "REPLACE", "RENAME", "EXCHANGE":
	default:
		return nil
	}
	targets, _ := clickHouseTargets(tokens)
	var writes []string
	for _, target := range targets {
		parts := make([]string, len(target))
		for index, part := range target {
			parts[index] = strconv.Quote(part)
		}
		writes = append(writes, strings.Join(parts, "."))
	}
	return writes
}

// equal reports two readings that agree on every part.
func (r statementReading) equal(other statementReading) bool {
	return r.object == other.object && r.uuid == other.uuid &&
		slices.Equal(r.engines, other.engines) && slices.Equal(r.targets, other.targets) &&
		slices.Equal(r.writes, other.writes)
}

// difference says how the server's reading, server, differs from r, the
// guard's reading of the text as written, and names the part to rewrite.
func (r statementReading) difference(server statementReading) reading {
	switch {
	case r.object != server.object:
		return differsIn("the name of the object it acts on",
			fmt.Sprintf("the server reads it as acting on %q where the guard reads %q", server.object, r.object))
	case r.uuid != server.uuid:
		return differsIn("the UUID clause",
			fmt.Sprintf("the server reads the table UUID %q where the guard reads %q", server.uuid, r.uuid))
	case !slices.Equal(r.engines, server.engines):
		return differsIn("the engine clauses and their arguments",
			fmt.Sprintf("the server reads the engine clauses %s where the guard reads %s",
				listed(server.engines), listed(r.engines)))
	case !slices.Equal(r.targets, server.targets):
		return differsIn("the names after INTO and TO",
			fmt.Sprintf("the server reads the written-to names %s where the guard reads %s",
				listed(server.targets), listed(r.targets)))
	default:
		return differsIn("the names it drops, truncates, replaces or renames",
			fmt.Sprintf("the server reads the targets %s where the guard reads %s",
				listed(server.writes), listed(r.writes)))
	}
}

// differsIn is the reading that differs in part, as how says.
func differsIn(part, how string) reading {
	return reading{
		how: how,
		remedy: "write " + part + " so that formatQuery prints what the text shows: a comment, a typographic " +
			"quote, a heredoc tag or an escape in or around them is read one way by Ptah and another by the server",
	}
}

// listed writes values as one bracketed list, and an empty one as [].
func listed(values []string) string {
	return "[" + strings.Join(values, " ") + "]"
}

// engineReading is the engine clause whose name is at index: the name, upper
// case, and the text of each string literal among its arguments, which is
// where an engine names a replica path, a URL or a file. A clause without
// arguments and one with an empty list read alike, as the server prints both
// as the bare name.
func engineReading(tokens []lexer.Token, index int) string {
	name := replay.NormalizedIdentifier(tokens[index])
	if name == "" {
		name = tokens[index].Value
	}
	var arguments []string
	if open := index + 1; open < len(tokens) && tokens[open].MatchOperatorValue("(") {
		for _, token := range tokens[open+1 : closingGroup(tokens, open)] {
			if token.Type == lexer.TokenString {
				arguments = append(arguments, strconv.Quote(tokenText(token)))
			}
		}
	}
	return name + "(" + strings.Join(arguments, ", ") + ")"
}

// qualifiedName reads the possibly qualified name at index as the dotted,
// quoted text of the names it stands for, and returns the index after it.
func qualifiedName(tokens []lexer.Token, index int) (string, int) {
	var parts []string
	for index < len(tokens) && replay.NormalizedIdentifier(tokens[index]) != "" {
		parts = append(parts, strconv.Quote(tokenText(tokens[index])))
		index++
		if index+1 >= len(tokens) || !tokens[index].MatchOperatorValue(".") {
			break
		}
		index++
	}
	return strings.Join(parts, "."), index
}

// tokenText is the text a name or a string token stands for, as ClickHouse
// reads it: without its quotes, with every escape and doubled quote undone. A
// bare word reads as written.
func tokenText(token lexer.Token) string {
	value := token.Value
	switch {
	case token.Type == lexer.TokenString:
		if text, ok := lexer.StringValue(value, lexerOptions()); ok {
			return text
		}
	case token.Type == lexer.TokenIdentifier && strings.HasPrefix(value, "`"):
		if text, ok := lexer.StringValue(singleQuoted(value), lexerOptions()); ok {
			return text
		}
	case token.Type == lexer.TokenIdentifier:
		return replay.IdentifierValue(token)
	}
	return value
}

// singleQuoted rewrites a backtick-quoted name as the string literal of the
// same text, which [lexer.StringValue] reads: a backslash escapes the
// character after it in both, a doubled backtick stands for one, and a quote
// inside gets a backslash.
func singleQuoted(name string) string {
	inner := strings.TrimSuffix(strings.TrimPrefix(name, "`"), "`")
	var quoted strings.Builder
	quoted.WriteByte('\'')
	for index := 0; index < len(inner); index++ {
		switch {
		case inner[index] == '\\' && index+1 < len(inner):
			quoted.WriteString(inner[index : index+2])
			index++
		case inner[index] == '`' && index+1 < len(inner) && inner[index+1] == '`':
			quoted.WriteByte('`')
			index++
		case inner[index] == '\'':
			quoted.WriteString(`\'`)
		default:
			quoted.WriteByte(inner[index])
		}
	}
	quoted.WriteByte('\'')
	return quoted.String()
}
