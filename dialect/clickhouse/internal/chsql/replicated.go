package chsql

import (
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/dialect/clickhouse/chresolve"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/chcolumn"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// SameEngine compares the engine of current storage with a declared engine.
// Two spellings compare by [engineTokens], and one more pair is the same
// engine: a Replicated MergeTree engine declared without its Keeper path and
// replica name, and the table's engine that names them, where the two are
// current's [chschema.ReplicaDefaults] and every other argument agrees. The
// server writes those defaults into the table's metadata when it creates the
// table from the bare engine, so the engine it reports always names them.
//
// A Shared engine in the catalog identifies Cloud storage. Compare the
// requested MergeTree variant and its arguments, excluding service-managed
// replica coordinates. The reverse direction still asks to change storage.
//
// A declaration that names a path or replica compares by its tokens, so a path
// that differs from the table's is a change, and so is a bare declaration
// against a table whose path or replica is not the server's default. Without
// replica defaults on current the engines compare by tokens alone.
//
// An engine outside the MergeTree family compares its arguments as the server
// stores them: Distributed(c, db, t) is Distributed('c', 'db', 't'). A format
// the server found for the declaration is no difference; see [EngineUndecided]
// for the arguments that may be one.
func SameEngine(current *chschema.ObservedTable, declared string) bool {
	if slices.Equal(engineTokens(current.Engine), engineTokens(declared)) {
		return true
	}
	if !chresolve.IsMergeTree(declared) {
		same, undecided := compareStored(storedArguments(current.Engine), storedArguments(declared))
		return same && undecided == ""
	}
	if sameSharedEngine(current.Engine, declared) {
		return true
	}
	defaults := current.ReplicaDefaults
	if defaults.IsZero() {
		return false
	}
	held, ok := parseReplicated(current.Engine)
	if !ok || !held.located {
		return false
	}
	want, ok := parseReplicated(declared)
	if !ok || want.located {
		return false
	}
	return held.name == want.name && held.path == defaults.Path && held.replica == defaults.Name &&
		slices.EqualFunc(held.arguments, want.arguments, slices.Equal[[]string])
}

// Cloud can store a bare or replicated engine as Shared. A declaration with
// explicit replica coordinates must still match both coordinates exactly.
func sameSharedEngine(observed, declared string) bool {
	tokens := expressionTokens(observed)
	if len(tokens) == 0 || !strings.HasPrefix(tokens[0], "Shared") {
		return false
	}
	held, ok := replicatedVariant(tokens, "Shared")
	if !ok {
		return false
	}
	want, ok := replicatedVariant(expressionTokens(declared), "Replicated")
	if !ok || held.name != want.name {
		return false
	}
	if want.located && (!held.located || held.path != want.path || held.replica != want.replica) {
		return false
	}
	return slices.EqualFunc(held.arguments, want.arguments, slices.Equal[[]string])
}

// engineTokens returns the tokens of an engine without the quotes of its name
// and the parentheses around an argument that is one expression. Measured on
// 26.12, the server stores `ENGINE = Null` as "`Null`", and 24.10 stores
// SummingMergeTree((v)) as SummingMergeTree(v), which 26.12 keeps as written.
func engineTokens(engine string) []string {
	tokens := expressionTokens(engine)
	if len(tokens) == 0 {
		return nil
	}
	if name, ok := chcolumn.UnquoteIdentifier(tokens[0]); ok {
		tokens[0] = name
	}
	if len(tokens) < 3 || !enclosesKey(tokens[1:]) {
		return tokens
	}
	result := []string{tokens[0], "("}
	for i, argument := range splitArguments(tokens[2 : len(tokens)-1]) {
		if i > 0 {
			result = append(result, ",")
		}
		for enclosesKey(argument) && len(splitArguments(argument[1:len(argument)-1])) == 1 {
			argument = argument[1 : len(argument)-1]
		}
		result = append(result, argument...)
	}
	return append(result, ")")
}

// storedArguments returns the tokens of an engine outside the MergeTree family
// with each argument that is one name as the string the server stores for it.
// Measured on 24.10 and 26.12, Distributed(default, db, t) reads back as
// Distributed('default', 'db', 't') and File(CSV) as File('CSV').
func storedArguments(engine string) []string {
	tokens := engineTokens(engine)
	if len(tokens) < 3 || !enclosesKey(tokens[1:]) {
		return tokens
	}
	result := []string{tokens[0], "("}
	for i, argument := range splitArguments(tokens[2 : len(tokens)-1]) {
		if i > 0 {
			result = append(result, ",")
		}
		if len(argument) == 1 && !literal(argument) {
			if name, ok := chcolumn.UnquoteIdentifier(argument[0]); ok {
				argument = []string{chcolumn.StringLiteral(name)}
			}
		}
		result = append(result, argument...)
	}
	return append(result, ")")
}

// DeclaredEngine is the engine a declaration of current's table writes: the
// engine as the server reports it, or, for a Replicated MergeTree engine whose
// Keeper path and replica name are current's [chschema.ReplicaDefaults], the
// engine without the two, with every other argument as the server reports it:
// ReplicatedReplacingMergeTree(ver) for
// ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', ver).
//
// The server reports a table created from the bare engine with both arguments
// filled in, and a file that names them is refused by a Replicated database
// on 24.10 (code 36, "It's not allowed to specify explicit zookeeper_path and
// replica_name"), measured on a 24.10 server with Keeper whatever the two say.
// The bare engine takes the same defaults on every supported line, and
// [SameEngine] reads it as the table's engine. A path or replica the server
// would not give the table stays written, since the bare engine would put the
// table elsewhere; so does every engine without replica defaults on current.
func DeclaredEngine(current *chschema.ObservedTable) string {
	defaults := current.ReplicaDefaults
	held, ok := parseReplicated(current.Engine)
	if defaults.IsZero() || !ok || !held.located || held.path != defaults.Path || held.replica != defaults.Name {
		return current.Engine
	}
	if len(held.arguments) == 0 {
		return held.name
	}
	return held.name + "(" + argumentsAfterReplica(current.Engine) + ")"
}

// argumentsAfterReplica is the text of the arguments of engine after its
// first two, as written, for an engine [parseReplicated] reads as located
// with more arguments after the replica name.
func argumentsAfterReplica(engine string) string {
	lex := lexer.NewLexerWithOptions(engine, dialectlexer.Options(platform.ClickHouse))
	depth, commas, start := 0, 0, 0
	for {
		token := lex.NextToken()
		switch {
		case token.Type == lexer.TokenEOF:
			return strings.TrimSpace(engine[start:])
		case token.Value == "(" || token.Value == "[":
			depth++
		case token.Value == ")" || token.Value == "]":
			depth--
			if depth == 0 {
				return strings.TrimSpace(engine[start:token.Start])
			}
		case token.Value == "," && depth == 1:
			commas++
			if commas == 2 {
				start = token.End
			}
		}
	}
}

// replicatedEngine is a Replicated MergeTree engine with its arguments read
// the way the server reads them.
type replicatedEngine struct {
	name string
	// located reports arguments that begin with the Keeper path and the
	// replica name, which path and replica then hold unquoted.
	located       bool
	path, replica string
	// arguments are the tokens of every other argument, in order: those of
	// the engine the table replicates, such as the version column of a
	// ReplacingMergeTree.
	arguments [][]string
}

// parseReplicated reads engine as a Replicated MergeTree engine: its name, and
// a list of arguments when one follows, and nothing after the list. It reports
// false for any other engine, and for arguments the server refuses.
//
// The arguments begin with the path and the replica when the first two are
// literals. They leave both out, so the server takes its defaults, when there
// are none, when the first is not a literal, as in
// ReplicatedReplacingMergeTree(ver), or when the engine is
// ReplicatedGraphiteMergeTree and its one argument is the name of its rollup
// configuration. The server refuses every other list.
func parseReplicated(engine string) (replicatedEngine, bool) {
	tokens := expressionTokens(engine)
	if len(tokens) == 0 || !strings.HasPrefix(tokens[0], "Replicated") {
		return replicatedEngine{}, false
	}
	return replicatedVariant(tokens, "Replicated")
}

func replicatedVariant(tokens []string, prefix string) (replicatedEngine, bool) {
	if len(tokens) == 0 || !strings.HasSuffix(tokens[0], "MergeTree") {
		return replicatedEngine{}, false
	}
	result := replicatedEngine{name: "Replicated" + strings.TrimPrefix(tokens[0], prefix)}
	var arguments [][]string
	switch {
	case len(tokens) == 1:
	case len(tokens) >= 3 && tokens[1] == "(" && tokens[len(tokens)-1] == ")" && enclosesKey(tokens[1:]):
		arguments = splitArguments(tokens[2 : len(tokens)-1])
	default:
		return replicatedEngine{}, false
	}
	switch {
	case len(arguments) >= 2 && literal(arguments[0]) && literal(arguments[1]):
		path, pathOK := unquoteLiteral(arguments[0][0])
		replica, replicaOK := unquoteLiteral(arguments[1][0])
		if !pathOK || !replicaOK {
			return replicatedEngine{}, false
		}
		result.located, result.path, result.replica, result.arguments = true, path, replica, arguments[2:]
	case len(arguments) == 0 || !literal(arguments[0]) || len(arguments) == 1 && result.name == "ReplicatedGraphiteMergeTree":
		result.arguments = arguments
	default:
		return replicatedEngine{}, false
	}
	return result, true
}

// splitArguments splits the tokens of an argument list at its top-level
// commas. An empty list has no argument.
func splitArguments(tokens []string) [][]string {
	if len(tokens) == 0 {
		return nil
	}
	var arguments [][]string
	depth, start := 0, 0
	for i, token := range tokens {
		switch token {
		case "(", "[":
			depth++
		case ")", "]":
			depth--
		case ",":
			if depth == 0 {
				arguments = append(arguments, tokens[start:i])
				start = i + 1
			}
		}
	}
	return append(arguments, tokens[start:])
}

// literal reports an argument that is one string or number literal.
func literal(argument []string) bool {
	if len(argument) != 1 || argument[0] == "" {
		return false
	}
	first := argument[0][0]
	return first == '\'' || first >= '0' && first <= '9'
}

// unquoteLiteral returns the text a single-quoted ClickHouse literal spells,
// decoded as the server decodes it, and a number as written. The decoding is
// the shared lexer's for ClickHouse strings, the one the replay guard reads an
// engine's arguments with, so an escape reads the same in a comparison and in
// a replay. It reports false for a literal that does not close and for a \x
// without two hexadecimal digits, so an engine it cannot read compares as
// written.
func unquoteLiteral(token string) (string, bool) {
	if !strings.HasPrefix(token, "'") {
		return token, true
	}
	return lexer.StringValue(token, dialectlexer.Options(platform.ClickHouse))
}
