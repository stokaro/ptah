package chsql

import (
	"slices"
	"strconv"
	"strings"

	"ptah.run/dialect/clickhouse/chschema"
)

// SameEngine compares the engine of current storage with a declared engine.
// Two spellings compare by [SameExpression], and one more pair is the same
// engine: a Replicated MergeTree engine declared without its Keeper path and
// replica name, and the table's engine that names them, where the two are
// current's [chschema.ReplicaDefaults] and every other argument agrees. The
// server writes those defaults into the table's metadata when it creates the
// table from the bare engine, so the engine it reports always names them.
//
// A declaration that names a path or replica compares by its tokens, so a path
// that differs from the table's is a change, and so is a bare declaration
// against a table whose path or replica is not the server's default. Without
// replica defaults on current the engines compare by tokens alone.
func SameEngine(current *chschema.ObservedTable, declared string) bool {
	if SameExpression(current.Engine, declared) {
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
	if len(tokens) == 0 || !strings.HasPrefix(tokens[0], "Replicated") || !strings.HasSuffix(tokens[0], "MergeTree") {
		return replicatedEngine{}, false
	}
	result := replicatedEngine{name: tokens[0]}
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

// unquoteLiteral returns the text a single-quoted ClickHouse literal spells: a
// backslash and the character after it stand for what [unescaped] says, \x
// before two hexadecimal digits for one byte, and a doubled quote for one
// quote. A number is returned as
// written. It reports false for a literal that does not close and for a \x
// without two digits, so an engine it cannot read compares as written.
func unquoteLiteral(token string) (string, bool) {
	if !strings.HasPrefix(token, "'") {
		return token, true
	}
	if len(token) < 2 || !strings.HasSuffix(token, "'") {
		return "", false
	}
	body := token[1 : len(token)-1]
	var b strings.Builder
	for i := 0; i < len(body); i++ {
		switch c := body[i]; {
		case c == '\\' && i+1 < len(body) && body[i+1] == 'x':
			if i+3 >= len(body) {
				return "", false
			}
			value, err := strconv.ParseUint(body[i+2:i+4], 16, 8)
			if err != nil {
				return "", false
			}
			b.WriteByte(byte(value))
			i += 3
		case c == '\\' && i+1 < len(body):
			i++
			b.WriteString(unescaped(body[i]))
		case c == '\'' && i+1 < len(body) && body[i+1] == '\'':
			i++
			b.WriteByte('\'')
		case c == '\\' || c == '\'':
			return "", false
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), true
}

// unescaped returns the text a backslash and the character c stand for, as
// 24.10 and 26.11 read them: a, b, e, f, n, r, t, v and 0 name control
// characters, N stands for nothing, a backslash, a quote of any kind, a slash
// and a control character stand for themselves, and before any other
// character the server keeps the backslash.
func unescaped(c byte) string {
	switch c {
	case 'a':
		return "\a"
	case 'b':
		return "\b"
	case 'e':
		return "\x1b"
	case 'f':
		return "\f"
	case 'n':
		return "\n"
	case 'r':
		return "\r"
	case 't':
		return "\t"
	case 'v':
		return "\v"
	case '0':
		return "\x00"
	case 'N':
		return ""
	case '\\', '\'', '"', '`', '/':
		return string([]byte{c})
	}
	if c < 0x20 || c == 0x7f {
		return string([]byte{c})
	}
	return string([]byte{'\\', c})
}
