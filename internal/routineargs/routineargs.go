// Package routineargs reduces a PostgreSQL routine's argument list to the
// forms a comparison matches routines on.
//
// A schema declares arguments as its author wrote them, and PostgreSQL reports
// pg_get_function_identity_arguments. [Signature] is the whole identity, with
// parameter names and modes, which is how a CREATE or DROP names an overload.
// [InputTypes] is the input argument types alone, which is how GRANT and REVOKE
// name one. Both are here so that every package matching a declared routine to
// a recorded one, or two declarations to each other, reduces the arguments the
// same way.
package routineargs

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Signature reduces a routine's argument list to the form both sides of a
// comparison can be matched on.
//
// The two sides describe the same arguments differently. A schema declares what
// the author wrote -- `a int4`, `b varchar(50) DEFAULT 'x'` -- while PostgreSQL
// reports `pg_get_function_identity_arguments`, which keeps the parameter names
// and modes, drops defaults, and canonicalizes each type to its full spelling
// with modifiers stripped: `a integer`, `b character varying`. Measured on
// PostgreSQL 18.
//
// Running BOTH sides through this function is what makes them comparable, so it
// is deliberately not a PostgreSQL emulator: it has to agree with the catalog,
// not reproduce it.
func Signature(arguments string) string {
	parts := splitTopLevel(arguments)
	normalized := make([]string, 0, len(parts))
	for _, part := range parts {
		token := normalizeRoutineArgument(part)
		if token == "" {
			continue
		}
		normalized = append(normalized, token)
	}
	return strings.Join(normalized, ", ")
}

// routineArgumentModes are the argument-mode prefixes a declaration may carry.
//
// Only three survive into an identity, and that is measured rather than
// assumed: PostgreSQL 18 reports `IN a int, OUT b int` as `a integer, OUT b
// integer`, dropping the redundant IN because it is the default mode while
// keeping the others. So IN is recognized in order to be REMOVED, and the rest
// are part of the identity -- `INOUT a integer` and `a integer` are different
// signatures.
var routineArgumentModes = []string{"variadic", "inout", "out", "in"}

// routineModesInIdentity are the modes the catalog keeps.
var routineModesInIdentity = map[string]bool{"variadic": true, "inout": true, "out": true}

// routineTypeAliases maps the spellings a schema may write to the one the
// catalog reports.
//
// Only the aliases PostgreSQL itself canonicalizes are listed, each measured
// against pg_get_function_identity_arguments rather than assumed. A spelling
// absent here normalizes to itself, so an unmapped alias makes two identical
// arguments compare unequal -- which surfaces as an add and a remove rather
// than as a silent mismatch.
var routineTypeAliases = map[string]string{
	"float":                      "double precision",
	"dec":                        "numeric",
	"varbit":                     "bit varying",
	"nchar":                      "character",
	"bpchar":                     "character",
	"char varying":               "character varying",
	"national character":         "character",
	"national char":              "character",
	"national character varying": "character varying",
	"national char varying":      "character varying",
	"int":                        "integer",
	"int4":                       "integer",
	"int2":                       "smallint",
	"int8":                       "bigint",
	"serial":                     "integer",
	"bigserial":                  "bigint",
	"bool":                       "boolean",
	"varchar":                    "character varying",
	"char":                       "character",
	"timestamptz":                "timestamp with time zone",
	"timetz":                     "time with time zone",
	"timestamp":                  "timestamp without time zone",
	"time":                       "time without time zone",
	"decimal":                    "numeric",
	"float8":                     "double precision",
	"float4":                     "real",
}

// quotedTypeNames maps the typname of a built-in type, the name a declaration
// quotes it by, to the spelling pg_get_function_identity_arguments gives it,
// where the two differ. A quoted name is no grammar alias: `"int"` and
// `"integer"` name no type, so [routineTypeAliases] does not apply to it, and
// `"char"` is the one-byte type the catalog reports quoted. Measured on
// PostgreSQL 18.6 from pg_type and from the identity of a function declared
// with each name.
var quotedTypeNames = map[string]string{
	"bool":        "boolean",
	"bpchar":      "character",
	"char":        `"char"`,
	"float4":      "real",
	"float8":      "double precision",
	"int2":        "smallint",
	"int4":        "integer",
	"int8":        "bigint",
	"time":        "time without time zone",
	"timestamp":   "timestamp without time zone",
	"timestamptz": "timestamp with time zone",
	"timetz":      "time with time zone",
	"varbit":      "bit varying",
	"varchar":     "character varying",
}

// unquotedTypeNames are the built-in types the catalog spells by their
// typname, so a declaration that quotes one names what the catalog reports
// bare. Measured on PostgreSQL 18.6: every base type of pg_catalog whose
// format_type is its typname.
var unquotedTypeNames = strings.Fields(`aclitem bit box bytea cid cidr circle date gtsvector inet int2vector
	interval json jsonb jsonpath line lseg macaddr macaddr8 money name numeric oid oidvector path
	pg_brin_bloom_summary pg_brin_minmax_multi_summary pg_dependencies pg_lsn pg_mcv_list pg_ndistinct
	pg_node_tree pg_snapshot point polygon refcursor regclass regcollation regconfig regdictionary
	regnamespace regoper regoperator regproc regprocedure regrole regtype text tid tsquery tsvector
	txid_snapshot uuid xid xid8 xml`)

// quotedTypeSpelling returns the spelling the catalog gives a built-in type a
// declaration names by its quoted typname, such as `"int4"`, and false for any
// other word: an unquoted one, and a quoted name of no built-in type, which
// stays as written. An array type's typname is its element's with a leading
// underscore, `"_int4"`, and is spelled as the element is, followed by [].
func quotedTypeSpelling(word string) (string, bool) {
	name, quoted := strings.CutPrefix(word, `"`)
	name, closed := strings.CutSuffix(name, `"`)
	if !quoted || !closed || name == "" || strings.Contains(name, `"`) {
		return "", false
	}
	if spelled, ok := builtInTypeSpelling(name); ok {
		return spelled, true
	}
	if element, array := strings.CutPrefix(name, "_"); array {
		if spelled, ok := builtInTypeSpelling(element); ok {
			return spelled + "[]", true
		}
	}
	return "", false
}

// builtInTypeSpelling is the catalog's spelling of the built-in type called
// typname, and false for a name no built-in type has.
func builtInTypeSpelling(typname string) (string, bool) {
	if spelled, ok := quotedTypeNames[typname]; ok {
		return spelled, true
	}
	return typname, slices.Contains(unquotedTypeNames, typname)
}

// normalizeRoutineArgument reduces one argument to `[mode ][name ]type`.
func normalizeRoutineArgument(argument string) string {
	text := strings.TrimSpace(argument)
	if text == "" {
		return ""
	}
	// A default is not part of the identity, and the catalog drops it. The
	// expression may contain anything, including commas already handled by the
	// top-level split, so the whole tail goes.
	text, _, _ = CutDefault(text)
	mode, rest := splitArgumentMode(text)
	if routineModesInIdentity[mode] {
		return strings.ToUpper(mode) + " " + normalizeRoutineType(rest)
	}
	return normalizeRoutineType(rest)
}

// normalizeRoutineType strips a type modifier and maps an alias, leaving any
// leading parameter name alone because the catalog keeps it.
func normalizeRoutineType(text string) string {
	text = WithoutTypeModifiers(arraySuffix(text))
	dimensions := 0
	for strings.HasSuffix(text, "[]") {
		dimensions++
		text = strings.TrimSpace(strings.TrimSuffix(text, "[]"))
	}
	array := strings.Repeat("[]", dimensions)
	fields := words(text)
	if len(fields) == 0 {
		return array
	}
	// The last word is the type unless the whole argument IS a type, which is
	// how an unnamed argument arrives. Multi-word types such as `double
	// precision` are already canonical and are left whole.
	for i := range fields {
		suffix := strings.ToLower(strings.Join(fields[i:], " "))
		if mapped, ok := routineTypeAliases[suffix]; ok {
			return strings.TrimSpace(strings.ToLower(strings.Join(fields[:i], " "))+" "+mapped) + array
		}
	}
	head := strings.Join(fields[:len(fields)-1], " ")
	tail := strings.ToLower(fields[len(fields)-1])
	if spelled, ok := quotedTypeSpelling(fields[len(fields)-1]); ok {
		tail = spelled
	} else if name, ok := strings.CutPrefix(tail, "pg_catalog."); ok {
		if spelled, found := builtInTypeSpelling(name); found {
			tail = spelled
		}
	}
	joined := strings.TrimSpace(head + " " + tail)
	return strings.ToLower(joined) + array
}

// PostgreSQL chooses a floating-point type from the precision. Resolve it
// before dropping ordinary modifiers so overloads keep their identities.
var floatPrecision = regexp.MustCompile(`(?is)^(.*\s)?float\s*\(\s*(\d+)\s*\)\s*((?:\[\])*)$`)

func floatType(text string) (string, bool) {
	parts := floatPrecision.FindStringSubmatch(text)
	if parts == nil {
		return "", false
	}
	bits, err := strconv.Atoi(parts[2])
	if err != nil || bits < 1 || bits > 53 {
		return text, true
	}
	name := "double precision"
	if bits <= 24 {
		name = "real"
	}
	return parts[1] + name + parts[3], true
}

// WithoutTypeModifiers removes unquoted parenthesized modifiers from a routine
// type declaration, preserving array suffixes, time zone words and quoted names.
// PostgreSQL discards these modifiers in arguments and results alike. Identity
// matching and definition comparison must share this rule, or a routine can
// match its overload yet be replaced on every comparison.
//
// The input must be a type or one argument declaration without its default,
// never a TABLE result list or a default expression. Unbalanced input is kept
// unchanged so it cannot compare equal to a valid catalog type.
func WithoutTypeModifiers(text string) string {
	if resolved, ok := floatType(strings.TrimSpace(text)); ok {
		return resolved
	}
	var result strings.Builder
	var quote byte
	depth := 0
	for i := 0; i < len(text); i++ {
		character := text[i]
		switch {
		case quote != 0:
			if depth == 0 {
				result.WriteByte(character)
			}
			if character == quote {
				if i+1 < len(text) && text[i+1] == quote {
					i++
					if depth == 0 {
						result.WriteByte(text[i])
					}
				} else {
					quote = 0
				}
			}
		case character == '\'' || character == '"':
			quote = character
			if depth == 0 {
				result.WriteByte(character)
			}
		case character == '(':
			depth++
		case character == ')':
			depth--
			if depth < 0 {
				return text
			}
		case depth == 0:
			result.WriteByte(character)
		}
	}
	if depth != 0 || quote != 0 {
		return text
	}
	return strings.TrimSpace(result.String())
}

// CutDefault splits one argument at its default: the declaration before a
// top-level DEFAULT or `=`, and the expression after it, both trimmed. found is
// false for an argument that declares no default, and declaration is then the
// whole argument.
//
// The two spellings are one clause, and PostgreSQL prints both as DEFAULT. Only
// a top-level occurrence counts, so `=` or DEFAULT inside a string literal, a
// quoted name or the default's own parentheses is not taken for the clause.
func CutDefault(argument string) (declaration, expression string, found bool) {
	at, width := -1, 0
	topLevel(argument, func(index int) bool {
		switch {
		case argument[index] == '=':
			at, width = index, 1
		case hasWordAt(argument, index, "default"):
			at, width = index, len("default")
		default:
			return true
		}
		return false
	})
	if at < 0 {
		return strings.TrimSpace(argument), "", false
	}
	return strings.TrimSpace(argument[:at]), strings.TrimSpace(argument[at+width:]), true
}

// hasWordAt reports whether word, in any case, stands at text[index] as a
// whole word.
func hasWordAt(text string, index int, word string) bool {
	end := index + len(word)
	return end <= len(text) && strings.EqualFold(text[index:end], word) &&
		(index == 0 || !isWordByte(text[index-1])) &&
		(end == len(text) || !isWordByte(text[end]))
}

// isWordByte reports whether a byte can be part of an unquoted SQL word.
func isWordByte(character byte) bool {
	return character == '_' || character == '$' ||
		character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' ||
		character >= '0' && character <= '9' || character >= 0x80
}

// topLevel calls visit with the index of every byte of text outside
// parentheses, brackets, string literals and quoted identifiers, in order, and
// stops when visit answers false. A default can hold all of them --
// `ARRAY[1, 2]`, `'a,b'`, `lower('X')` -- and none of what is inside is part of
// the argument list's own structure.
func topLevel(text string, visit func(index int) bool) {
	depth := 0
	l := lexer.NewLexerWithOptions(text, dialectlexer.Options("postgres"))
	for token := l.NextToken(); token.Type != lexer.TokenEOF; token = l.NextToken() {
		switch token.Value {
		case "(", "[":
			depth++
		case ")", "]":
			depth--
		default:
			if depth == 0 && token.Type != lexer.TokenComment && token.Type != lexer.TokenString && !visit(token.Start) {
				return
			}
		}
	}
}

func stripArgumentComments(text string) string {
	if !strings.Contains(text, "--") && !strings.Contains(text, "/*") {
		return text
	}
	l := lexer.NewLexerWithOptions(text, dialectlexer.Options("postgres"))
	var out strings.Builder
	for token := l.NextToken(); token.Type != lexer.TokenEOF; token = l.NextToken() {
		if token.Type == lexer.TokenComment {
			out.WriteByte(' ')
		} else {
			out.WriteString(token.Value)
		}
	}
	return out.String()
}

// splitTopLevel splits an argument list on its top-level commas, so
// `numeric(10,2)` and `DEFAULT 'a,b'` stay one argument each.
func splitTopLevel(text string) []string {
	text = stripArgumentComments(text)
	parts := make([]string, 0)
	start := 0
	topLevel(text, func(index int) bool {
		if text[index] == ',' {
			parts = append(parts, text[start:index])
			start = index + 1
		}
		return true
	})
	if rest := text[start:]; strings.TrimSpace(rest) != "" {
		parts = append(parts, rest)
	}
	return parts
}

// InputTypes reduces a routine grant's argument list to
// the input argument types alone, which is what names a routine in GRANT and
// REVOKE.
//
// The two sides spell it differently. A declaration writes what PostgreSQL
// accepts after ON FUNCTION -- `f(uuid)`, `f(p uuid)`, `f(IN p uuid)` -- and the
// catalog read reports pg_get_function_identity_arguments, which keeps the
// parameter names: `p uuid`. Both pass through here. A mode is dropped, an OUT
// argument is dropped whole because PostgreSQL ignores it when it resolves the
// routine, and a leading word is taken for a parameter name unless it opens a
// multi-word type such as `double precision` or `timestamp with time zone`.
// A spelling this reads wrongly makes one routine two, which surfaces as a
// grant added and another removed rather than as a silent match.
func InputTypes(arguments string) string {
	return inputTypes(arguments, normalizeRoutineType)
}

// AddressedTypes is [InputTypes] as a statement that names the routine has to
// write them: the case of a type name in double quotes stays, since `"My T"` and
// `"my t"` are two types to the server.
func AddressedTypes(arguments string) string {
	return inputTypes(arguments, func(written string) string {
		spelled := normalizeRoutineType(written)
		if !strings.Contains(spelled, `"`) {
			return spelled
		}
		return WithoutTypeModifiers(arraySuffix(written))
	})
}

func inputTypes(arguments string, spell func(typ string) string) string {
	parts := splitTopLevel(arguments)
	types := make([]string, 0, len(parts))
	for _, part := range parts {
		argument := ParseArgument(part)
		if argument.Mode == "out" || argument.Type == "" {
			continue
		}
		types = append(types, spell(argument.Type))
	}
	return strings.Join(types, ", ")
}

// ImpliedResult answers the result type PostgreSQL gives a function that
// declares OUT arguments and no RETURNS clause, spelled the way
// pg_get_function_result prints it, or empty for an argument list with no
// output.
//
// The server derives it from the arguments that return a value, OUT and INOUT
// alike: one such argument is the function's result, and two or more make it a
// record. Measured on PostgreSQL 18.6:
//
//	declared                          pg_get_function_result
//	a integer DEFAULT 1, OUT b text   text
//	INOUT a int4                      integer
//	a int, OUT b varchar(10)          character varying
//	a int, OUT b int, OUT c text      record
//
// A declaration that leaves RETURNS out is compared against that type.
// Compared as an empty clause, it differs from the catalog's on every plan
// (stokaro/ptah#3690).
func ImpliedResult(arguments string) string {
	var types []string
	for _, part := range splitTopLevel(arguments) {
		text, _, _ := CutDefault(part)
		mode, rest := splitArgumentMode(text)
		if (mode == "out" || mode == "inout") && rest != "" {
			types = append(types, normalizeRoutineType(withoutParameterName(rest)))
		}
	}
	switch len(types) {
	case 0:
		return ""
	case 1:
		return types[0]
	default:
		return "record"
	}
}

// AsSet answers the result of a function that returns a set, with SETOF in
// front of it when the result as reported does not already say so. A caller
// asks it for a function whose pg_proc.proretset is true, and keeps the
// reported result otherwise.
//
// reported is what pg_get_function_result printed. PostgreSQL 18.6 prints the
// set itself, `SETOF items` or `TABLE(r items)`, and the answer is reported
// unchanged. CockroachDB v26.3.2 leaves it out: a function declared `RETURNS
// SETOF items` reads back as `items`, and one declared `RETURNS TABLE (a INT8,
// b STRING)` as `record`, while proretset is true for both. Read as printed,
// the result loses the SETOF, a declaration that keeps it differs from its own
// read-back, and every plan drops the function and creates it again
// (stokaro/ptah#4058).
func AsSet(reported string) string {
	trimmed := strings.TrimSpace(reported)
	if trimmed == "" {
		return reported
	}
	lowered := strings.ToLower(trimmed)
	if strings.HasPrefix(lowered, "setof ") || strings.HasPrefix(lowered, "table(") || strings.HasPrefix(lowered, "table (") {
		return reported
	}
	return "SETOF " + trimmed
}

var arrayEnding = regexp.MustCompile(`(?i)(?:\s+ARRAY\s*|\s*\[\s*\d*\s*\])+$`)

// PostgreSQL identifies an array by element type, regardless of its bounds.
func arraySuffix(text string) string {
	return arrayEnding.ReplaceAllString(text, "[]")
}

// words are the parts of text between its white space. White space inside
// double quotes is part of a name.
func words(text string) []string {
	quoted := false
	return strings.FieldsFunc(text, func(r rune) bool {
		if r == '"' {
			quoted = !quoted
		}
		return !quoted && unicode.IsSpace(r)
	})
}

// A mode may precede the name or follow it.
func splitArgumentMode(text string) (mode, rest string) {
	parts := words(text)
	isMode := func(word string) bool { return slices.Contains(routineArgumentModes, strings.ToLower(word)) }
	switch {
	case len(parts) > 1 && isMode(parts[0]):
		return strings.ToLower(parts[0]), strings.Join(parts[1:], " ")
	case len(parts) > 2 && isMode(parts[1]):
		return strings.ToLower(parts[1]), parts[0] + " " + strings.Join(parts[2:], " ")
	}
	return "", text
}

// multiWordTypeStarts are the first words of PostgreSQL type names that are
// more than one word, measured against pg_get_function_identity_arguments on
// PostgreSQL 18.
var multiWordTypeStarts = map[string]bool{
	"double": true, "character": true, "char": true, "national": true, "bit": true,
	"timestamp": true, "time": true, "interval": true,
}

// cutParameterName splits an argument without its mode and its default into the
// leading parameter name, empty where it has none, and the type.
func cutParameterName(text string) (name, typ string) {
	text = arraySuffix(text)
	if parts := floatPrecision.FindStringSubmatch(text); parts != nil && parts[1] == "" {
		return "", text
	}
	parts := words(text)
	if len(parts) < 2 || multiWordTypeStarts[strings.ToLower(parts[0])] || strings.HasPrefix(parts[1], "(") {
		return "", text
	}
	return parts[0], strings.Join(parts[1:], " ")
}

// withoutParameterName drops a leading parameter name from an argument that
// has one.
func withoutParameterName(text string) string {
	_, typ := cutParameterName(text)
	return typ
}

// Argument is one argument of a list: its mode in lower case, empty where the
// list states none, its name with the quotes it is written in, empty for an
// argument without one, and its type.
type Argument struct {
	Mode, Name, Type string
}

// ParseArgument reads one argument of a list, without its default.
func ParseArgument(argument string) Argument {
	text, _, _ := CutDefault(argument)
	mode, rest := splitArgumentMode(text)
	name, typ := cutParameterName(strings.TrimSpace(rest))
	return Argument{Mode: mode, Name: name, Type: strings.TrimSpace(typ)}
}

// SplitTarget splits a routine named with its argument types, `purge(uuid)`,
// into the name and the argument list between the parentheses. It reports
// false when the value names no argument list, which a grant target must
// have: PostgreSQL tells overloaded routines apart by their argument types.
// Every source that spells a routine target this way reads it here, so they
// cannot come to disagree about where the name ends.
func SplitTarget(value string) (name, arguments string, ok bool) {
	value = strings.TrimSpace(value)
	open := strings.Index(value, "(")
	if open <= 0 || !strings.HasSuffix(value, ")") {
		return "", "", false
	}
	return strings.TrimSpace(value[:open]), strings.TrimSpace(value[open+1 : len(value)-1]), true
}

// ArgumentTypes returns the type of each argument of an argument list, OUT and
// INOUT ones included, without its mode, its name or its default, spelled as
// the list writes it. A routine depends on every one of these types: a
// parameter of a table's row type holds that table, whatever its mode.
func ArgumentTypes(arguments string) []string {
	var types []string
	for _, part := range splitTopLevel(arguments) {
		if argument := ParseArgument(part); argument.Type != "" {
			types = append(types, argument.Type)
		}
	}
	return types
}

// ResultTypes returns the types a routine's result names, spelled as the
// result writes them: the type, the element type of SETOF, or each column type
// of RETURNS TABLE. A routine depends on each of them as it does on its
// arguments' types.
func ResultTypes(returns string) []string {
	result := strings.TrimSpace(returns)
	if fields := strings.Fields(result); len(fields) > 1 && strings.EqualFold(fields[0], "SETOF") {
		result = strings.TrimSpace(result[len(fields[0]):])
	}
	if len(result) > len("TABLE") && strings.EqualFold(result[:len("TABLE")], "TABLE") {
		columns := strings.TrimSpace(result[len("TABLE"):])
		if strings.HasPrefix(columns, "(") && strings.HasSuffix(columns, ")") {
			return ArgumentTypes(columns[1 : len(columns)-1])
		}
	}
	if result == "" {
		return nil
	}
	return []string{result}
}

// Split returns the arguments of an argument list one entry each, split on
// the commas outside parentheses and string literals, so `numeric(10,2)`
// stays one argument. Each entry is trimmed and empty entries are dropped;
// joining the result with ", " gives back an equivalent list.
func Split(arguments string) []string {
	parts := splitTopLevel(arguments)
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
