package envbinding

import (
	"fmt"
	"slices"
	"strings"

	"github.com/spf13/pflag"
)

// A variable holds one string, and a repeatable flag takes one value per
// occurrence. The variable of a repeatable flag is therefore a list, one value
// per field; see [SplitList]. Read as one value, `prod,staging` would name one
// environment that nothing matches, and the protection the flag asks for would
// be off without a word (stokaro/ptah#8405).

// wholeValueAnnotation marks a flag whose variable is one value; see
// [ReadWhole].
const wholeValueAnnotation = "ptah.env.whole"

// wholeValueNames names the repeatable flags whose one value can hold a comma:
// paths, URLs, name=value variables and free text. Their variable is one value
// on every command.
var wholeValueNames = []string{
	"accept-finding",
	"atlas-project-var",
	"backup",
	"db-url",
	"directive",
	"file",
	"from",
	"root-dir",
	"schema-file",
	"to",
	"url",
	"var",
}

// ReadWhole makes the variable of flag one value, for a repeatable flag whose
// value can hold a comma and whose name says no such thing on other commands.
func ReadWhole(flag *pflag.Flag) {
	if flag.Annotations == nil {
		flag.Annotations = make(map[string][]string)
	}
	flag.Annotations[wholeValueAnnotation] = []string{"true"}
}

// ListName reports whether the variable of a repeatable flag named name is a
// list: true unless a value of the flag can hold a comma.
func ListName(name string) bool {
	return !slices.Contains(wholeValueNames, name)
}

// List reports whether the variable of flag is read as a list by [SplitList].
// It is for a flag that takes one value per occurrence and stores each as
// written, a pflag stringArray. A stringSlice splits its own value, and every
// other flag takes the variable as its one value.
func List(flag *pflag.Flag) bool {
	if flag.Value.Type() != "stringArray" || !ListName(flag.Name) {
		return false
	}
	return len(flag.Annotations[wholeValueAnnotation]) == 0
}

// SplitList returns the values the list variable envName holds in value. The
// values are separated by commas, on one line. White space around a value is
// dropped, and a blank value is left out.
//
// A value holds a comma when it is quoted. A double quote, a backtick or a
// square bracket that begins a value, or follows a dot in it, opens a quoted
// part that runs to the matching mark, a doubled one standing for itself, so
// public."a,b" is one value. A value written wholly between double quotes is
// read without them and keeps its white space, so `"a,b",c` is a,b and c. A
// quoted part that does not close, a line break between values and a quoted
// value that is blank are refused.
func SplitList(envName, value string) ([]string, error) {
	text := strings.TrimSpace(value)
	if strings.ContainsAny(text, "\r\n") {
		return nil, listError(envName, value, "it holds a line break")
	}
	var values []string
	for {
		comma, ok := fieldEnd(text)
		if !ok {
			return nil, listError(envName, value, "a quoted part does not close")
		}
		item, quoted := unquoteField(strings.TrimSpace(text[:comma]))
		switch {
		case quoted && strings.TrimSpace(item) == "":
			return nil, listError(envName, value, "a quoted value is blank")
		case item != "":
			values = append(values, item)
		}
		if comma == len(text) {
			return values, nil
		}
		text = text[comma+1:]
	}
}

// listError is the refusal of a list variable, saying how one is written.
func listError(envName, value, reason string) error {
	return fmt.Errorf("invalid list %q in %s: %s; separate the values with commas on one line, "+
		`and double-quote a value that holds a comma, as in '"a,b",c'`, value, envName, reason)
}

// fieldEnd returns the index of the first comma of text outside a quoted part,
// the length of text where there is none, and false for a quoted part that
// does not close.
func fieldEnd(text string) (int, bool) {
	// partStart is true where a quote mark opens a quoted part: at the start
	// of the field and after a dot, white space aside.
	partStart := true
	for i := 0; i < len(text); i++ {
		c := text[i]
		switch {
		case c == ',':
			return i, true
		case partStart && (c == '"' || c == '`' || c == '['):
			end, closed := closingMark(text, i)
			if !closed {
				return 0, false
			}
			i = end
			partStart = false
		case c == '.':
			partStart = true
		case c != ' ' && c != '\t':
			partStart = false
		}
	}
	return len(text), true
}

// closingMark returns the index of the mark that closes the quoted part opening
// at text[open], reading a doubled closing mark as one that belongs to the part.
func closingMark(text string, open int) (int, bool) {
	mark := text[open]
	if mark == '[' {
		mark = ']'
	}
	for i := open + 1; i < len(text); i++ {
		if text[i] != mark {
			continue
		}
		if i+1 < len(text) && text[i+1] == mark {
			i++
			continue
		}
		return i, true
	}
	return 0, false
}

// unquoteField returns the value of one field, and whether the field was
// written wholly between double quotes. Any other field is returned as it is:
// the reader of a table name reads the quotes in public."a" itself.
func unquoteField(field string) (string, bool) {
	if !strings.HasPrefix(field, `"`) {
		return field, false
	}
	end, closed := closingMark(field, 0)
	if !closed || end != len(field)-1 {
		return field, false
	}
	return strings.ReplaceAll(field[1:end], `""`, `"`), true
}
