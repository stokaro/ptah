// Package goosesql reads the lines of a Goose SQL migration that Goose acts on
// itself: its `-- +goose` annotations, and the variables it fills in between
// ENVSUB ON and ENVSUB OFF.
//
// The native importer and the Atlas-compatible reader both take the answer from
// here. An annotation one of them read as an ordinary comment would leave the
// lines under it in the section above, and a rollback would run at the end of
// the migration it reverts.
package goosesql

import (
	"fmt"
	"strings"
)

// Annotation is one annotation of a Goose SQL migration.
type Annotation string

// The annotations Goose has.
const (
	// None is the answer for a line that carries no annotation.
	None           Annotation = ""
	Up             Annotation = "Up"
	Down           Annotation = "Down"
	StatementBegin Annotation = "StatementBegin"
	StatementEnd   Annotation = "StatementEnd"
	NoTransaction  Annotation = "NO TRANSACTION"
	EnvsubOn       Annotation = "ENVSUB ON"
	EnvsubOff      Annotation = "ENVSUB OFF"
)

// prefix introduces an annotation on a comment line.
const prefix = "+goose"

var annotations = []Annotation{Up, Down, StatementBegin, StatementEnd, NoTransaction, EnvsubOn, EnvsubOff}

// AnnotationOf reports the annotation line carries, and [None] for a line Goose
// reads as SQL or as a comment.
//
// Goose looks for its prefix anywhere in a line that starts with `--`, drops
// every `--` of the line and the prefix, and compares the rest with its
// annotations in any letter case. So `--+goose Down` and `-- +goose down` are
// the Down annotation. A comment line that holds the prefix and is no annotation
// stops Goose, and so does an indented one. AnnotationOf returns an error for
// both, because what stands under such a line has no section anybody ran.
func AnnotationOf(line string) (Annotation, error) {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "--") || !strings.Contains(trimmed, prefix) {
		return None, nil
	}
	if strings.HasPrefix(line, " ") || strings.HasPrefix(line, "\t") {
		return None, fmt.Errorf("Goose refuses the annotation %q, because it is indented", trimmed)
	}
	name := strings.TrimSpace(strings.Replace(strings.ReplaceAll(trimmed, "--", ""), prefix, "", 1))
	for _, annotation := range annotations {
		if strings.EqualFold(name, string(annotation)) {
			return annotation, nil
		}
	}
	return None, fmt.Errorf("Goose has no annotation %q; it has Up, Down, StatementBegin, StatementEnd, "+
		"NO TRANSACTION, ENVSUB ON and ENVSUB OFF", trimmed)
}

// Substitute returns a line of an ENVSUB section as Goose runs it, for a line
// that names no variable: `$$` and `\$` stand for one dollar sign.
//
// A line that names a variable is refused. Goose takes the value from the
// environment of the machine that ran the migration, so the file does not hold
// the text that ran, not even where a default follows the name.
func Substitute(line string) (string, error) {
	var out strings.Builder
	for rest := line; rest != ""; {
		switch {
		case strings.HasPrefix(rest, `\\`):
			out.WriteString(`\\`)
			rest = rest[2:]
		case strings.HasPrefix(rest, "$$"), strings.HasPrefix(rest, `\$`):
			out.WriteByte('$')
			rest = rest[2:]
		case rest[0] == '$' && len(rest) > 1 && (rest[1] == '{' || startsName(rest[1])):
			return "", fmt.Errorf("Goose replaces %s with a value from the environment, and the file does not hold that value",
				reference(rest))
		default:
			out.WriteByte(rest[0])
			rest = rest[1:]
		}
	}
	return out.String(), nil
}

// reference is the variable reference text starts with, `$NAME` or `${...}`.
func reference(text string) string {
	if text[1] == '{' {
		end := strings.IndexByte(text, '}')
		if end < 0 {
			return strings.TrimSpace(text)
		}
		return text[:end+1]
	}
	end := 1
	for end < len(text) && (startsName(text[end]) || '0' <= text[end] && text[end] <= '9') {
		end++
	}
	return text[:end]
}

func startsName(char byte) bool {
	return char == '_' || 'a' <= char && char <= 'z' || 'A' <= char && char <= 'Z'
}
