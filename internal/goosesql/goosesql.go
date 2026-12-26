// Package goosesql reads a Goose SQL migration: its `-- +goose` annotations, the
// SQL of each direction, and the variables Goose fills in between ENVSUB ON and
// ENVSUB OFF.
//
// The native importer and the Atlas-compatible reader both take a file apart
// here. An annotation one of them read as an ordinary comment would leave the
// lines under it in the section above, and a rollback would run at the end of
// the migration it reverts. Where the Atlas reading has a rule of its own, it is
// one of the [Options].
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
//
// It also returns an error for an annotation with the prefix in another letter
// case, such as `-- +Goose Down`. Goose reads that line as a comment and runs the
// lines under it with the section above, and its author meant the opposite.
func AnnotationOf(line string) (Annotation, error) {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "--") {
		return None, nil
	}
	text := strings.ReplaceAll(trimmed, "--", "")
	if !strings.Contains(trimmed, prefix) {
		return None, checkPrefixCase(trimmed, text)
	}
	if strings.HasPrefix(line, " ") || strings.HasPrefix(line, "\t") {
		return None, fmt.Errorf("Goose refuses the annotation %q, because it is indented", trimmed)
	}
	if annotation := named(strings.Replace(text, prefix, "", 1)); annotation != None {
		return annotation, nil
	}
	return None, fmt.Errorf("Goose has no annotation %q; it has Up, Down, StatementBegin, StatementEnd, "+
		"NO TRANSACTION, ENVSUB ON and ENVSUB OFF", trimmed)
}

// named is the annotation text names, in any letter case.
func named(text string) Annotation {
	for _, annotation := range annotations {
		if strings.EqualFold(strings.TrimSpace(text), string(annotation)) {
			return annotation
		}
	}
	return None
}

// checkPrefixCase refuses a comment line that is an annotation but for the
// letter case of the prefix. text is the line without its dashes.
func checkPrefixCase(line, text string) error {
	text = strings.TrimSpace(text)
	if len(text) < len(prefix) || !strings.EqualFold(text[:len(prefix)], prefix) {
		return nil
	}
	annotation := named(text[len(prefix):])
	if annotation == None {
		return nil
	}
	return fmt.Errorf("Goose reads %q as a comment, because it takes %s in lower case only; write %q",
		line, prefix, "-- "+prefix+" "+string(annotation))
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
