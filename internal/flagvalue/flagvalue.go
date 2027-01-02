// Package flagvalue reads the value of a command-line flag that takes one of a
// fixed set of words, such as --format or --fail-on.
//
// Every native command reads such a flag through [OneOf], so a value accepted by
// one command in some letter case is accepted by all of them, and a refusal
// reads the same everywhere. A command that kept a check of its own would bring
// back the difference.
package flagvalue

import (
	"fmt"
	"strings"
)

// OneOf returns the accepted word that value names, ignoring letter case and
// the space around it. A value that names none of them is refused with the
// flag, the value and the accepted words in the order given.
//
// An empty value names no word. A flag whose empty value means "not set" has to
// be checked for that before the call.
func OneOf[T ~string](flag, value string, accepted ...T) (T, error) {
	for _, word := range accepted {
		if Is(value, word) {
			return word, nil
		}
	}
	return "", &Refusal{text: fmt.Sprintf("invalid --%s value %q: expected %s", flag, value, list(accepted))}
}

// Refusal is the error of [OneOf]. Its text already names the flag and the
// value, which code that adds both to the error of a flag has to know.
type Refusal struct{ text string }

// Error returns the whole message.
func (r *Refusal) Error() string { return r.text }

// Optional is [OneOf] for a flag whose empty value selects unset.
func Optional[T ~string](flag, value string, unset T, accepted ...T) (T, error) {
	if strings.TrimSpace(value) == "" {
		return unset, nil
	}
	return OneOf(flag, value, accepted...)
}

// Is reports whether value names word, by the rule of [OneOf]. It is for code
// that runs before the owning command has read the flag, or after the command
// refused it.
func Is[T ~string](value string, word T) bool {
	return strings.EqualFold(string(word), strings.TrimSpace(value))
}

// list renders words as "a", "a or b", or "a, b, or c".
func list[T ~string](words []T) string {
	texts := make([]string, 0, len(words))
	for _, word := range words {
		texts = append(texts, string(word))
	}
	switch last := len(texts) - 1; last {
	case -1, 0:
		return strings.Join(texts, "")
	case 1:
		return texts[0] + " or " + texts[1]
	default:
		return strings.Join(texts[:last], ", ") + ", or " + texts[last]
	}
}
