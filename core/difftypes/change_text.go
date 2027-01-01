package difftypes

import "strings"

// changeArrow is the shortest separator of a change text.
const changeArrow = " -> "

// ChangeText writes a change from before to after as the Changes maps of this
// package hold it: "before -> after". [CutChange] reads the two sides back.
//
// A value can contain an arrow of its own, such as a default that reads a JSON
// field, and the text then still has one reading. Where CutChange would take
// an arrow of a value for the separator, the separator is an arrow with more
// dashes than any arrow in the text: "a -> b --> c" is the change of "a -> b"
// to "c". Every other change is written with " -> ".
func ChangeText(before, after string) string {
	separator := changeArrow
	for {
		text := before + separator + after
		if held, wanted, _ := CutChange(text); held == before && wanted == after {
			return text
		}
		separator = " -" + separator[1:]
	}
}

// CutChange splits a change text into the value before the change and the one
// after it. found reports whether text holds a separator; without one before is
// the whole text and after is empty, as [strings.Cut] answers.
//
// The separator is the longest arrow in text: a space, one or more dashes, ">"
// and a space. Among several arrows of that length it is the first that stands
// outside quotes and brackets, so "(doc -> 'a') -> (doc -> 'b')" is a change
// from one JSON expression to another, and the first of them where none does.
// CutChange returns the two values of every text [ChangeText] wrote. A text
// written some other way can have more than one reading, and CutChange then
// gives the one this rule selects.
func CutChange(text string) (before, after string, found bool) {
	arrows := longestArrows(text)
	if len(arrows) == 0 {
		return text, "", false
	}
	cut := arrows[0]
	if len(arrows) > 1 {
		cut = firstOutsideNesting(text, arrows)
	}
	return text[:cut.start], text[cut.end:], true
}

// arrowSpan is the place of one arrow in a text, its two spaces included.
type arrowSpan struct{ start, end int }

// longestArrows is the arrows of text with the most dashes, in the order they
// stand. Two of them can share the space between them.
func longestArrows(text string) []arrowSpan {
	var longest []arrowSpan
	for start := 0; ; {
		next := strings.Index(text[start:], " -")
		if next < 0 {
			return longest
		}
		start += next
		head := start + 1
		for head < len(text) && text[head] == '-' {
			head++
		}
		if !strings.HasPrefix(text[head:], "> ") {
			start = head
			continue
		}
		arrow := arrowSpan{start: start, end: head + len("> ")}
		switch held := len(longest); {
		case held == 0 || arrow.end-arrow.start > longest[0].end-longest[0].start:
			longest = []arrowSpan{arrow}
		case arrow.end-arrow.start == longest[0].end-longest[0].start:
			longest = append(longest, arrow)
		}
		start = head + 1
	}
}

// firstOutsideNesting is the first of arrows that no quote or bracket of text
// holds, and the first of them all where each one is held.
func firstOutsideNesting(text string, arrows []arrowSpan) arrowSpan {
	next, depth := 0, 0
	var quote byte
	for i := 0; i < len(text) && next < len(arrows); i++ {
		if i == arrows[next].start {
			if depth == 0 && quote == 0 {
				return arrows[next]
			}
			next++
		}
		switch character := text[i]; {
		case quote != 0:
			if character == quote {
				quote = 0
			}
		case character == '\'' || character == '"' || character == '`':
			quote = character
		case character == '(' || character == '[' || character == '{':
			depth++
		case character == ')' || character == ']' || character == '}':
			depth--
		}
	}
	return arrows[0]
}
