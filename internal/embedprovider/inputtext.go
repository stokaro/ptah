package embedprovider

import (
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// inputMark stands in a message for the text of a row.
const inputMark = "[input]"

// fragment is the shortest part of an input that [withoutInputs] takes out of a
// message, in bytes of its letters and digits. That is two or three words of
// English, and a word of a script whose letters take more bytes. Anything shorter
// is a word that the provider can have written itself.
const fragment = 12

// withoutInputs replaces the text of inputs in message, which a provider quotes
// when it refuses them. An input is a row of the source table, and the message goes
// to standard error, to the run and to its audit trail, which more people read than
// the table.
//
// A provider can cut the input short, escape it or break its lines, so the two are
// compared by their letters and digits alone, in any case, and every common part of
// a fragment or more goes. An input shorter than that goes where it stands as a word
// of its own.
func withoutInputs(message string, inputs []string) string {
	covered := make([]bool, len(message))
	for _, echo := range []spelling{foldEscaped(message), fold(message)} {
		echo.cover(covered, inputs)
	}
	var out strings.Builder
	for at := range len(message) {
		switch {
		case !covered[at]:
			out.WriteByte(message[at])
		case at == 0 || !covered[at-1]:
			out.WriteString(inputMark)
		}
	}
	return out.String()
}

// spelling is a text reduced to what [withoutInputs] compares.
type spelling struct {
	text string
	// start and end are the bytes of the original that each byte of text stands
	// for. Two characters that touch in the original share a bound.
	start, end []int
}

// compared reports whether a character counts when a message is compared with an
// input. Spaces and punctuation do not, because an echo changes them.
func compared(char rune) bool {
	return unicode.IsLetter(char) || unicode.IsNumber(char) || unicode.IsMark(char) ||
		char >= utf8.RuneSelf && char != utf8.RuneError && unicode.IsSymbol(char)
}

// fold reduces a text as it stands.
func fold(text string) spelling { return reduce(text, utf8.DecodeRuneInString) }

// foldEscaped reduces a text that spells a character as a JSON document or a
// string literal does, such as \n or \u00e9.
func foldEscaped(text string) spelling { return reduce(text, unescape) }

func reduce(text string, next func(string) (rune, int)) spelling {
	var reduced spelling
	var out strings.Builder
	for at := 0; at < len(text); {
		char, size := next(text[at:])
		if compared(char) {
			before := out.Len()
			out.WriteRune(unicode.ToLower(char))
			for range out.Len() - before {
				reduced.start = append(reduced.start, at)
				reduced.end = append(reduced.end, at+size)
			}
		}
		at += size
	}
	reduced.text = out.String()
	return reduced
}

// unescape reads one character, and how many bytes spell it.
func unescape(text string) (char rune, size int) {
	if len(text) < 2 || text[0] != '\\' {
		return utf8.DecodeRuneInString(text)
	}
	digits := map[byte]int{'x': 2, 'u': 4, 'U': 8}[text[1]]
	if digits == 0 || len(text) < 2+digits {
		// An escape of one character is white space, a quote or a backslash, and
		// none of them counts.
		return ' ', 2
	}
	code, err := strconv.ParseUint(text[2:2+digits], 16, 32)
	if err != nil || code > unicode.MaxRune {
		return ' ', 2
	}
	return rune(code), 2 + digits
}

// cover marks the bytes of the original that spell a part of an input, with what
// stands between two characters of it.
func (s spelling) cover(covered []bool, inputs []string) {
	windows := make(map[string][]int)
	for at := 0; at+fragment <= len(s.text); at++ {
		windows[s.text[at:at+fragment]] = append(windows[s.text[at:at+fragment]], at)
	}
	for _, input := range inputs {
		text := fold(input).text
		if len(text) < fragment {
			s.coverWord(covered, text)
			continue
		}
		for at := 0; at+fragment <= len(text); at++ {
			window := text[at : at+fragment]
			for _, found := range windows[window] {
				s.mark(covered, found, found+fragment)
			}
			delete(windows, window)
		}
	}
	for at := 1; at < len(s.text); at++ {
		if covered[s.start[at-1]] && covered[s.start[at]] {
			for index := s.end[at-1]; index < s.start[at]; index++ {
				covered[index] = true
			}
		}
	}
}

// coverWord marks a whole short input where no letter or digit touches it.
func (s spelling) coverWord(covered []bool, word string) {
	if word == "" {
		return
	}
	for from := 0; ; {
		at := strings.Index(s.text[from:], word)
		if at < 0 {
			return
		}
		at += from
		from = at + 1
		end := at + len(word)
		touched := at > 0 && s.start[at] == s.end[at-1] || end < len(s.text) && s.start[end] == s.end[end-1]
		if !touched {
			s.mark(covered, at, end)
		}
	}
}

// mark covers the original characters that the bytes from..to of the text stand for.
func (s spelling) mark(covered []bool, from, to int) {
	for at := from; at < to; at++ {
		for index := s.start[at]; index < s.end[at]; index++ {
			covered[index] = true
		}
	}
}
