package embedprovider

import (
	"bytes"
	"html"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

// inputMark stands in a message for the text of a row.
const inputMark = "[input]"

// fragment is the shortest part of an input that [withoutInputs] takes out of a
// message, in bytes of its letters and digits. That is two or three words of
// English, and a word of a script whose letters take more bytes. Anything shorter
// is a word that the provider can have written itself.
const fragment = 12

// maxEscapes bounds how many times over a message is read for escapes. Each proxy
// and each log on the way adds one.
const maxEscapes = 8

// withoutInputs replaces the text of inputs in message, which a provider quotes
// when it refuses them. An input is a row of the source table, and the message goes
// to standard error, to the run and to its audit trail, which more people read than
// the table.
//
// A provider can cut the input short, escape it or break its lines, so the two are
// compared by their letters and digits alone, in any case, and every common part of
// a fragment or more goes. An input shorter than that goes where it stands as a word
// of its own. The message is compared as it stands and with each layer of escapes
// taken off. Each input is read once, because a batch holds many megabytes of them.
func withoutInputs(message string, inputs []string) string {
	echo := newEcho(message)
	var input []byte
	for _, text := range inputs {
		input = appendFolded(input[:0], text)
		echo.cover(input)
	}
	return echo.masked()
}

// compared reports whether a character counts when a message is compared with an
// input. Spaces and punctuation do not, because an echo changes them.
func compared(char rune) bool {
	return unicode.IsLetter(char) || unicode.IsNumber(char) || unicode.IsMark(char) ||
		char >= utf8.RuneSelf && char != utf8.RuneError && unicode.IsSymbol(char)
}

// appendFolded appends the characters of text that are compared, in lower case.
func appendFolded(to []byte, text string) []byte {
	for at := 0; at < len(text); {
		if char := text[at]; char < utf8.RuneSelf {
			switch {
			case 'a' <= char && char <= 'z' || '0' <= char && char <= '9':
				to = append(to, char)
			case 'A' <= char && char <= 'Z':
				to = append(to, char-'A'+'a')
			}
			at++
			continue
		}
		char, size := utf8.DecodeRuneInString(text[at:])
		if compared(char) {
			to = utf8.AppendRune(to, unicode.ToLower(char))
		}
		at += size
	}
	return to
}

// character is one character of a message, and the bytes that spell it.
type character struct {
	char       rune
	start, end int
}

// unescaped takes one layer of escapes off a text: the escapes of a JSON document or
// a string literal, such as \n and \u00e9, and the entities of an HTML page, such as
// &quot;. It reports whether there was one.
func unescaped(text []character) ([]character, bool) {
	plain := make([]character, 0, len(text))
	for at := 0; at < len(text); {
		char, size := text[at].char, 1
		switch char {
		case '\\':
			char, size = unescape(text[at:])
		case '&':
			char, size = entity(text[at:])
		}
		plain = append(plain, character{char: char, start: text[at].start, end: text[at+size-1].end})
		at += size
	}
	return plain, len(plain) < len(text)
}

// unescape reads the character that a backslash begins, and how many characters
// spell it. A backslash that begins no escape stands for itself.
func unescape(text []character) (rune, int) {
	if len(text) < 2 {
		return '\\', 1
	}
	switch text[1].char {
	case '\\', '/', '"', '\'':
		return text[1].char, 2
	case 'a', 'b', 'f', 'n', 'r', 't', 'v', '0':
		return ' ', 2
	}
	char, size := hexadecimal(text)
	if size == 0 {
		return '\\', 1
	}
	if low, lowSize := hexadecimal(text[size:]); utf16.IsSurrogate(char) && lowSize > 0 {
		if pair := utf16.DecodeRune(char, low); pair != utf8.RuneError {
			return pair, size + lowSize
		}
	}
	return char, size
}

// hexadecimal reads \x41, \u0041 or \U00000041, and returns no size for another text.
func hexadecimal(text []character) (char rune, size int) {
	if len(text) < 2 || text[0].char != '\\' {
		return 0, 0
	}
	size = 2 + map[rune]int{'x': 2, 'u': 4, 'U': 8}[text[1].char]
	if size == 2 || len(text) < size {
		return 0, 0
	}
	code, err := strconv.ParseUint(spelled(text[2:size]), 16, 32)
	if err != nil || code > unicode.MaxRune {
		return 0, 0
	}
	return rune(code), size
}

// entity reads the character that an HTML entity stands for, and how many characters
// spell it. An ampersand that begins no entity stands for itself.
func entity(text []character) (rune, int) {
	// Only the name of one entity goes to the html package, which would also read
	// another one further on.
	end := 1 + slices.IndexFunc(text[1:], func(c character) bool {
		return c.char != '#' && (c.char >= utf8.RuneSelf || !unicode.IsLetter(c.char) && !unicode.IsDigit(c.char))
	})
	if end == 0 || text[end].char != ';' {
		return '&', 1
	}
	name := spelled(text[:end+1])
	plain := html.UnescapeString(name)
	if plain == name || strings.HasSuffix(plain, ";") {
		return '&', 1
	}
	char, _ := utf8.DecodeRuneInString(plain)
	return char, end + 1
}

func spelled(text []character) string {
	var out strings.Builder
	for _, c := range text {
		out.WriteRune(c.char)
	}
	return out.String()
}

// echo is a message that may quote an input.
type echo struct {
	message string
	// covered marks the bytes of the message that belong to an input.
	covered []bool
	layers  []layer
	// windows finds every part of a layer that is one fragment long.
	windows map[string][]place
}

// layer is the message without some of its escapes, reduced to what is compared.
type layer struct {
	text []byte
	// start and end are the bytes of the message that each byte of text stands
	// for. Two characters that touch in the message share a bound.
	start, end []int
}

// place is a position in the text of a layer.
type place struct{ layer, at int }

func newEcho(message string) *echo {
	e := &echo{message: message, covered: make([]bool, len(message)), windows: make(map[string][]place)}
	text := make([]character, 0, len(message))
	for at := 0; at < len(message); {
		char, size := utf8.DecodeRuneInString(message[at:])
		text = append(text, character{char: char, start: at, end: at + size})
		at += size
	}
	for more := true; more && len(e.layers) < maxEscapes; text, more = unescaped(text) {
		e.add(text)
	}
	return e
}

func (e *echo) add(text []character) {
	var l layer
	for _, c := range text {
		if !compared(c.char) {
			continue
		}
		l.text = utf8.AppendRune(l.text, unicode.ToLower(c.char))
		for len(l.start) < len(l.text) {
			l.start, l.end = append(l.start, c.start), append(l.end, c.end)
		}
	}
	for at := 0; at+fragment <= len(l.text); at++ {
		window := string(l.text[at : at+fragment])
		e.windows[window] = append(e.windows[window], place{layer: len(e.layers), at: at})
	}
	e.layers = append(e.layers, l)
}

// cover marks every part of the message that spells a part of a folded input.
func (e *echo) cover(input []byte) {
	if len(input) < fragment {
		for _, l := range e.layers {
			e.coverWord(l, input)
		}
		return
	}
	for at := 0; at+fragment <= len(input); at++ {
		places, quoted := e.windows[string(input[at:at+fragment])]
		if !quoted {
			continue
		}
		for _, found := range places {
			e.mark(e.layers[found.layer], found.at, found.at+fragment)
		}
		delete(e.windows, string(input[at:at+fragment]))
	}
}

// coverWord marks a whole short input where no letter or digit touches it.
func (e *echo) coverWord(l layer, word []byte) {
	if len(word) == 0 {
		return
	}
	for from := 0; ; {
		at := bytes.Index(l.text[from:], word)
		if at < 0 {
			return
		}
		at += from
		from = at + 1
		end := at + len(word)
		touched := at > 0 && l.start[at] == l.end[at-1] || end < len(l.text) && l.start[end] == l.end[end-1]
		if !touched {
			e.mark(l, at, end)
		}
	}
}

// mark covers the characters that the bytes from..to of a layer stand for.
func (e *echo) mark(l layer, from, to int) {
	for at := from; at < to; at++ {
		e.coverBytes(l.start[at], l.end[at])
	}
}

func (e *echo) coverBytes(from, to int) {
	for index := from; index < to; index++ {
		e.covered[index] = true
	}
}

// masked is the message with one mark for each part that is covered. What stands
// between two covered characters of a layer, such as an escaped line break, belongs
// to the same quote.
func (e *echo) masked() string {
	for _, l := range e.layers {
		for at := 1; at < len(l.text); at++ {
			if e.covered[l.start[at-1]] && e.covered[l.start[at]] {
				e.coverBytes(l.end[at-1], l.start[at])
			}
		}
	}
	var out strings.Builder
	for at := range len(e.message) {
		switch {
		case !e.covered[at]:
			out.WriteByte(e.message[at])
		case at == 0 || !e.covered[at-1]:
			out.WriteString(inputMark)
		}
	}
	return out.String()
}
