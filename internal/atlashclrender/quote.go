package atlashclrender

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/hashicorp/hcl/v2/hclwrite"
	"github.com/zclconf/go-cty/cty"
	"golang.org/x/text/unicode/norm"
)

// quote writes value as an HCL string with the characters it has.
//
// A cty string is in Unicode NFC, so a name that is not would be written as
// another name, and applying the file would drop the object. Such a value is
// written character by character: what NFC changes has no meaning in HCL
// syntax and stands for itself in a quoted string. A byte that is no UTF-8 is
// written as it is, for [renderer.unicodeText] to find.
func quote(value string) string {
	if utf8.ValidString(value) && norm.NFC.IsNormalString(value) {
		return string(hclwrite.TokensForValue(cty.StringVal(value)).Bytes())
	}
	var quoted strings.Builder
	quoted.WriteByte('"')
	for value != "" {
		end := strings.IndexFunc(value, func(char rune) bool { return char >= utf8.RuneSelf })
		if end < 0 {
			end = len(value)
		}
		if end > 0 {
			quoted.WriteString(strings.TrimSuffix(strings.TrimPrefix(quote(value[:end]), `"`), `"`))
			value = value[end:]
			continue
		}
		char, size := utf8.DecodeRuneInString(value)
		if unicode.IsPrint(char) {
			quoted.WriteString(value[:size])
		} else {
			fmt.Fprintf(&quoted, `\U%08x`, char)
		}
		value = value[size:]
	}
	quoted.WriteByte('"')
	return quoted.String()
}

// unicodeText returns document as the UTF-8 text an HCL file has to be. A
// database may hold a name or a value in other bytes. A block whose name is
// such text is refused, because a file that names another object asks for the
// real one to be dropped. In an attribute the bytes are replaced, and a
// diagnostic names the block.
func (r *renderer) unicodeText(document string) (string, error) {
	if utf8.ValidString(document) {
		return document, nil
	}
	lines := strings.Split(document, "\n")
	var blocks []string
	for i, line := range lines {
		text := strings.TrimLeft(line, " ")
		header, opens := strings.CutSuffix(text, " {")
		if opens {
			depth := min((len(line)-len(text))/2, len(blocks))
			blocks = append(blocks[:depth], header)
		}
		if utf8.ValidString(line) {
			continue
		}
		path := strings.Join(blocks, " ")
		if opens {
			return "", fmt.Errorf("the name of %q is not UTF-8 text, which Atlas HCL cannot represent", path)
		}
		attribute, _, _ := strings.Cut(text, " =")
		r.warn(path, fmt.Sprintf("the value of %s is not UTF-8 text, which Atlas HCL cannot represent; "+
			"U+FFFD stands in place of the bytes that are not", attribute))
		lines[i] = strings.ToValidUTF8(line, string(utf8.RuneError))
	}
	return strings.Join(lines, "\n"), nil
}
