package chprofile

import (
	"math/big"
	"slices"
	"strings"

	"ptah.run/internal/chddl"
)

// isLiteral reports one literal token: a number with an optional sign, a
// string in quotes, or true or false.
func isLiteral(text string) bool {
	reader := chddl.Read("settings profile", text)
	if reader.Invalid() != nil {
		return false
	}
	_, err := reader.Literal()
	return err == nil && reader.Done()
}

// sameLiteral reports whether the server stores one value for both literals of
// a setting. It writes a number in its own form, 7. for 7.0, a size with its
// suffix as the number of bytes, false as 0 where the setting is a number and 0
// as false where it is a flag, and takes a number in quotes for the number.
func sameLiteral(a, b string) bool {
	if a == b {
		return true
	}
	if a == "" || b == "" {
		return false
	}
	x, y := content(a), content(b)
	if x == y {
		return true
	}
	left, leftNumber := number(x)
	right, rightNumber := number(y)
	return leftNumber && rightNumber && left.Cmp(right) == 0
}

// sameValue is [sameLiteral] for the value of a setting. A setting that
// declares 'auto' gets a number the server chooses when it stores the profile,
// such as the count of its processors, so a declared 'auto' is the same as any
// number it holds.
func sameValue(declared, held string) bool {
	if sameLiteral(declared, held) {
		return true
	}
	_, numeric := number(content(held))
	return strings.EqualFold(content(declared), "auto") && numeric
}

// content is a literal without the quotes of a string.
func content(literal string) string {
	if text, quoted := chddl.Text(literal); quoted {
		return text
	}
	return literal
}

// sizeUnits are the suffixes the server reads a whole number with, in the
// spelling it takes them. An `i` after one makes it a power of 1024.
var sizeUnits = []string{"kK", "M", "G", "T"}

// number is the number text stands for.
func number(text string) (*big.Rat, bool) {
	switch strings.ToLower(text) {
	case "true":
		return big.NewRat(1, 1), true
	case "false":
		return new(big.Rat), true
	}
	digits, unit := text, big.NewRat(1, 1)
	if rest, binary := strings.CutSuffix(text, "i"); binary || text != "" {
		base := int64(1000)
		if binary {
			base = 1024
		}
		if power := slices.IndexFunc(sizeUnits, func(units string) bool {
			return rest != "" && strings.IndexByte(units, rest[len(rest)-1]) >= 0
		}); power >= 0 {
			digits = rest[:len(rest)-1]
			unit.SetInt(new(big.Int).Exp(big.NewInt(base), big.NewInt(int64(power+1)), nil))
		}
	}
	// A fraction such as 1/2 is a form of the library, not of the server.
	if digits == "" || strings.ContainsAny(digits, "/_") {
		return nil, false
	}
	value, ok := new(big.Rat).SetString(digits)
	if !ok {
		return nil, false
	}
	return value.Mul(value, unit), true
}
