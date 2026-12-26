package descriptor

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// The placeholders a type in [Conversion.PortableTypes] may hold for the
// arguments the source wrote after the name.
const (
	// PortableTypeArguments stands for the arguments with their parentheses, as
	// the source wrote them, or for nothing where it wrote none.
	PortableTypeArguments = "{args}"
	// PortableTypeLength is PortableTypeArguments for a character type whose
	// length the engine takes as a number alone. Oracle's CHAR or BYTE after
	// the number is left out, and any other argument refuses the type.
	PortableTypeLength = "{length}"
	// PortableTypeRequiredArguments and PortableTypeRequiredLength stand for
	// the same where the engine accepts the type with arguments only. A source
	// that wrote none gets the type after [PortableTypeOtherwise], and is
	// refused where the value holds no second type.
	PortableTypeRequiredArguments = "{args!}"
	PortableTypeRequiredLength    = "{length!}"
	// PortableTypeFraction is PortableTypeArguments for the precision of a
	// fraction of a second. A precision above six digits is written as six.
	PortableTypeFraction = "{fraction}"
	// PortableTypeOtherwise separates a type that needs arguments from the one
	// for a source that wrote none, as in "raw{args!}|blob".
	PortableTypeOtherwise = "|"
)

// portableTypeNames is the vocabulary of [Conversion.PortableTypes].
var portableTypeNames = []string{
	"bigint", "int", "mediumint", "smallint", "tinyint", "unsigned",
	"decimal", "numeric", "currency", "smallmoney", "double", "float", "real",
	"boolean", "bit", "bit string",
	"char", "nchar", "varchar", "nvarchar",
	"text", "tinytext", "mediumtext", "clob", "nclob",
	"blob", "tinyblob", "mediumblob", "longblob", "binary", "varbinary",
	"date", "time", "timetz", "datetime", "datetime2", "smalldatetime", "timestamp", "timestamptz", "timestampltz",
	"uuid", "xml", "geometry", "geography",
	"unsigned integer",
}

// PortableTypeNames returns the names [Conversion.PortableTypes] may map, in a
// fixed order. Each is the name of a type that a migration tool offers for any
// database, with these exceptions. "bit string" is a bit type of more than one
// bit, and "timestampltz" a timestamp with local time zone. "unsigned" is the
// modifier of an integer type rather than a type. "unsigned integer" is the
// type an integer declared with that modifier gets on an engine without it, and
// has to hold every value of the widest one.
func PortableTypeNames() []string {
	return slices.Clone(portableTypeNames)
}

// validateConversion refuses a portable type under a name outside the
// vocabulary, which nothing would read, and one whose text is empty or holds a
// placeholder nothing replaces.
func (d Dialect) validateConversion() error {
	for _, name := range slices.Sorted(maps.Keys(d.Conversion.PortableTypes)) {
		if err := validatePortableType(name, d.Conversion.PortableTypes[name]); err != nil {
			return fmt.Errorf("%w: dialect %q: %w", ErrInvalidDescriptor, d.Name, err)
		}
	}
	return nil
}

func validatePortableType(name, written string) error {
	if !slices.Contains(portableTypeNames, name) {
		return fmt.Errorf("the portable type %q is not a name a migration tool offers", name)
	}
	if strings.TrimSpace(written) == "" {
		return fmt.Errorf("the portable type %q has no spelling; leave the name out to refuse it", name)
	}
	sized, otherwise, split := strings.Cut(written, PortableTypeOtherwise)
	if split && (!strings.Contains(sized, "!}") || strings.TrimSpace(otherwise) == "" || strings.ContainsAny(otherwise, "{}|")) {
		return fmt.Errorf("the portable type %q needs a type with required arguments before %q in %q, and a type with none after it",
			name, PortableTypeOtherwise, written)
	}
	rest := strings.NewReplacer(
		PortableTypeArguments, "", PortableTypeLength, "", PortableTypeFraction, "",
		PortableTypeRequiredArguments, "", PortableTypeRequiredLength, "",
	).Replace(sized)
	if strings.ContainsAny(rest, "{}") {
		return fmt.Errorf("the portable type %q holds an unknown placeholder in %q", name, written)
	}
	return nil
}
