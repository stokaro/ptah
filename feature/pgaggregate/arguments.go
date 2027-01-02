package pgaggregate

import (
	"strings"

	"ptah.run/internal/routineargs"
)

// Argument is one argument of an aggregate. Name is written as the statement
// takes it, in double quotes where it needs them, and is empty for an argument
// without one.
type Argument struct {
	Variadic bool
	Name     string
	Type     string
}

// StoredName is the name as the server stores it: without its quotes, or in
// lower case where it has none.
func (a Argument) StoredName() string { return argumentName(a.Name) }

// ArgumentList is the argument list of an aggregate. Ordered marks an
// ordered-set aggregate, whose Direct arguments stand before ORDER BY and
// whose Aggregated ones stand after it. Any other aggregate has Aggregated
// arguments alone.
type ArgumentList struct {
	Direct, Aggregated []Argument
	Ordered            bool
}

// ParseArguments reads an argument list, as [Definition.Arguments] holds it. The
// mode IN, which every argument has that states none, is left out.
func ParseArguments(arguments string) ArgumentList {
	before, after, ordered := splitOrderBy(arguments)
	return ArgumentList{Direct: parseArgumentList(before), Aggregated: parseArgumentList(after), Ordered: ordered}
}

func parseArgumentList(list string) []Argument {
	var arguments []Argument
	for _, text := range routineargs.Split(list) {
		argument := routineargs.ParseArgument(text)
		arguments = append(arguments, Argument{Variadic: argument.Mode == "variadic", Name: argument.Name, Type: argument.Type})
	}
	return arguments
}

// String writes the list as [ParseArguments] reads it.
func (l ArgumentList) String() string {
	if !l.Ordered {
		return formatArgumentList(l.Aggregated)
	}
	return strings.TrimSpace(formatArgumentList(l.Direct) + " ORDER BY " + formatArgumentList(l.Aggregated))
}

func formatArgumentList(arguments []Argument) string {
	written := make([]string, len(arguments))
	for i, argument := range arguments {
		parts := []string{argument.Type}
		if argument.Name != "" {
			parts = append([]string{argument.Name}, parts...)
		}
		if argument.Variadic {
			parts = append([]string{"VARIADIC"}, parts...)
		}
		written[i] = strings.Join(parts, " ")
	}
	return strings.Join(written, ", ")
}
