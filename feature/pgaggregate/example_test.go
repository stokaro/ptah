package pgaggregate_test

import (
	"fmt"

	"ptah.run/feature/pgaggregate"
)

// ExampleRef shows the identity of an aggregate. The argument types tell two
// aggregates of one name apart, in the spelling the catalog prints, and an
// argument's name is no part of the identity.
func ExampleRef() {
	for _, arguments := range []string{"x float8", "numeric, int", ""} {
		fmt.Println(pgaggregate.Name(pgaggregate.Ref("stats", "spread", arguments)))
	}

	// Output:
	// stats.spread(double precision)
	// stats.spread(numeric, integer)
	// stats.spread(*)
}

// ExampleParseArguments reads the argument list of an ordered-set aggregate:
// its direct arguments stand before ORDER BY and the aggregated ones after it.
func ExampleParseArguments() {
	list := pgaggregate.ParseArguments("fraction float8 ORDER BY VARIADIC anyarray")

	fmt.Println(list.Ordered)
	for _, argument := range list.Direct {
		fmt.Printf("direct %s %s\n", argument.Name, argument.Type)
	}
	for _, argument := range list.Aggregated {
		fmt.Printf("aggregated %s variadic=%t\n", argument.Type, argument.Variadic)
	}

	// Output:
	// true
	// direct fraction float8
	// aggregated anyarray variadic=true
}
