package chlambda_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chlambda"
)

func TestLambdaCatalogSpelling(t *testing.T) {
	c := qt.New(t)
	body, err := chlambda.FromCatalog("plus_one", " CREATE FUNCTION `plus_one` AS x -> (x + 1);")
	c.Assert(err, qt.IsNil)
	c.Assert(chlambda.Same("plus_one", "(x) -> x+1", body), qt.IsTrue)
	c.Assert(chlambda.Same("plus_one", "(x) -> x+2", body), qt.IsFalse)
	c.Assert(chlambda.Validate("concat_two", "(x, y) -> concat(x, ';', y)"), qt.IsNil)
}
func TestLambdaInvalidForms(t *testing.T) {
	for _, body := range []string{"SELECT 1", "(x) ->", "(x,x) -> x", "(x) -> x; SELECT 1", "x -> f(x)", "x -> (x + 1", "(a,) -> a"} {
		t.Run(body, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chlambda.Validate("f", body), qt.IsNotNil)
		})
	}
}
