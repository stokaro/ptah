package dbtest

import (
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/function"

	"ptah.run/migration/internal/dataset"
)

// randomSource draws the values of the `random::` functions from the stream of
// the column they are used in, so the same seed gives the same rows.
type randomSource struct{ stream *rand.Rand }

// maxRandomText is the longest string random::string draws, which is the longest
// text a generator writes.
const maxRandomText = 1000

// functions are the `random::` functions of a synthetic dataset.
func (r *randomSource) functions() map[string]function.Function {
	number := func(name string) function.Parameter { return function.Parameter{Name: name, Type: cty.Number} }
	text := func(name string) function.Parameter { return function.Parameter{Name: name, Type: cty.String} }
	draws := func(returns cty.Type, draw func(args []cty.Value) (cty.Value, error), parameters ...function.Parameter) function.Function {
		return function.New(&function.Spec{
			Params: parameters, Type: function.StaticReturnType(returns),
			Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) { return draw(args) },
		})
	}
	return map[string]function.Function{
		"random::int":    draws(cty.Number, r.integer, number("min"), number("max")),
		"random::float":  draws(cty.Number, r.float, number("min"), number("max")),
		"random::string": draws(cty.String, r.text, number("length")),
		"random::time":   draws(cty.String, r.time, text("from"), text("to")),
		"random::uuid": draws(cty.String, func([]cty.Value) (cty.Value, error) {
			return cty.StringVal(dataset.RandomUUID(r.stream)), nil
		}),
		"random::bool": draws(cty.Bool, func([]cty.Value) (cty.Value, error) {
			return cty.BoolVal(r.stream.IntN(2) == 1), nil
		}),
		"random::element": function.New(&function.Spec{
			Params: []function.Parameter{{Name: "list", Type: cty.DynamicPseudoType}},
			Type: func(args []cty.Value) (cty.Type, error) {
				if kind := args[0].Type(); !kind.IsTupleType() && !kind.IsListType() && !kind.IsSetType() {
					return cty.NilType, function.NewArgErrorf(0, "a list is required, got %s", kind.FriendlyName())
				}
				if args[0].IsKnown() && args[0].LengthInt() == 0 {
					return cty.NilType, function.NewArgErrorf(0, "the list is empty")
				}
				return cty.DynamicPseudoType, nil
			},
			Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
				elements := args[0].AsValueSlice()
				return elements[r.stream.IntN(len(elements))], nil
			},
		}),
	}
}

// integer draws a whole number between two bounds, both included.
func (r *randomSource) integer(args []cty.Value) (cty.Value, error) {
	bounds := make([]int64, 0, len(args))
	for index, arg := range args {
		whole, accuracy := arg.AsBigFloat().Int64()
		if !arg.AsBigFloat().IsInt() || accuracy != 0 {
			return cty.NilVal, function.NewArgErrorf(index, "a whole number is required")
		}
		bounds = append(bounds, whole)
	}
	span := bounds[1] - bounds[0] + 1
	if bounds[1] < bounds[0] || span <= 0 {
		return cty.NilVal, fmt.Errorf("min must not be above max, and the range must fit 64 bits")
	}
	return cty.NumberIntVal(bounds[0] + r.stream.Int64N(span)), nil
}

// float draws a number from min, included, to max, excluded.
func (r *randomSource) float(args []cty.Value) (cty.Value, error) {
	low, _ := args[0].AsBigFloat().Float64()
	high, _ := args[1].AsBigFloat().Float64()
	if high < low {
		return cty.NilVal, fmt.Errorf("min must not be above max")
	}
	return cty.NumberFloatVal(low + r.stream.Float64()*(high-low)), nil
}

// text draws a string of letters and digits.
func (r *randomSource) text(args []cty.Value) (cty.Value, error) {
	length, accuracy := args[0].AsBigFloat().Int64()
	if accuracy != 0 || length < 0 || length > maxRandomText {
		return cty.NilVal, function.NewArgErrorf(0, "a whole number from 0 to %d is required", maxRandomText)
	}
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	drawn := make([]byte, length)
	for i := range drawn {
		drawn[i] = alphabet[r.stream.IntN(len(alphabet))]
	}
	return cty.StringVal(string(drawn)), nil
}

// time draws an instant between two others, both included, to the second.
func (r *randomSource) time(args []cty.Value) (cty.Value, error) {
	bounds := make([]int64, 0, len(args))
	for index, arg := range args {
		at, err := randomTimeBound(arg.AsString())
		if err != nil {
			return cty.NilVal, function.NewArgError(index, err)
		}
		bounds = append(bounds, at.Unix())
	}
	if bounds[1] < bounds[0] {
		return cty.NilVal, fmt.Errorf("from must not be after to")
	}
	drawn := time.Unix(bounds[0]+r.stream.Int64N(bounds[1]-bounds[0]+1), 0)
	return cty.StringVal(drawn.UTC().Format(time.DateTime)), nil
}

func randomTimeBound(text string) (time.Time, error) {
	for _, layout := range []string{time.DateOnly, time.DateTime, time.RFC3339} {
		if at, err := time.Parse(layout, text); err == nil {
			return at, nil
		}
	}
	return time.Time{}, fmt.Errorf("want a date, a date and time, or an RFC 3339 time, got %q", text)
}
