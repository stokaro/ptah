package dataset

import (
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"
)

// columnStream is the random stream of one generated column, with the
// source it draws from, whose state a caller can save to draw the same values
// again. It depends on the seed, the table and the column alone, so adding a
// column to a manifest leaves the values of the others as they were.
func columnStream(seed int64, table, column string) (*rand.Rand, *rand.PCG) {
	name := binary.AppendVarint(nil, seed)
	name = append(name, table...)
	name = append(name, 0)
	name = append(name, column...)
	first, second := fnv.New64a(), fnv.New64()
	first.Write(name)
	second.Write(name)
	source := rand.NewPCG(first.Sum64(), second.Sum64())
	// #nosec G404 -- a seeded stream is the point: the same manifest generates the same rows, and no value here is a secret.
	return rand.New(source), source
}

// zipfWeights returns the cumulative weights of the ranks 0 to n-1 of a zipf
// distribution with skew s, where rank k weighs 1/(k+1)^s. A draw is the
// first rank whose cumulative weight reaches a uniform point below the total.
func zipfWeights(n int, s float64) []float64 {
	cumulative := make([]float64, n)
	total := 0.0
	for k := range n {
		total += math.Pow(float64(k+1), -s)
		cumulative[k] = total
	}
	return cumulative
}

// generatedColumn writes one column of a generated table: value writes row i,
// drawing from stream, and is nil for a reference column, which the load
// fills.
type generatedColumn struct {
	name     string
	stream   *rand.Rand
	nullRate float64
	value    func(int) (string, error)
	// write fills the column from the columns it reads, and column is its
	// shape.
	write  func(GeneratedRow) (sql.NullString, error)
	reads  []string
	column Column
}

// generate builds the rows of a generated table, except reference values.
// Each column draws from its own stream in row order, so a column's values do
// not depend on the columns beside it.
func (t *plannedTable) generate(seed int64) error {
	spec := t.source.spec.Generate
	t.record = TableRecord{Table: t.shape.Name, Source: "generate", RowsRead: spec.Rows}
	order, err := evaluationOrder(spec.Columns)
	if err != nil {
		return err
	}
	generators := make([]generatedColumn, 0, len(spec.Columns))
	for index, columnSpec := range spec.Columns {
		t.columns = append(t.columns, columnSpec.Column)
		column, _ := t.column(columnSpec.Column)
		stream, source := columnStream(seed, t.shape.Name, columnSpec.Column)
		if columnSpec.Reference != nil {
			foreign := slices.IndexFunc(t.shape.ForeignKeys, func(key ForeignKey) bool {
				return len(key.Columns) == 1 && key.Columns[0] == columnSpec.Column
			})
			t.references = append(t.references, plannedReference{
				index: index, column: columnSpec.Column,
				parent: t.shape.ForeignKeys[foreign].Parent, target: t.shape.ForeignKeys[foreign].ParentColumns[0],
				spec: *columnSpec.Reference, nullRate: columnSpec.NullRate, source: source, rng: stream,
			})
			generators = append(generators, generatedColumn{})
			continue
		}
		if columnSpec.expression != nil {
			generators = append(generators, generatedColumn{
				name: columnSpec.Column, stream: stream, column: column,
				write: columnSpec.expression.Writer(), reads: columnSpec.expression.Reads,
			})
			continue
		}
		value, err := valueGenerator(columnSpec, column, stream)
		if err != nil {
			return fmt.Errorf("column %s: %w", columnSpec.Column, err)
		}
		generators = append(generators, generatedColumn{
			name: columnSpec.Column, stream: stream, nullRate: columnSpec.NullRate, value: value, column: column,
		})
	}
	t.rows = make([]row, 0, spec.Rows)
	values := make([]sql.NullString, len(generators))
	for i := range spec.Rows {
		for _, index := range order {
			generator := generators[index]
			values[index] = sql.NullString{}
			if generator.write != nil {
				value, err := generator.evaluate(i, generators, values)
				if err != nil {
					return fmt.Errorf("column %s: generated row %d: %w", generator.name, i+1, err)
				}
				values[index] = value
				continue
			}
			if generator.value == nil || generator.nullRate > 0 && generator.stream.Float64() < generator.nullRate {
				continue
			}
			value, err := generator.value(i)
			if err != nil {
				return fmt.Errorf("column %s: generated row %d: %w", generator.name, i+1, err)
			}
			values[index] = sql.NullString{String: value, Valid: true}
		}
		t.rows = append(t.rows, packRow(values))
	}
	return nil
}

// evaluate writes the column of row i from the columns its expression reads,
// which the evaluation order has filled.
func (g generatedColumn) evaluate(i int, generators []generatedColumn, values []sql.NullString) (sql.NullString, error) {
	row := GeneratedRow{Index: i, Column: g.column, Random: g.stream, Values: make(map[string]RowValue, len(g.reads))}
	for _, name := range g.reads {
		index := slices.IndexFunc(generators, func(other generatedColumn) bool { return other.name == name })
		row.Values[name] = RowValue{Column: generators[index].column, Value: values[index]}
	}
	return g.write(row)
}

// valueGenerator returns the function that writes row i of a column, or
// refuses a drawn value the column's kind does not hold.
func valueGenerator(spec columnSpec, column Column, stream *rand.Rand) (func(int) (string, error), error) {
	switch {
	case spec.Sequence != nil:
		start, step := spec.Sequence.bounds()
		return func(i int) (string, error) {
			return spec.Sequence.Prefix + strconv.FormatInt(start+int64(i)*step, 10), nil
		}, nil
	case spec.Uniform != nil:
		low, high, err := uniformBounds(spec.Uniform, column.Kind)
		if err != nil {
			return nil, err
		}
		return func(int) (string, error) { return uniformValue(stream, low, high, column), nil }, nil
	case spec.Normal != nil:
		return func(int) (string, error) {
			return normalValue(spec.Normal.Mean+spec.Normal.Stddev*stream.NormFloat64(), column)
		}, nil
	case spec.Choice != nil:
		return func(int) (string, error) { return spec.Choice.pick(stream), nil }, nil
	case spec.Text != nil:
		const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
		return func(int) (string, error) {
			text := make([]byte, spec.Text.Length)
			for i := range text {
				text[i] = alphabet[stream.IntN(len(alphabet))]
			}
			return string(text), nil
		}, nil
	default:
		return func(int) (string, error) { return uuidValue(stream), nil }, nil
	}
}

// normalValue writes a value drawn from a normal distribution. It refuses one
// past the range of the column's kind: Go leaves the conversion of such a
// float64 to an int64 to the implementation, and formats one past the range of
// the column's float type as an infinity.
func normalValue(value float64, column Column) (string, error) {
	if column.Kind == KindInteger {
		// 2^63 is a float64 and the largest int64 is not, so the upper bound is
		// open.
		rounded := math.Round(value)
		if !(rounded >= math.MinInt64 && rounded < -math.MinInt64) {
			return "", refusef("normal drew a value outside the range of a 64-bit integer")
		}
		return strconv.FormatInt(int64(rounded), 10), nil
	}
	text := formatNumeric(value, column)
	if strings.HasSuffix(text, "Inf") {
		return "", refusef("normal drew a value outside the range of a floating-point number")
	}
	return text, nil
}

// exactDigits is how many significant digits [FormatNumber] keeps of a number that
// was computed with more precision than a machine number. The 512 bits of a number
// in an HCL file hold 154, and the last of them carry the error of reading a
// decimal fraction as a binary one.
const exactDigits = 150

// maxExponent bounds the numbers [FormatNumber] rounds itself. It is far above
// what a numeric column with a precision holds, and the server refuses the rest.
const maxExponent = 1 << 13

// FormatNumber writes a number the way a numeric column stores it. Its digits are
// those of the number, and not of the nearest float64. A column that sets a scale
// gets the value rounded to it as the server rounds, halves away from zero, and a
// floating-point column gets the nearest number of its type.
func FormatNumber(value *big.Float, column Column) string {
	if nearest, ok := nearestFloat(value, column); ok {
		return nearest
	}
	digits := exactDigits
	if value.Prec() <= 64 && !value.IsInt() {
		// A drawn number. Its shortest form names it, and its exact one spells
		// out the binary fraction.
		digits = -1
	}
	text := value.Text('g', digits)
	if exponent := value.MantExp(nil); !column.Bounded || value.IsInf() || exponent > maxExponent || exponent < -maxExponent {
		return text
	}
	exact, ok := new(big.Rat).SetString(text)
	if !ok {
		return text
	}
	if column.Scale >= 0 {
		return exact.FloatString(column.Scale)
	}
	// A negative scale counts the digits before the decimal point that are zero.
	unit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(-column.Scale)), nil)
	return exact.Quo(exact, new(big.Rat).SetInt(unit)).FloatString(0) + strings.Repeat("0", -column.Scale)
}

// nearestFloat writes the number of a floating-point column nearest to value. It
// reports false for another column, and for a value outside the range of the type,
// which would become infinity or zero. That one goes to the server as it is, and the
// server refuses it.
func nearestFloat(value *big.Float, column Column) (string, bool) {
	var nearest float64
	bits := 64
	switch {
	case column.Float32:
		single, _ := value.Float32()
		nearest, bits = float64(single), 32
	case column.Float64:
		nearest, _ = value.Float64()
	default:
		return "", false
	}
	outside := math.IsInf(nearest, 0) != value.IsInf() || nearest == 0 && value.Sign() != 0
	return strconv.FormatFloat(nearest, 'g', -1, bits), !outside
}

// RandomUUID is a version 4 UUID drawn from stream.
func RandomUUID(stream *rand.Rand) string { return uuidValue(stream) }

// formatNumeric writes a generated number as the column stores it: with the
// scale of a numeric column that sets one, so the server has nothing to
// round, and in the shortest exact form otherwise.
func formatNumeric(value float64, column Column) string {
	switch {
	case column.Float32:
		return strconv.FormatFloat(value, 'g', -1, 32)
	case !column.Bounded:
		return strconv.FormatFloat(value, 'g', -1, 64)
	case column.Scale >= 0:
		return strconv.FormatFloat(value, 'f', column.Scale, 64)
	default:
		unit := math.Pow10(-column.Scale)
		return strconv.FormatFloat(math.Round(value/unit)*unit, 'f', 0, 64)
	}
}

func (c *choiceSpec) pick(stream *rand.Rand) string {
	if c.Weights == nil {
		return c.Values[stream.IntN(len(c.Values))]
	}
	total := 0.0
	for _, weight := range c.Weights {
		total += weight
	}
	target := stream.Float64() * total
	for i, weight := range c.Weights {
		if target < weight {
			return c.Values[i]
		}
		target -= weight
	}
	return c.Values[len(c.Values)-1]
}

// uuidValue is a version 4 UUID drawn from the column's stream.
func uuidValue(stream *rand.Rand) string {
	var raw [16]byte
	binary.BigEndian.PutUint64(raw[:8], stream.Uint64())
	binary.BigEndian.PutUint64(raw[8:], stream.Uint64())
	raw[6] = raw[6]&0x0f | 0x40
	raw[8] = raw[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", raw[0:4], raw[4:6], raw[6:8], raw[8:10], raw[10:])
}

// The layouts a uniform date or timestamp range accepts and writes.
const (
	dateLayout      = time.DateOnly
	timestampLayout = "2006-01-02T15:04:05Z"
)

// maxExact is 2^53, the largest magnitude below which a float64 holds every
// integer. A uniform bound or span beyond it would be drawn from a coarser
// grid than the one the author wrote.
const maxExact = 1 << 53

var errInexact = errors.New("beyond the exact range of a float64")

// uniformBounds parses a uniform range for a column kind into two numbers: the
// bounds themselves, days for a date, seconds for a timestamp.
func uniformBounds(spec *uniformSpec, kind Kind) (low, high float64, err error) {
	parse := func(text string) (float64, error) {
		switch kind {
		case KindInteger:
			value, err := strconv.ParseInt(text, 10, 64)
			if err == nil && (value > maxExact || value < -maxExact) {
				return 0, errInexact
			}
			return float64(value), err
		case KindDate:
			value, err := time.Parse(dateLayout, text)
			return float64(value.Unix() / 86400), err
		case KindTimestamp:
			value, err := time.Parse(time.RFC3339, text)
			if err != nil {
				value, err = time.Parse(dateLayout, text)
			}
			return float64(value.Unix()), err
		default:
			value, err := strconv.ParseFloat(text, 64)
			if err == nil && !(math.Abs(value) <= maxExact) {
				return 0, errInexact
			}
			return value, err
		}
	}
	low, lowErr := parse(spec.Min)
	high, highErr := parse(spec.Max)
	switch {
	case errors.Is(lowErr, errInexact) || errors.Is(highErr, errInexact):
		return 0, 0, refusef("uniform.min and uniform.max must lie between -2^53 and 2^53, where a float64 holds every integer")
	case lowErr != nil || highErr != nil:
		return 0, 0, refusef("uniform.min and uniform.max must both be %s values", kind)
	case low > high:
		return 0, 0, refusef("uniform.min is above uniform.max")
	case kind != KindNumeric && high-low >= maxExact:
		return 0, 0, refusef("uniform.min and uniform.max span 2^53 or more values")
	}
	return low, high, nil
}

func uniformValue(stream *rand.Rand, low, high float64, column Column) string {
	switch column.Kind {
	case KindInteger:
		return strconv.FormatInt(int64(low)+stream.Int64N(int64(high-low)+1), 10)
	case KindDate:
		day := int64(low) + stream.Int64N(int64(high-low)+1)
		return time.Unix(day*86400, 0).UTC().Format(dateLayout)
	case KindTimestamp:
		second := int64(low) + stream.Int64N(int64(high-low)+1)
		return time.Unix(second, 0).UTC().Format(timestampLayout)
	default:
		return formatNumeric(low+stream.Float64()*(high-low), column)
	}
}
