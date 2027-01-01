package descriptor

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Rounding states how a plan asks a table whether a column type change that
// changes a value without an error would change a value the column holds: a
// decimal given a lower scale or put under an integer, a temporal column given
// a lower fractional-second precision, a number put under a floating-point type
// that keeps fewer significant digits, a floating-point number put under a
// decimal or an integer, a timestamp put under a date, and an array of any of
// these. Most servers convert such a column without an error,
// storing each value rounded or cut to what the new type keeps, so the plan
// reads the rows first and refuses the change while a value would change.
//
// Each template is a condition on one row of the table, true where converting
// the value to the declared type changes it and false or NULL where it does
// not. The condition converts with the server's own CAST, which rounds or cuts
// as the server's ALTER does, so the count holds for any step the new type
// keeps. A CAST that overflows raises the error the ALTER would raise. A
// temporal condition compares the value and its conversion in the declared
// type's own domain ({domain}). A conversion that removes a time zone or an
// offset is counted on every non-NULL value instead, since no comparison of
// clock times can say what the offset was. The zero value states no
// condition: the change is planned without reading the rows, as it is for an
// engine that refuses the conversion itself.
type Rounding struct {
	// Decimal is the condition for a decimal under a decimal or an integer,
	// such as `{column} <> CAST({column} AS {type})`.
	Decimal string `json:"decimal,omitempty"`
	// Temporal is the condition for a temporal type under one of the same
	// kind, such as `CAST({column} AS {domain}) IS DISTINCT FROM CAST({column}
	// AS {type})`.
	Temporal string `json:"temporal,omitempty"`
	// RoundTrip is the condition for a change whose loss shows when the
	// converted value is read back in the type the column holds ({held}): a
	// decimal, an integer or a floating-point number under a floating-point
	// type that keeps fewer significant digits, a floating-point number under a
	// decimal or an integer, and a timestamp under a date.
	// Where Arrays is set, an array of any type a change converts is read
	// with it too, element by element. Such as `{column} <> CAST(CAST({column}
	// AS {type}) AS {held})`.
	RoundTrip string `json:"round_trip,omitempty"`
	// TimeAndNumber is the condition for a temporal or interval type under a
	// number, or a number under a temporal type, on an engine that converts
	// one ([Comparison.ConvertsTimeToNumber], [Comparison.ConvertsNumberToTime]),
	// where RoundTrip cannot read such a change: it has the placeholders
	// RoundTrip has. Empty reads the change with RoundTrip. MySQL states one
	// because its CAST of a number to a DATETIME it cannot form is NULL, which
	// `<>` leaves uncounted: `NOT ({column} <=> CAST(CAST({column} AS {type}) AS
	// {held}))`.
	TimeAndNumber string `json:"time_and_number,omitempty"`
	// Arrays is the condition that an array value holds an element that is
	// not NULL, such as `cardinality(array_remove({column}, NULL)) > 0`, on an
	// engine whose array columns a plan reads. A change of an array whose
	// elements lose a time zone or an offset counts each row where it holds,
	// and every other change of an array is read with RoundTrip. Empty: no
	// change of an array is read, and a run refuses one unless the request
	// to round was made.
	Arrays string `json:"arrays,omitempty"`
	// CodePage is the condition for a national character type under one that
	// holds the characters of a code page ([Comparison.CodePageText]), with
	// the placeholders {column}, {type} and {collation}, and {held} where the
	// condition needs it. It compares bytes rather than text: a collation that ignores case or accents reads a replaced character as
	// the one it replaced. The conversion has to run in the collation the
	// column takes after the change, not the one it holds: on SQL Server an
	// ALTER COLUMN without COLLATE takes the database's default. Such as
	// `CAST(RTRIM(CAST({column} AS nvarchar(max))) AS varbinary(max)) <>
	// CAST(RTRIM(CAST(CAST(CAST({column} AS nvarchar(max)) COLLATE
	// {collation} AS {type}) AS nvarchar(max))) AS varbinary(max))`.
	CodePage string `json:"code_page,omitempty"`
	// CastTypes maps a type name, in lowercase, to the spelling the server's
	// CAST takes for the type, where it does not take the name a statement
	// declares: MySQL casts to SIGNED rather than to INT. {args} in the
	// spelling stands for what the declared type's parentheses hold, with
	// them; a spelling without it drops them. Whatever follows the name or
	// its parentheses is dropped with a mapped name, and a name not listed is
	// written as declared.
	CastTypes map[string]string `json:"cast_types,omitempty"`
	// Domains maps a type name, in lowercase, to the type a value and its
	// conversion are compared in: {domain} for the declared type of a
	// temporal condition, and {held} for the type the column holds in
	// RoundTrip. A name not listed compares in the type with its parentheses
	// taken out, `timestamp` for `timestamp(0)` and `timestamp with time zone`
	// for `timestamp(0) with time zone`. A spelling replaces what follows the
	// name too, so `interval` stands for `interval hour`, and {args} in it
	// stands for what the type's parentheses hold, with them. An array
	// compares in the array of its element's domain.
	Domains map[string]string `json:"domains,omitempty"`
	// Wrappers lists, in lowercase, the names of types that hold one other
	// type's values unchanged, such as ClickHouse's Nullable and
	// LowCardinality. A wrapped type compares in the domain of the type it
	// wraps: Nullable(Decimal(20, 10)) in Decimal(20, 10). A wrapper not listed
	// is read as any other name, and its domain loses the type it wraps.
	Wrappers []string `json:"wrappers,omitempty"`
	// Composites lists, in lowercase, the names of types that hold values of
	// other types side by side and that the server compares value by value,
	// such as ClickHouse's Map and Tuple. A change of a type inside one is read
	// with RoundTrip, the composite compared in the composite of its elements'
	// domains. A change inside a composite not listed, such as ClickHouse's
	// Variant, is refused unless the request to round was made.
	Composites []string `json:"composites,omitempty"`
	// Synonyms maps a type name, in lowercase, that a statement may write for
	// another type to that type's name, such as MySQL's FIXED for DECIMAL. A
	// saved plan's statements are read with the name that begins a type they
	// convert a column to replaced, so the change is read, and the rows
	// scanned, as the type the server stores.
	Synonyms map[string]string `json:"synonyms,omitempty"`
	// BuiltIns lists, in lowercase, the names the dialect's own types begin
	// with, for a dialect that lets a user name a type of its own. A type a
	// statement converts a column to, or a column holds, that begins with any
	// other name is the user's: a domain, an extension's type, or a name
	// another dialect gives a built-in type, such as Oracle's NUMBER or
	// MySQL's DATETIME, which a domain may take. Its values are not read by
	// the name it shares with a built-in type, so a conversion from or to one
	// where the other type holds numbers or times is refused rather than
	// converted unread. Empty reads every name as the dialect's own.
	BuiltIns []string `json:"built_ins,omitempty"`
	// CatalogNames lists, in lowercase, the type names the server's catalog
	// holds, which a quoted type name may be: PostgreSQL's "numeric" and
	// "float8" are its types, while "float" and "integer" are names only
	// the grammar reads unquoted, so a quoted one names a type of the user's.
	// A quoted name not listed is read with its quotes, as the user's own
	// type ([Rounding.BuiltIns]). Empty reads every quoted name without its
	// quotes.
	CatalogNames []string `json:"catalog_names,omitempty"`
	// Readings maps a type name, in lowercase, to the spelling of a type
	// Ptah reads that holds the same values, for an engine no descriptor
	// describes: an executable provider's engine, whose type names may hold
	// other values than the type Ptah reads by that name. YDB's Float holds
	// 32 bits, where Ptah reads a bare float as 64, so its reading is float4.
	// A plan reads the kind, size, sign and precision of a change from the
	// reading, and never writes the reading into a condition or a statement:
	// a condition converts with the engine's own type. A name is the type's
	// words without what its parentheses, brackets or angle brackets hold, so
	// a name such as timestamp(3) is refused: a plan never looks it up. A name
	// not listed is read as it is spelled. A descriptor states none, since its
	// comparison says what its types hold ([Comparison.BareTypes]); see
	// [Rounding.Validate].
	//
	// With readings, each condition compares in {held}, the type the column
	// holds, which holds every value of the column whatever its name means.
	// {domain} is the declared type's spelling, which a reading may say holds
	// fewer values: YDB's Datetime reads timestamp(0), so under a Timestamp
	// `CAST(c AS {domain}) <> CAST(CAST(c AS {type}) AS {domain})` converts both
	// sides to Datetime and is false on every row. [Rounding.Validate] refuses
	// a condition that holds {domain} where readings are stated.
	Readings map[string]string `json:"readings,omitempty"`
}

// RoundingColumn and the placeholders after it are what the Rounding
// templates hold, replaced by a plan that reads the rows.
const (
	// RoundingColumn is the column a Rounding condition reads, quoted.
	RoundingColumn = "{column}"
	// RoundingType is the type the plan converts the column to, as the
	// server's CAST takes it.
	RoundingType = "{type}"
	// RoundingDomain is the type a temporal condition compares the value and
	// its conversion in; see [Rounding.Domains].
	RoundingDomain = "{domain}"
	// RoundingHeld is the type a [Rounding.RoundTrip] condition reads the
	// converted value back in: the domain of the type the column holds; see
	// [Rounding.Domains].
	RoundingHeld = "{held}"
	// RoundingCollation is the collation the converted column takes.
	RoundingCollation = "{collation}"
	// RoundingArguments is what a type's parentheses hold, with them, in a
	// [Rounding.CastTypes] or [Rounding.Domains] spelling.
	RoundingArguments = "{args}"
)

func (d Dialect) validateRounding() error {
	if err := d.Rounding.problem(); err != nil {
		return fmt.Errorf("%w: dialect %q: %w", ErrInvalidDescriptor, d.Name, err)
	}
	if len(d.Rounding.Readings) > 0 {
		return fmt.Errorf("%w: dialect %q: a descriptor states no rounding readings; its comparison's bare types say "+
			"what its types hold", ErrInvalidDescriptor, d.Name)
	}
	return nil
}

// Validate reports whether r is rounding conditions a plan can fill in, and
// an error wrapping [ErrInvalidDescriptor] that says why where it is not: each
// condition holds the placeholders it needs, an array or a composite comes with
// the round trip that reads its elements, every name and spelling key is
// lowercase and not empty, every spelling is not blank, and where r lists
// built-in names, each catalog name, synonym and reading begins with one of
// them. The zero value is valid and states no condition. A descriptor's
// conditions are validated with the rest of the descriptor, which also refuses
// readings; Validate is for conditions that arrive apart from one, such as
// those an executable provider states for its engine, and accepts them.
func (r Rounding) Validate() error {
	if err := r.problem(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidDescriptor, err)
	}
	return nil
}

// problem is what [Rounding.Validate] refuses r for, without the sentinel, or
// nil.
func (r Rounding) problem() error {
	if err := r.conditionsProblem(); err != nil {
		return err
	}
	if r.Arrays != "" && r.RoundTrip == "" {
		return errors.New("the rounding condition for an array needs a round trip to read its elements")
	}
	if len(r.Composites) > 0 && r.RoundTrip == "" {
		return errors.New("the rounding condition for a composite needs a round trip to read its elements")
	}
	if err := r.namesProblem(); err != nil {
		return err
	}
	return builtInsProblem(r)
}

// conditionsProblem refuses a stated condition that lacks a placeholder its
// kind needs, and, where r states readings, one that compares in
// [RoundingDomain] ([Rounding.Readings] says why).
func (r Rounding) conditionsProblem() error {
	conditions := []struct {
		kind, condition string
		placeholders    []string
	}{
		{"a decimal", r.Decimal, []string{RoundingColumn, RoundingType}},
		{"a temporal type", r.Temporal, []string{RoundingColumn, RoundingType}},
		{"a round trip", r.RoundTrip, []string{RoundingColumn, RoundingType, RoundingHeld}},
		{"a conversion between a time and a number", r.TimeAndNumber, []string{RoundingColumn, RoundingType, RoundingHeld}},
		{"an array", r.Arrays, []string{RoundingColumn}},
		{"a code page", r.CodePage, []string{RoundingColumn, RoundingType, RoundingCollation}},
	}
	for _, stated := range conditions {
		if stated.condition == "" {
			continue
		}
		for _, placeholder := range stated.placeholders {
			if !strings.Contains(stated.condition, placeholder) {
				return fmt.Errorf("the rounding condition %q for %s has no %s", stated.condition, stated.kind, placeholder)
			}
		}
		if len(r.Readings) > 0 && strings.Contains(stated.condition, RoundingDomain) {
			return fmt.Errorf("the rounding condition %q for %s compares in %s, which with readings may be the type the change "+
				"converts to; a condition of an engine that states readings compares in %s", stated.condition, stated.kind,
				RoundingDomain, RoundingHeld)
		}
	}
	return nil
}

// namesProblem refuses a type name of r that is empty or not lowercase, a
// spelling that is empty, and a reading named with what parentheses,
// brackets or angle brackets hold.
func (r Rounding) namesProblem() error {
	for _, spellings := range []struct {
		what string
		of   map[string]string
	}{{"cast type", r.CastTypes}, {"domain", r.Domains}, {"synonym", r.Synonyms}, {"reading", r.Readings}} {
		for _, name := range slices.Sorted(maps.Keys(spellings.of)) {
			spelling := spellings.of[name]
			if name == "" || name != strings.ToLower(name) || strings.TrimSpace(spelling) == "" {
				return fmt.Errorf("the rounding %s %q -> %q needs a lowercase name and a spelling", spellings.what, name, spelling)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(r.Readings)) {
		if strings.ContainsAny(name, "([<") {
			return fmt.Errorf("the rounding reading %q names a type with its arguments; a reading names the type alone, "+
				"which a plan reads without them", name)
		}
	}
	for _, names := range []struct {
		what string
		of   []string
	}{
		{"wrapper", r.Wrappers}, {"composite", r.Composites}, {"built-in name", r.BuiltIns},
		{"catalog name", r.CatalogNames},
	} {
		for _, name := range names.of {
			if strings.TrimSpace(name) == "" || name != strings.ToLower(name) {
				return fmt.Errorf("the rounding %s %q needs a lowercase name", names.what, name)
			}
		}
	}
	return nil
}

// builtInsProblem refuses a catalog name, a synonym or a reading that is not
// one of the dialect's own names, where the rounding lists them: the reader
// would read the name as the user's type and the catalog name, synonym or
// reading as nothing.
func builtInsProblem(rounding Rounding) error {
	if len(rounding.BuiltIns) == 0 {
		return nil
	}
	names := slices.Concat(rounding.CatalogNames, slices.Sorted(maps.Keys(rounding.Synonyms)),
		slices.Sorted(maps.Keys(rounding.Readings)))
	for _, name := range names {
		if first, _, _ := strings.Cut(name, " "); !slices.Contains(rounding.BuiltIns, first) {
			return fmt.Errorf("the rounding name %q is not one of its built-in names", name)
		}
	}
	return nil
}
