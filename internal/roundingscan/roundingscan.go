// Package roundingscan reads, before a plan runs, whether a column type change
// that rounds or cuts values without an error would change a value the table
// holds.
//
// A decimal given a lower scale, a decimal under an integer, a temporal column
// given a lower fractional-second precision, a number under a floating-point
// type that keeps fewer significant digits, a floating-point number under a
// decimal or an integer, and a timestamp under a date are converted by most
// servers without an error: each value is stored rounded or cut to what the new
// type keeps. An array of such values is converted element by element. The
// comparison marks such a change
// ([difftypes.ColumnDiff.Rounding]) and [typechange.Engine.Loses] says which
// kind it is; this package counts the rows whose value the server's own CAST
// to the declared type changes, with the condition the dialect descriptor
// states ([descriptor.Rounding]), and refuses the plan while any row would
// change. A value whose extra digits are all zero, and a timestamp at
// midnight, are not counted, and an empty table is never refused. A value the
// declared type cannot hold at all is refused too, with the server's error.
//
// A temporal conversion that removes a time zone or offset is also checked.
// It counts every non-NULL value rather than comparing casts: retaining the
// clock time does not retain the source offset or an unambiguous instant.
package roundingscan

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/dbschema"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/planrefusal"
	"ptah.run/internal/roundingrules"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/servercode"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlservertype"
	"ptah.run/internal/storedtype"
	"ptah.run/internal/tableref"
	"ptah.run/internal/typechange"
)

// Change is one column conversion that rounds or cuts the values it converts,
// or removes their time zone, on an engine whose descriptor supports reading
// the values it would change. What it takes from a value is read from its two
// types ([Loss]), so no record can say one kind and convert by another.
type Change struct {
	// Table is the column's table, as the comparison names it.
	Table string
	// Column is the column's name.
	Column string
	// HeldType is the type the database holds, as its catalog spells it, and
	// DeclaredType the type the plan converts the column to, as the plan's
	// statement spells it.
	HeldType, DeclaredType string
	// Collation is the destination of a SQL Server COLLATE clause. Empty
	// selects the database default.
	Collation string
	// CodePageConversion marks a potential code page change between SQL
	// Server character types.
	CodePageConversion bool
	// Temporal reports a temporal type; false reports a number.
	Temporal bool
	// Unread reports a conversion whose values this build cannot read
	// ([difftypes.Rounding.Unread]). No comparison of a converted value says
	// whether the server keeps it, so every non-NULL value counts: [Refuse]
	// refuses it while the column holds one, and a migration file checks the
	// same.
	Unread bool
}

// DropsTimeZone reports whether this conversion removes an offset or an
// unambiguous instant, from the value or from an element of an array. The
// type pair carries that fact through saved plans; no editable classification
// can disagree with the types the plan applies. No engine's answer is needed:
// a zone is in a type's spelling.
func (c Change) DropsTimeZone() bool {
	loss, loses := typechange.Engine{}.Loses(c.HeldType, c.DeclaredType)
	return loses && loss.Kind == typechange.LossTimeZone
}

// Loss is what change takes from the values it converts on dialect, as
// [typechange.Engine.Loses] reads its two types with the engine's descriptor,
// and false where it takes nothing. A dialect that is not registered, such as a
// provider's engine, is read with no descriptor, as the comparison that records
// the change reads it, so the loss it names is the one the comparison found.
func Loss(dialect string, change Change) (typechange.Loss, bool) {
	engine := engineOf(dialect)
	if engine.CodePageText && change.CodePageConversion &&
		sqlservertype.CodePageString(change.HeldType) && sqlservertype.CodePageString(change.DeclaredType) {
		return typechange.Loss{Kind: typechange.LossCharacters}, true
	}
	loss, loses, _ := engine.Conversion(nil, change.HeldType, change.DeclaredType)
	return loss, loses
}

// engineOf is how dialect's descriptor reads a type change, and how a type
// change reads with no descriptor for a dialect the registry does not know
// ([typechange.Engine.Undescribed]). A provider states rounding conditions,
// not how its engine reads bare types, so its engine is read with no
// descriptor here, as the comparison reads it, and with the readings its
// provider states for the type names that hold other values than the types
// Ptah reads by those names ([typechange.Engine.Readings]).
func engineOf(dialect string) typechange.Engine {
	described, found := platform.Lookup(dialect)
	if !found {
		declared, _ := roundingrules.Lookup(dialect)
		return typechange.Engine{Undescribed: true, Readings: declared.Readings}
	}
	return typechange.EngineOf(described.Comparison)
}

// recordedLoss is what change takes from a value on dialect, or, where the two
// types take nothing, the fewer digits after the point its record claims, so a
// record the engine does not read as a loss still finds the condition its kind
// of type names and [Check] refuses it by what it is.
func recordedLoss(dialect string, change Change) typechange.Loss {
	if loss, loses := Loss(dialect, change); loses {
		return loss
	}
	return typechange.Loss{Temporal: change.Temporal, Kind: typechange.LossFraction}
}

// Changes lists the column type changes of diff that round or cut a value, or
// remove its time zone, in the order the comparison lists the tables and each
// table's columns. A change on an engine whose descriptor states no condition
// at all is left out: the engine refuses the conversion itself, or does not
// enforce a declared size. A nil diff holds none. A temporal change removing a
// zone is included regardless of its digits.
//
// A change on an engine whose descriptor states conditions, but none for the
// kind of change, is listed too: [Refuse] refuses it ([Check]), since the server
// would convert values nobody read. The engine of an executable provider is
// read by the conditions its provider declares ([roundingrules.Of]) as a
// built-in engine is read by its descriptor's.
//
// On a dialect nothing states conditions for, the engine of a provider that
// declares none, every such change is listed: no descriptor says the engine
// refuses the conversion, and none states a condition, so [Refuse] refuses
// each one ([Unread]) rather than let the server round the values unread.
func Changes(diff *difftypes.SchemaDiff, dialect string) []Change {
	if diff == nil {
		return nil
	}
	rules, found := roundingrules.Of(dialect)
	var changes []Change
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsModified {
			if column.Rounding == nil {
				continue
			}
			change := Change{
				Table:              table.TableName,
				Column:             column.ColumnName,
				HeldType:           column.Rounding.HeldType,
				DeclaredType:       column.Rounding.DeclaredType,
				Temporal:           column.Rounding.Temporal,
				Unread:             column.Rounding.Unread,
				CodePageConversion: column.Rounding.CodePageConversion,
			}
			if rules.CodePage != "" {
				change.Collation = strings.TrimSpace(column.Desired.Collate)
			}
			if found && !states(rules) {
				continue
			}
			changes = append(changes, change)
		}
	}
	return changes
}

// states reports whether rules state a condition for any kind of change.
func states(rules descriptor.Rounding) bool {
	return rules.Decimal != "" || rules.Temporal != "" || rules.RoundTrip != "" || rules.Arrays != "" || rules.CodePage != ""
}

// ErrNotAType is the error for a type spelling outside the grammar a condition
// takes: words separated by spaces, each with an optional parenthesized list
// whose items are numbers, quoted names, or types of the same grammar, nested
// at most [maxTypeDepth] lists deep, as ClickHouse's Nullable(DateTime64(3))
// is, and then any number of empty bracket pairs.
var ErrNotAType = errors.New("not a type spelling")

// maxTypeDepth is how deep the lists of a type spelling may nest.
const maxTypeDepth = 4

// isTypeSpelling reports whether typ fits that grammar. Nothing it accepts can
// end a quoted literal, a statement or a comment, so a spelling read from a plan
// file, which anyone can edit, cannot carry SQL of its own into the scan. The
// brackets are a PostgreSQL array's, `numeric(8,1)[]`; held empty, they quote
// no name on an engine that reads brackets as quotes.
func isTypeSpelling(typ string) bool {
	scan := typeScanner{text: typ}
	return scan.typ(0) && scan.at == len(typ)
}

// typeScanner reads the type grammar from text, from at.
type typeScanner struct {
	text string
	at   int
}

// typ reads one or more terms separated by spaces.
func (s *typeScanner) typ(depth int) bool {
	if !s.term(depth) {
		return false
	}
	for {
		mark := s.at
		s.spaces()
		if s.at == mark || !s.wordStarts() {
			s.at = mark
			return true
		}
		if !s.term(depth) {
			return false
		}
	}
}

// term reads a word, the parenthesized list that may follow it, and the empty
// bracket pairs that may follow both.
func (s *typeScanner) term(depth int) bool {
	if !s.wordStarts() {
		return false
	}
	for s.at < len(s.text) && (isTypeLetter(s.text[s.at]) || isTypeDigit(s.text[s.at])) {
		s.at++
	}
	mark := s.at
	s.spaces()
	if !s.next('(') {
		s.at = mark
		return s.brackets()
	}
	if depth >= maxTypeDepth {
		return false
	}
	for {
		s.spaces()
		if !s.argument(depth + 1) {
			return false
		}
		s.spaces()
		if s.next(')') {
			return s.brackets()
		}
		if !s.next(',') {
			return false
		}
	}
}

// brackets reads the empty bracket pairs of an array type, and refuses a
// bracket that holds anything.
func (s *typeScanner) brackets() bool {
	for s.next('[') {
		if !s.next(']') {
			return false
		}
	}
	return true
}

// argument reads a number, which may be negative as the scale of
// numeric(5,-2) is, a quoted name, or a type of its own.
func (s *typeScanner) argument(depth int) bool {
	switch {
	case s.next('-'):
		return s.digits()
	case s.at < len(s.text) && isTypeDigit(s.text[s.at]):
		return s.digits()
	case s.next('\''):
		for s.at < len(s.text) && strings.IndexByte(quotedTypeName, s.text[s.at]) >= 0 {
			s.at++
		}
		return s.next('\'')
	default:
		return s.typ(depth)
	}
}

// digits reads one digit or more.
func (s *typeScanner) digits() bool {
	start := s.at
	for s.at < len(s.text) && isTypeDigit(s.text[s.at]) {
		s.at++
	}
	return s.at > start
}

// quotedTypeName is what a quoted name in a type may hold besides letters and
// digits: a time zone such as 'America/New_York' or 'Etc/GMT+3'.
const quotedTypeName = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_/+:.-"

func (s *typeScanner) wordStarts() bool {
	return s.at < len(s.text) && isTypeLetter(s.text[s.at])
}

func (s *typeScanner) spaces() {
	for s.at < len(s.text) && s.text[s.at] == ' ' {
		s.at++
	}
}

// next consumes b where it is the next byte.
func (s *typeScanner) next(b byte) bool {
	if s.at < len(s.text) && s.text[s.at] == b {
		s.at++
		return true
	}
	return false
}

func isTypeLetter(b byte) bool {
	return b == '_' || b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z'
}

func isTypeDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

// typeArguments matches one parenthesized list of a spelling the grammar took.
var typeArguments = regexp.MustCompile(` *\([^()]*\)`)

func spelling(typ string) (string, error) {
	typ = strings.TrimSpace(typ)
	if !isTypeSpelling(typ) {
		return "", fmt.Errorf("%w: %q", ErrNotAType, typ)
	}
	return typ, nil
}

// printedSpelling is the spelling of a type an unread record names. Only a
// message and a migration file's comment print it, and no condition casts to
// it, so any one line of printable text is a spelling, such as a domain named
// with its schema, which the type grammar does not take.
func printedSpelling(typ string) (string, error) {
	typ = strings.TrimSpace(typ)
	if typ == "" || strings.ContainsFunc(typ, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return "", fmt.Errorf("%w: %q", ErrNotAType, typ)
	}
	return typ, nil
}

// Check reports whether change is one the comparison could have recorded for
// dialect, and an error saying why where it is not: the change names a table, a
// column and both types, each type fits the type grammar, the dialect's
// descriptor states a condition for the kind of change, and the held type under
// the declared one changes a value without an error ([typechange.Engine.Loses]),
// of the kind of type change says. A plan file's records are read through it
// before anything reaches a database. Removing a time zone also qualifies, with
// Temporal set, regardless of digits. An unread conversion ([Change.Unread])
// needs only the names, two types of one printable line each and an engine
// that states conditions: its check counts every non-NULL value, the most a
// check can refuse, so a record that claims one refuses no less than the
// change needs.
func Check(dialect string, change Change) error {
	if strings.TrimSpace(change.Table) == "" || strings.TrimSpace(change.Column) == "" {
		return errors.New("it names no table or column")
	}
	read := spelling
	if change.Unread {
		read = printedSpelling
	}
	held, err := read(change.HeldType)
	if err != nil {
		return fmt.Errorf("the held type is %w", err)
	}
	declared, err := read(change.DeclaredType)
	if err != nil {
		return fmt.Errorf("the declared type is %w", err)
	}
	rules, found := roundingrules.Of(dialect)
	if !found {
		return fmt.Errorf("dialect %q has no descriptor, and its provider states no rounding conditions, so this build "+
			"reads no value of such a change on it", dialect)
	}
	if change.Unread {
		return nil
	}
	if template(rules, recordedLoss(dialect, change)) == "" {
		return fmt.Errorf("dialect %q reads no value of such a change", dialect)
	}
	change.HeldType, change.DeclaredType = held, declared
	loss, loses := Loss(dialect, change)
	if !loses {
		return fmt.Errorf("%s under %s is not a change that alters a stored value without an error", held, declared)
	}
	if loss.Temporal != change.Temporal {
		return fmt.Errorf("%s under %s converts %s, and the record says %s", held, declared, typeKinds[loss.Temporal],
			typeKinds[change.Temporal])
	}
	return nil
}

// typeKinds names the kind of type a record's Temporal says.
var typeKinds = map[bool]string{true: "a temporal type", false: "a number"}

// Names reports whether the statement sqlText, written for dialect, names the
// column and the table of change, the table by the last part of its name, each
// as a word or a quoted name, with case ignored. A single-quoted literal and a
// comment name nothing. The statement is read by the dialect's lexer, and a
// quoted name by the dialect's quoting ([sqlident.ReadName], or a doubled quote
// where the dialect states no other escape): a backtick doubled inside
// backticks is one backtick, and on ClickHouse `a\\b` names a\b. It is how
// candidate statements are selected for [CheckStatements]. It establishes
// neither a type conversion nor agreement with the record's declared type.
func Names(dialect, sqlText string, change Change) bool {
	ref, parsed := tableref.Parse(change.Table)
	if !parsed {
		return false
	}
	var names []string
	lex := lexer.NewLexerWithOptions(sqlText, dialectlexer.Options(dialect))
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		if name, ok := storedtype.TokenName(dialect, token); ok {
			names = append(names, strings.ToLower(name))
		}
	}
	return slices.Contains(names, strings.ToLower(change.Column)) && slices.Contains(names, strings.ToLower(ref.Name))
}

// Condition is the condition, on one row, that converting the value of
// quotedColumn to the declared type of change would change it, as the
// descriptor of dialect states it for what the change takes from a value
// ([Loss]), or as the provider of the engine declares it ([roundingrules.Of]).
// It refuses a type outside the type grammar ([ErrNotAType]), and a change no
// condition is stated for. An unread conversion ([Change.Unread]) holds while
// the value is not NULL.
func Condition(dialect, quotedColumn string, change Change) (string, error) {
	rules, found := roundingrules.Of(dialect)
	if !found {
		return "", fmt.Errorf("dialect %q states no rounding conditions", dialect)
	}
	if change.Unread {
		return quotedColumn + " IS NOT NULL", nil
	}
	loss := recordedLoss(dialect, change)
	condition := template(rules, loss)
	if condition == "" {
		return "", errors.New("no condition reads the values of such a change")
	}
	declared, err := spelling(change.DeclaredType)
	if err != nil {
		return "", err
	}
	if countsEveryValue(loss) {
		if loss.Array {
			return strings.ReplaceAll(condition, descriptor.RoundingColumn, quotedColumn), nil
		}
		return quotedColumn + " IS NOT NULL", nil
	}
	cast, err := CastType(rules, declared)
	if err != nil {
		return "", err
	}
	replacements := []string{
		descriptor.RoundingColumn, quotedColumn,
		descriptor.RoundingType, cast,
		descriptor.RoundingDomain, domain(rules, declared),
	}
	if strings.Contains(condition, descriptor.RoundingHeld) {
		held, err := spelling(change.HeldType)
		if err != nil {
			return "", err
		}
		replacements = append(replacements, descriptor.RoundingHeld, domain(rules, held))
	}
	if strings.Contains(condition, descriptor.RoundingCollation) {
		target, _ := platform.Lookup(dialect)
		collation := cmp.Or(change.Collation, target.Columns.CollationNames.DatabaseDefault)
		if !sqlservertype.ValidCollationName(collation) {
			return "", fmt.Errorf("invalid SQL Server collation name %q", collation)
		}
		replacements = append(replacements, descriptor.RoundingCollation, collation)
	}
	return strings.NewReplacer(replacements...).Replace(condition), nil
}

// countsEveryValue reports a loss that takes something from every value it
// converts: a removed time zone or offset, and a removed date. No comparison
// of the converted value can tell such a value apart from one that kept it,
// so every non-NULL value counts.
func countsEveryValue(loss typechange.Loss) bool {
	return loss.Kind == typechange.LossTimeZone || loss.Kind == typechange.LossDate
}

// template is the condition rules state for what a change takes from a value.
// An array is read only where rules state a condition for arrays: one that
// removes a zone or a date counts the rows that condition holds for, and any
// other is read element by element through the round trip. A removed zone or
// date counts every non-NULL value, on an engine that reads temporal values at
// all. A change inside a composite is read through the round trip where rules
// list the composite ([descriptor.Rounding.Composites]), and not at all where
// they do not. A time under a number, and a number under a time, is read with
// the condition rules state for such a change
// ([descriptor.Rounding.TimeAndNumber]), and through the round trip where they
// state none. A national character type under one of a code page is read with
// the condition rules state for it ([descriptor.Rounding.CodePage]), and not at
// all where they state none.
func template(rules descriptor.Rounding, loss typechange.Loss) string {
	switch {
	case loss.Composite != "" && !slices.Contains(rules.Composites, loss.Composite):
		return ""
	case loss.Composite != "":
		return rules.RoundTrip
	case loss.Array && rules.Arrays == "":
		return ""
	case loss.Array && countsEveryValue(loss):
		return rules.Arrays
	case loss.Kind == typechange.LossCharacters, loss.Kind == typechange.LossTimeText:
		return rules.CodePage
	case (loss.Kind == typechange.LossTimeAsNumber || loss.Kind == typechange.LossNumberAsTime) && rules.TimeAndNumber != "":
		return rules.TimeAndNumber
	case loss.Array, loss.Kind == typechange.LossSignificantDigits, loss.Kind == typechange.LossTimeOfDay,
		loss.Kind == typechange.LossFixedPoint, loss.Kind == typechange.LossRange, loss.Kind == typechange.LossTimeAsNumber,
		loss.Kind == typechange.LossNumberAsTime:
		return rules.RoundTrip
	case loss.Temporal:
		return rules.Temporal
	default:
		return rules.Decimal
	}
}

// CastType is typ as the server's CAST takes it, by [descriptor.Rounding.CastTypes]:
// the spelling listed for the type's name, with the word unsigned where the type
// carries it and the rules list the pair, and typ itself where nothing is listed.
// An array is the array of its element's spelling, and a composite the rules
// list the composite of its elements' spellings, each element keeping its name.
// It refuses a spelling outside the type grammar ([ErrNotAType]).
func CastType(rules descriptor.Rounding, typ string) (string, error) {
	typ, err := spelling(typ)
	if err != nil {
		return "", err
	}
	if element, isArray := strings.CutSuffix(typ, "[]"); isArray {
		cast, err := CastType(rules, element)
		return cast + "[]", err
	}
	if name, element, isArray := arrayOf(typ); isArray {
		cast, err := CastType(rules, element)
		return name + "(" + cast + ")", err
	}
	if name, elements, listed := compositeOf(rules, typ); listed {
		var casts []string
		for _, element := range elements {
			cast, err := CastType(rules, element.Type)
			if err != nil {
				return "", err
			}
			casts = append(casts, strings.TrimSpace(element.Name+" "+cast))
		}
		return name + "(" + strings.Join(casts, ", ") + ")", nil
	}
	name, args, rest := splitType(typ)
	key := strings.ToLower(name)
	if key == "float" && doublePrecisionFloat(args) {
		key = "double"
	}
	if spelling, ok := rules.CastTypes[key+" unsigned"]; ok && hasWord(rest, "unsigned") {
		return strings.ReplaceAll(spelling, descriptor.RoundingArguments, args), nil
	}
	if spelling, ok := rules.CastTypes[key]; ok {
		return strings.ReplaceAll(spelling, descriptor.RoundingArguments, args), nil
	}
	return typ, nil
}

// doublePrecisionFloat reports the arguments of FLOAT(p) with p from 25 to 53,
// which SQL's grammar and every engine that takes the spelling store as the
// 53-bit float: a CAST lists it as the rules list a double. MariaDB's CAST takes
// no FLOAT(p), and a cast to FLOAT keeps 24 bits, so 12345678.125 under
// FLOAT(30) would read as 12345678 although MySQL and MariaDB keep it.
func doublePrecisionFloat(args string) bool {
	inner, found := strings.CutPrefix(strings.TrimSpace(args), "(")
	if !found {
		return false
	}
	bits, err := strconv.Atoi(strings.TrimSpace(strings.TrimSuffix(inner, ")")))
	return err == nil && bits > 24 && bits <= 53
}

// domain is the type a condition compares typ in, for a type the grammar took:
// the domain of the type a wrapper [descriptor.Rounding.Wrappers] lists holds,
// the spelling [descriptor.Rounding.Domains] lists for its name, with {args}
// standing for what its parentheses hold, or the type with its parenthesized
// lists taken out. An array compares in the array of its element's domain
// ([elementDomain]). A composite the rules list compares in the composite of
// its members' domains ([memberDomain]).
func domain(rules descriptor.Rounding, typ string) string {
	if element, isArray := strings.CutSuffix(typ, "[]"); isArray {
		return elementDomain(rules, strings.TrimSpace(element)) + "[]"
	}
	if name, element, isArray := arrayOf(typ); isArray {
		return name + "(" + elementDomain(rules, element) + ")"
	}
	if name, elements, listed := compositeOf(rules, typ); listed {
		return compositeDomain(rules, name, elements)
	}
	name, args, rest := splitType(typ)
	key := strings.ToLower(name)
	if slices.Contains(rules.Wrappers, key) && args != "" && strings.TrimSpace(rest) == "" {
		return domain(rules, strings.TrimSpace(args[1:len(args)-1]))
	}
	if key == "float" && doublePrecisionFloat(args) {
		key = "double"
	}
	if spelling, ok := rules.Domains[key]; ok {
		return strings.ReplaceAll(spelling, descriptor.RoundingArguments, args)
	}
	return typeArguments.ReplaceAllString(typ, "")
}

// elementDomain is the domain an array's element compares in. It is the
// element's [domain], except that a wrapper keeps wrapping it: a condition reads
// an element where it stands, with no assumeNotNull around it, so an array of
// Nullable(Decimal(8, 3)) compares in Array(Nullable(Decimal(8, 3))). Without
// the wrapper the CAST of an array that holds a NULL element fails, measured on
// ClickHouse 26.11 with code 349, "Cannot convert NULL value to non-Nullable
// type".
func elementDomain(rules descriptor.Rounding, typ string) string {
	name, args, rest := splitType(typ)
	if slices.Contains(rules.Wrappers, strings.ToLower(name)) && args != "" && strings.TrimSpace(rest) == "" {
		return name + "(" + elementDomain(rules, strings.TrimSpace(args[1:len(args)-1])) + ")"
	}
	return domain(rules, typ)
}

// compositeDomain is the composite name of elements compares in: each element
// keeps its name and compares in its [memberDomain].
func compositeDomain(rules descriptor.Rounding, name string, elements []typechange.Element) string {
	members := make([]string, len(elements))
	for i, element := range elements {
		members[i] = strings.TrimSpace(element.Name + " " + memberDomain(rules, element.Type))
	}
	return name + "(" + strings.Join(members, ", ") + ")"
}

// memberDomain is the domain a member of a composite compares in. The server
// compares a composite member by member in the types it holds, so a member
// keeps its type, its wrappers and its arguments, as FixedString(8) needs its
// length, except that a name the rules list a domain for
// ([descriptor.Rounding.Domains]) is that domain: an Int32 member read back as
// an Int32 would read -5 stored as 18446744073709551611 under UInt64 as -5.
func memberDomain(rules descriptor.Rounding, typ string) string {
	if name, element, isArray := arrayOf(typ); isArray {
		return name + "(" + memberDomain(rules, element) + ")"
	}
	if name, elements, listed := compositeOf(rules, typ); listed {
		return compositeDomain(rules, name, elements)
	}
	name, args, rest := splitType(typ)
	key := strings.ToLower(name)
	if slices.Contains(rules.Wrappers, key) && args != "" && strings.TrimSpace(rest) == "" {
		return name + "(" + memberDomain(rules, strings.TrimSpace(args[1:len(args)-1])) + ")"
	}
	if spelling, ok := rules.Domains[key]; ok {
		return strings.ReplaceAll(spelling, descriptor.RoundingArguments, args)
	}
	return typ
}

// compositeOf reads typ as a composite the rules list
// ([descriptor.Rounding.Composites]), with nothing wrapping it: its name as
// written and its elements.
func compositeOf(rules descriptor.Rounding, typ string) (string, []typechange.Element, bool) {
	name, args, rest := splitType(typ)
	if !slices.Contains(rules.Composites, strings.ToLower(name)) || args == "" || strings.TrimSpace(rest) != "" {
		return "", nil, false
	}
	_, elements, ok := typechange.Composite(typ)
	return name, elements, ok
}

// arrayOf reads typ as ClickHouse spells an array, Array(Decimal(8, 3)): it
// returns the name as written and the element type. ClickHouse's Nested(a
// Decimal(8, 3)) is read as the Array(Tuple(a Decimal(8, 3))) it holds, which a
// CAST from and to the column takes. The bracket spelling of the PostgreSQL
// family, numeric(8,3)[], is read where the callers cut the brackets.
// typechange reads the same spellings as an array.
func arrayOf(typ string) (name, element string, isArray bool) {
	name, args, rest := splitType(typ)
	if args == "" || strings.TrimSpace(rest) != "" {
		return "", "", false
	}
	switch {
	case strings.EqualFold(name, "array"):
		return name, strings.TrimSpace(args[1 : len(args)-1]), true
	case strings.EqualFold(name, "nested"):
		return "Array", "Tuple" + args, true
	default:
		return "", "", false
	}
}

// splitType parts typ into its name, what its parentheses hold with them, and
// what follows: `timestamp(3) with time zone` is `timestamp`, `(3)` and
// ` with time zone`.
func splitType(typ string) (name, args, rest string) {
	end := strings.IndexFunc(typ, func(r rune) bool { return r == '(' || unicode.IsSpace(r) })
	if end < 0 {
		return typ, "", ""
	}
	name, rest = typ[:end], typ[end:]
	trimmed := strings.TrimLeftFunc(rest, unicode.IsSpace)
	if !strings.HasPrefix(trimmed, "(") {
		return name, "", rest
	}
	depth := 0
	for i, r := range trimmed {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return name, trimmed[:i+1], trimmed[i+1:]
			}
		}
	}
	return name, "", rest
}

func hasWord(text, word string) bool {
	return slices.Contains(strings.Fields(strings.ToLower(text)), word)
}

// Refuse counts, on conn, the rows of each change whose value the change would
// round or cut, with one query for each table, and returns a
// [*planrefusal.RoundedValuesError] naming every column with such a row or with
// a value the declared type cannot hold. It returns nil when no row would
// change and when changes is empty. On a dialect nothing states conditions
// for ([roundingrules.Of]) it reads no row and refuses every change
// ([Unread]). A conversion from or to a type Ptah reads no values of
// ([Change.Unread]) counts every value that is not NULL. It refuses a change
// [Check] refuses with an error, before any query. request is how the caller
// asks for the change without the scan, which the refusal names.
func Refuse(ctx context.Context, conn *dbschema.DatabaseConnection, changes []Change, request string) error {
	if len(changes) == 0 {
		return nil
	}
	dialect := conn.Info().Dialect
	if _, found := roundingrules.Of(dialect); !found {
		return Unread(dialect, changes, request)
	}
	for _, change := range changes {
		if err := Check(dialect, change); err != nil {
			return fmt.Errorf("read the values of %s: %w", column(change), err)
		}
	}
	refused, err := scanTables(ctx, conn, dialect, byTable(changes))
	if err != nil {
		return err
	}
	if len(refused) == 0 {
		return nil
	}
	return &planrefusal.RoundedValuesError{Columns: refused, Err: refusal(dialect, refused, request)}
}

// scanTables scans each group of tables on conn ([scanTable]). A provider's
// connection exposes no database/sql operations of its own, so there the scan
// reads through the read-only statement handle of the provider's session,
// which runs a query only once the provider proves it changes nothing, as the
// migrator reads a migration file's checks; a provider that runs no statement
// refuses the scan as a feature it does not support.
func scanTables(ctx context.Context, conn *dbschema.DatabaseConnection, dialect string, tables [][]Change) ([]planrefusal.RoundedValue, error) {
	scanAll := func(read rowReader, unconvertible conversionFailure) ([]planrefusal.RoundedValue, error) {
		var refused []planrefusal.RoundedValue
		for _, table := range tables {
			values, err := scanTable(ctx, read, dialect, table, unconvertible)
			if err != nil {
				return nil, err
			}
			refused = append(refused, values...)
		}
		return refused, nil
	}
	if conn.Info().Provider.IsZero() {
		return scanAll(func(ctx context.Context, query string, targets ...any) error {
			return conn.QueryRowContext(ctx, query).Scan(targets...)
		}, serverRefusal)
	}
	var refused []planrefusal.RoundedValue
	err := conn.WithIsolatedQuerySession(ctx, nil, func(queryer dbschema.IsolatedQueryer) error {
		var err error
		refused, err = scanAll(statementRow(queryer), storedValueRefusal)
		return err
	})
	return refused, err
}

// conversionFailure reports whether err, the failure of count, the query that
// counts the rows of one column, is the server refusing to convert a value
// the column holds, which the plan's refusal names, rather than a failure of
// the read, which is reported as what it is. read runs a query on the same
// connection.
type conversionFailure func(ctx context.Context, read rowReader, count string, err error) bool

// serverRefusal reads the error of a built-in engine's driver: the server's
// code says a value could not be converted ([servercode.ConversionRefused]).
func serverRefusal(_ context.Context, _ rowReader, _ string, err error) bool {
	return servercode.ConversionRefused(err)
}

// storedValueRefusal reads the failure of a provider's engine by running the
// same count over no row. A provider's error code is its engine's own, which
// no table of Ptah's reads: measured on the Spanner emulator behind PGAdapter
// 0.56.2, a bigint near the top of its range cast to double precision and back
// fails with "int64 out of range" under P0001, the code PGAdapter gives an
// error Spanner raises. A condition the engine refuses whatever the rows hold,
// by its syntax, a function or a type it lacks, or a privilege, fails over no
// row too, and so does a read that cannot reach the table. Only a failure that
// needs a stored value is the conversion's.
func storedValueRefusal(ctx context.Context, read rowReader, count string, _ error) bool {
	var none int64
	return read(ctx, count+" WHERE 1 = 0", &none) == nil
}

// rowReader runs query, one the scan composes, and scans the one row it
// returns into targets.
type rowReader func(ctx context.Context, query string, targets ...any) error

// statementRow reads one row through queryer, as [sql.Row.Scan] reads it: a
// query that returns no row is [sql.ErrNoRows].
func statementRow(queryer dbschema.IsolatedQueryer) rowReader {
	return func(ctx context.Context, query string, targets ...any) (err error) {
		rows, err := queryer.QueryContext(ctx, query)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, rows.Close()) }()
		if !rows.Next() {
			return cmp.Or(rows.Err(), sql.ErrNoRows)
		}
		if err := rows.Scan(targets...); err != nil {
			return err
		}
		return rows.Err()
	}
}

// Unread is the refusal of changes on dialect when nothing states its rounding
// conditions, the engine of an executable provider that declares none
// ([roundingrules.Of]): a [*planrefusal.RoundedValuesError] marking every
// column Unread. Ptah has no condition that reads the engine's values, so it
// cannot tell whether a row holds one the change would round or cut, and the
// server would convert them unread. It returns nil for a registered dialect,
// for an engine whose provider declares conditions, and for no change. request
// is how the caller asks for the changes without the scan, which the refusal
// names.
func Unread(dialect string, changes []Change, request string) error {
	if len(changes) == 0 {
		return nil
	}
	if _, found := roundingrules.Of(dialect); found {
		return nil
	}
	refused := make([]planrefusal.RoundedValue, len(changes))
	described := make([]string, len(changes))
	for i, change := range changes {
		refused[i] = planrefusal.RoundedValue{
			Table: change.Table, Column: change.Column,
			HeldType: change.HeldType, DeclaredType: change.DeclaredType, Unread: true,
		}
		described[i] = fmt.Sprintf("%s from %s to %s", column(change), change.HeldType, change.DeclaredType)
	}
	how := "Nothing was changed"
	if request != "" {
		how += "; ask for the change with " + request
	}
	return &planrefusal.RoundedValuesError{Columns: refused, Err: fmt.Errorf(
		"refusing a type change that can round or cut a value or remove a time zone on %s, "+
			"an engine whose values Ptah cannot read: %s. No condition reads them, so Ptah cannot tell "+
			"whether a row holds a value the server would round or cut without an error. %s",
		dialect, strings.Join(described, "; "), how)}
}

// Policy is how a plan treats the changes this package reads.
type Policy struct {
	// Allowed plans the changes without reading the rows, and warns of each
	// ([Warn]).
	Allowed bool
	// Request is how the caller asks for Allowed, which a refusal names.
	// Empty names no way to ask.
	Request string
}

// Review refuses changes while a row holds a value they would change, as
// [Refuse] does, and returns the changes it read the rows of. With Allowed it
// reads no row, warns of each change and returns none. It is the one decision
// every command that plans such a change makes, whichever surface asks.
func (p Policy) Review(ctx context.Context, conn *dbschema.DatabaseConnection, changes []Change) ([]Change, error) {
	dialect := ""
	if conn != nil {
		dialect = conn.Info().Dialect
	}
	if p.Allowed {
		Warn(ctx, dialect, changes)
		return nil, nil
	}
	if err := Refuse(ctx, conn, changes, p.Request); err != nil {
		return nil, err
	}
	return changes, nil
}

// Assertion is one read-only SELECT, on dialect, that answers 1 while no row
// of the table of change holds a value the change would round or cut, and 0
// once one does. It asks the condition [Refuse] counts, through EXISTS, so the
// read stops at the first such row. A value the declared type cannot hold at
// all makes the server's CAST fail, and the SELECT fails rather than answers.
//
// It is what a migration file carries to the database it runs on, where the
// rows are the ones that database holds when the file runs. It refuses a
// change [Check] refuses.
func Assertion(dialect string, change Change) (string, error) {
	if err := Check(dialect, change); err != nil {
		return "", fmt.Errorf("read the values of %s: %w", column(change), err)
	}
	ref, parsed := tableref.Parse(change.Table)
	if !parsed {
		return "", fmt.Errorf("read the values of %s: the table name %q does not parse", column(change), change.Table)
	}
	condition, err := Condition(dialect, sqlident.Ident(dialect, change.Column), change)
	if err != nil {
		return "", fmt.Errorf("read the values of %s: %w", column(change), err)
	}
	return "SELECT CASE WHEN EXISTS (SELECT 1 FROM " + sqlident.QualifiedIdent(dialect, ref.Schema, ref.Name) +
		" WHERE " + condition + ") THEN 0 ELSE 1 END", nil
}

// byTable groups changes by table, in the order each table first appears.
func byTable(changes []Change) [][]Change {
	var tables [][]Change
	index := make(map[string]int)
	for _, change := range changes {
		at, seen := index[change.Table]
		if !seen {
			at = len(tables)
			index[change.Table] = at
			tables = append(tables, nil)
		}
		tables[at] = append(tables[at], change)
	}
	return tables
}

// scanTable counts the rows of every change of one table in one query, and
// returns the columns with a row the change would alter. Where the query
// fails, each column is read alone, so a value the declared type cannot hold
// is named with the server's error rather than ending the plan with it;
// unconvertible tells such a failure from any other.
func scanTable(
	ctx context.Context,
	read rowReader,
	dialect string,
	changes []Change,
	unconvertible conversionFailure,
) ([]planrefusal.RoundedValue, error) {
	ref, parsed := tableref.Parse(changes[0].Table)
	if !parsed {
		return nil, fmt.Errorf("read the values of %s: the table name %q does not parse", column(changes[0]), changes[0].Table)
	}
	from := " FROM " + sqlident.QualifiedIdent(dialect, ref.Schema, ref.Name)
	counts := make([]string, 0, len(changes))
	scanned := make([]Change, 0, len(changes))
	for _, change := range changes {
		condition, err := Condition(dialect, sqlident.Ident(dialect, change.Column), change)
		if err != nil {
			return nil, fmt.Errorf("read the values of %s: %w", column(change), err)
		}
		counts = append(counts, countOf(condition))
		scanned = append(scanned, change)
	}
	rows := make([]int64, len(scanned))
	targets := make([]any, len(scanned))
	for i := range rows {
		targets[i] = &rows[i]
	}
	err := read(ctx, "SELECT "+strings.Join(counts, ", ")+from, targets...)
	if err == nil {
		var rounded []planrefusal.RoundedValue
		for i, change := range scanned {
			if rows[i] > 0 {
				rounded = append(rounded, refusedValue(change, rows[i], ""))
			}
		}
		return rounded, nil
	}
	if ctx.Err() != nil {
		return nil, fmt.Errorf("read the values of %s: %w", tableref.Phrase(changes[0].Table), err)
	}
	// The table is read without a conversion first: an error there is not the
	// conversion's, and no column is to blame for it.
	var total int64
	if probe := read(ctx, "SELECT COUNT(*)"+from, &total); probe != nil {
		return nil, fmt.Errorf("read the values of %s: %w", tableref.Phrase(changes[0].Table), errors.Join(err, probe))
	}
	var refused []planrefusal.RoundedValue
	for i, change := range scanned {
		var count int64
		query := "SELECT " + counts[i] + from
		if err := read(ctx, query, &count); err != nil {
			// Only the server's refusal to convert a value is the type's to answer
			// for; a timeout or a lost connection is reported as what it is.
			if !unconvertible(ctx, read, query, err) {
				return nil, fmt.Errorf("read the values of %s: %w", column(change), err)
			}
			refused = append(refused, refusedValue(change, 0, err.Error()))
			continue
		}
		if count > 0 {
			refused = append(refused, refusedValue(change, count, ""))
		}
	}
	if len(refused) == 0 {
		return nil, fmt.Errorf("read the values of %s: %w", tableref.Phrase(changes[0].Table), err)
	}
	return refused, nil
}

// countOf is the aggregate that counts the rows where condition holds. The
// CASE writes its ELSE, which YQL requires: measured on YDB 26.2.1.14, the
// same count without it fails with "ELSE is required". Every built-in engine
// reads ELSE NULL as the CASE without one.
func countOf(condition string) string {
	return "COUNT(CASE WHEN " + condition + " THEN 1 ELSE NULL END)"
}

func refusedValue(change Change, rows int64, unconvertible string) planrefusal.RoundedValue {
	return planrefusal.RoundedValue{
		Table: change.Table, Column: change.Column,
		HeldType: change.HeldType, DeclaredType: change.DeclaredType,
		Rows: rows, Unconvertible: unconvertible, Unread: change.Unread,
		CodePageConversion: change.CodePageConversion,
	}
}

func refusal(dialect string, refused []planrefusal.RoundedValue, request string) error {
	described := make([]string, len(refused))
	rounding := false
	keep := ""
	losses := make(map[string]bool)
	engine := engineOf(dialect)
	operation := "type change"
	for i, value := range refused {
		change := Change{
			Table: value.Table, Column: value.Column, HeldType: value.HeldType, DeclaredType: value.DeclaredType, Unread: value.Unread,
			CodePageConversion: value.CodePageConversion,
		}
		if change.CodePageConversion {
			operation = "column change"
		}
		words := WordingOf(dialect, change)
		losses[words.Loss] = true
		name := column(change)
		types := value.HeldType + " to " + value.DeclaredType
		if reason := engine.UnreadReason(value.HeldType, value.DeclaredType); value.Unread && reason != "" {
			types += " (" + reason + ")"
		}
		if value.Unconvertible != "" {
			described[i] = fmt.Sprintf("%s from %s, where the server cannot convert a stored value to the new type: %s",
				name, types, value.Unconvertible)
			continue
		}
		rounding = true
		noun := "rows hold values"
		if value.Rows == 1 {
			noun = "row holds a value"
		}
		keep = cmp.Or(keep, words.Keep)
		described[i] = fmt.Sprintf("%s from %s, where %d %s %s", name, types, value.Rows, noun, words.Values)
	}
	how := "store values the new type keeps"
	if rounding && request != "" {
		how += ", or ask for the change with " + request
	}
	if keep != "" {
		how = keep + " or explicitly convert the values in a reviewed migration"
		if request != "" {
			how += ", or ask for the change with " + request
		}
	}
	loss := "rounds, cuts or removes part of a value"
	if len(losses) == 1 {
		for only := range losses {
			loss = only
		}
	}
	return errors.New("refusing a " + operation + " that " + loss + " while the table holds values it " +
		"would change: " + strings.Join(described, "; ") + ". Nothing was changed; " + how)
}

// Wording is how a message names what a change takes from a value, so the
// refusal, the warning and a migration file's comment name it alike.
type Wording struct {
	// Loss completes "a type change that".
	Loss string
	// Values completes "where 3 rows hold values".
	Values string
	// Result completes "the server", for a change made without a scan.
	Result string
	// Refused completes "the check refuses the migration while".
	Refused string
	// Zone reports a removed time zone or offset.
	Zone bool
	// Keep is the type a refusal asks to keep, for a change that takes
	// something from every non-NULL value, where no value the new type keeps
	// can be stored instead: "keep a zoned type". Empty for any other change.
	Keep string
	// KeepType is the type, or the types, a check of the change names for a
	// failed run to declare: "nchar(25) or nvarchar(25)". It is set where
	// Keep is and the remedy is a type that can be named, and is empty for a
	// removed zone, which no one type restores.
	KeepType string
}

// WordingOf is how a message names what change takes from a value on dialect
// ([Loss]). An unread conversion ([Change.Unread]) is named by the type Ptah
// reads no values of. A float under a decimal or an integer is named by its digits after
// the point, which is what the declared type keeps fewer of. A change the
// engine does not read as a loss, or one on a dialect nobody registered, is
// named by its zone where it removes one, and by its digits after the point
// otherwise.
func WordingOf(dialect string, change Change) Wording {
	if change.Unread {
		return Wording{
			Loss: "converts from or to a type Ptah reads no values of", Values: "that Ptah cannot tell the new type keeps",
			Result: "converts every non-NULL value by a rule Ptah does not read", Refused: "the column holds a non-NULL value",
			Keep: "keep the type the column holds", KeepType: change.HeldType,
		}
	}
	loss, loses := Loss(dialect, change)
	if !loses && change.DropsTimeZone() {
		loss = typechange.Loss{Temporal: true, Kind: typechange.LossTimeZone}
	}
	switch loss.Kind {
	case typechange.LossTimeZone:
		return Wording{
			Loss: "removes a time zone or offset", Values: "whose time zone or offset the new type removes",
			Result: "removes the zone or offset from every non-NULL value", Refused: "the column holds a non-NULL value",
			Zone: true, Keep: "keep a zoned type",
		}
	case typechange.LossSignificantDigits:
		return Wording{
			Loss:    "keeps fewer significant digits",
			Values:  "with more significant digits than the new type keeps, which the server rounds without an error",
			Result:  "rounds each value to the significant digits the new type keeps",
			Refused: "a row holds a value the server would round",
		}
	case typechange.LossTimeOfDay:
		return Wording{
			Loss:    "removes the time of day",
			Values:  "with a time of day other than midnight, which the server removes without an error",
			Result:  "removes the time of day from each value",
			Refused: "a row holds a time of day other than midnight",
		}
	case typechange.LossDate:
		return Wording{
			Loss: "removes the date", Values: "whose date the new type removes",
			Result: "removes the date from every non-NULL value", Refused: "the column holds a non-NULL value",
			Keep: "keep a type that holds the date", KeepType: change.HeldType,
		}
	case typechange.LossTimeAsNumber:
		return Wording{
			Loss:    "converts a time to a number",
			Values:  "the number does not keep, which the server rounds or cuts without an error",
			Result:  "converts each value to a number and rounds or cuts what the number does not keep",
			Refused: "a row holds a value the number would not keep",
		}
	case typechange.LossNumberAsTime:
		return Wording{
			Loss:    "converts a number to a time",
			Values:  "the time does not keep, which the server rounds or cuts without an error",
			Result:  "reads each value as a time and rounds or cuts what the time does not keep",
			Refused: "a row holds a value the time would not keep",
		}
	case typechange.LossCharacters:
		if change.CodePageConversion {
			return Wording{
				Loss:    "converts text to the code page of the destination collation",
				Values:  "whose text would change in the destination code page or length",
				Result:  "can replace characters the destination code page lacks or cut a value to fit",
				Refused: "a row holds text the destination cannot preserve",
			}
		}
		return Wording{
			Loss:    "keeps only the characters of the code page of the destination collation",
			Values:  "with a character the code page lacks, which the server replaces without an error",
			Result:  "replaces each character the code page lacks with another, such as ?",
			Refused: "a row holds a character the code page lacks",
		}
	case typechange.LossTimeText:
		return Wording{
			Loss: "writes each value as text in the session's language, cut to the length and to the code page " +
				"of the destination collation",
			Values: "whose text the new type does not hold, which the server cuts or replaces without an error",
			Result: "writes each value as text in the session's language, cut to the length, " +
				"with each character the code page lacks replaced by another, such as ?",
			Refused:  "a row holds a value whose text the new type would not keep",
			Keep:     "declare nchar(25) or nvarchar(25), which hold the text of any value in any language,",
			KeepType: "nchar(25) or nvarchar(25)",
		}
	case typechange.LossRange:
		return Wording{
			Loss:    "holds fewer values than the type the column holds",
			Values:  "outside the range of the new type, which the server stores as another value without an error",
			Result:  "stores each value outside the range of the new type as another value",
			Refused: "a row holds a value outside the range of the new type",
		}
	default:
		return Wording{
			Loss: "keeps fewer digits after the point", Values: "with more digits, which the server rounds or cuts without an error",
			Result: "rounds or cuts each value to the new digits", Refused: "a row holds a value the server would round or cut",
		}
	}
}

// Warn raises the run warning for each change planned without reading the
// rows, and writes the warning before the plan is shown. dialect names what
// each change takes from a value; an empty one names it by its types alone.
func Warn(ctx context.Context, dialect string, changes []Change) {
	for _, change := range changes {
		name := column(change)
		words := WordingOf(dialect, change)
		_ = rundiag.Warn(ctx, rundiag.Stream(ctx), rundiag.UnscannedRoundings, rundiag.Record{
			Key: name,
			Line: fmt.Sprintf("%s changes from %s to %s, which %s, without a scan of the values "+
				"the table holds: the server %s", name, change.HeldType, change.DeclaredType, words.Loss, words.Result),
			Attrs: []slog.Attr{slog.String("column", name)},
		})
	}
	rundiag.Settle(ctx, rundiag.UnscannedRoundings)
}

// column names the column of change in a message: `column "price" of table
// "orders"`.
func column(change Change) string {
	return fmt.Sprintf("column %q of %s", change.Column, tableref.Phrase(change.Table))
}
