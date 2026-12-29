// Package mssqlstorage owns SQL Server storage objects: filegroups and the
// files that hold their data, partition functions, and the partition schemes
// that map a function's partitions onto filegroups. It holds the desired and
// observed models with their codecs, the change and the operation, every
// stage's service, the Go annotation directives and the HCL blocks, which
// engine/builtin registers on the SQL Server target. No other target knows
// what a filegroup is.
//
// The PRIMARY filegroup belongs to every database. It is never declared,
// read, created or dropped here.
package mssqlstorage

import (
	"fmt"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
)

// Owner is the provider identity the bundled runtime registers this owner
// under.
const Owner = "ptah.run/mssql/storage"

// The object kinds this owner models.
const (
	// FilegroupKind identifies one rows filegroup and its data files.
	FilegroupKind schemaext.Kind = "ptah.run/mssql/filegroup"
	// FunctionKind identifies one partition function.
	FunctionKind schemaext.Kind = "ptah.run/mssql/partition-function"
	// SchemeKind identifies one partition scheme.
	SchemeKind schemaext.Kind = "ptah.run/mssql/partition-scheme"
)

// Kinds is every object kind of the owner, in the order a plan creates them:
// a scheme names filegroups and a function.
func Kinds() []schemaext.Kind { return []schemaext.Kind{FilegroupKind, FunctionKind, SchemeKind} }

// PrimaryFilegroup is the filegroup every database holds. A declaration of it
// is refused, and a read leaves it out.
const PrimaryFilegroup = "PRIMARY"

// File is one data file of a filegroup.
type File struct {
	// Name is the logical file name, unique in the database.
	Name string `json:"name"`
	// Path is the absolute physical path of the file on the server. A
	// declaration that leaves it empty places the file in the directory that
	// holds the database's primary data file, named
	// <database>_<file name>.ndf, read on the server when the statement runs.
	// A read always reports the path the server holds.
	Path string `json:"path,omitempty"`
}

// Filegroup is a rows filegroup and its data files, in declaration order.
type Filegroup struct {
	Name  string `json:"name"`
	Files []File `json:"files,omitempty"`
}

// PartitionFunction maps the values of one column onto partitions.
type PartitionFunction struct {
	Name string `json:"name"`
	// Input is the parameter type, such as int or datetime2(7). SQL Server
	// takes exactly one.
	Input string `json:"input"`
	// Range is RANGE LEFT or RANGE RIGHT, stored as LEFT or RIGHT. LEFT is
	// the default, and an empty value reads as LEFT.
	Range string `json:"range,omitempty"`
	// Values are the boundary values, in order, as SQL literals: 100,
	// N'm' or '2024-01-01'. The function has len(Values)+1 partitions.
	Values []string `json:"values,omitempty"`
}

// PartitionScheme maps the partitions of a function onto filegroups.
type PartitionScheme struct {
	Name     string `json:"name"`
	Function string `json:"function"`
	// Filegroups is one filegroup per partition, in partition order. A
	// single entry maps every partition to it, the ALL TO form; a list whose
	// entries are all the same is stored as that single entry.
	Filegroups []string `json:"filegroups"`
}

// The desired and observed representations of each object. A read reports
// the same fields a declaration states; the two differ in their codecs and in
// how a comparison treats a file path.
type (
	// DesiredFilegroup is a filegroup a declaration asks for.
	DesiredFilegroup Filegroup
	// ObservedFilegroup is a filegroup a read found.
	ObservedFilegroup Filegroup
	// DesiredFunction is a partition function a declaration asks for.
	DesiredFunction PartitionFunction
	// ObservedFunction is a partition function a read found.
	ObservedFunction PartitionFunction
	// DesiredScheme is a partition scheme a declaration asks for.
	DesiredScheme PartitionScheme
	// ObservedScheme is a partition scheme a read found.
	ObservedScheme PartitionScheme
)

// Kind returns the owned identity.
func (*DesiredFilegroup) Kind() schemaext.Kind { return FilegroupKind }

// Kind returns the owned identity.
func (*ObservedFilegroup) Kind() schemaext.Kind { return FilegroupKind }

// Kind returns the owned identity.
func (*DesiredFunction) Kind() schemaext.Kind { return FunctionKind }

// Kind returns the owned identity.
func (*ObservedFunction) Kind() schemaext.Kind { return FunctionKind }

// Kind returns the owned identity.
func (*DesiredScheme) Kind() schemaext.Kind { return SchemeKind }

// Kind returns the owned identity.
func (*ObservedScheme) Kind() schemaext.Kind { return SchemeKind }

func (f Filegroup) clone() Filegroup {
	f.Files = slices.Clone(f.Files)
	return f
}

func (f PartitionFunction) clone() PartitionFunction {
	f.Values = slices.Clone(f.Values)
	return f
}

func (s PartitionScheme) clone() PartitionScheme {
	s.Filegroups = slices.Clone(s.Filegroups)
	return s
}

func (f Filegroup) equal(other Filegroup) bool {
	return f.Name == other.Name && slices.Equal(f.Files, other.Files)
}

func (f PartitionFunction) equal(other PartitionFunction) bool {
	return f.Name == other.Name && f.Input == other.Input && f.Range == other.Range && slices.Equal(f.Values, other.Values)
}

func (s PartitionScheme) equal(other PartitionScheme) bool {
	return s.Name == other.Name && s.Function == other.Function && slices.Equal(s.Filegroups, other.Filegroups)
}

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredFilegroup) Clone() schemaext.Value {
	if v == nil {
		return (*DesiredFilegroup)(nil)
	}
	return new(DesiredFilegroup(Filegroup(*v).clone()))
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedFilegroup) Clone() schemaext.Value {
	if v == nil {
		return (*ObservedFilegroup)(nil)
	}
	return new(ObservedFilegroup(Filegroup(*v).clone()))
}

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredFunction) Clone() schemaext.Value {
	if v == nil {
		return (*DesiredFunction)(nil)
	}
	return new(DesiredFunction(PartitionFunction(*v).clone()))
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedFunction) Clone() schemaext.Value {
	if v == nil {
		return (*ObservedFunction)(nil)
	}
	return new(ObservedFunction(PartitionFunction(*v).clone()))
}

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredScheme) Clone() schemaext.Value {
	if v == nil {
		return (*DesiredScheme)(nil)
	}
	return new(DesiredScheme(PartitionScheme(*v).clone()))
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedScheme) Clone() schemaext.Value {
	if v == nil {
		return (*ObservedScheme)(nil)
	}
	return new(ObservedScheme(PartitionScheme(*v).clone()))
}

// Equal compares declarations field by field.
func (v *DesiredFilegroup) Equal(other schemaext.Value) bool {
	w, ok := other.(*DesiredFilegroup)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return Filegroup(*v).equal(Filegroup(*w))
}

// Equal compares observations field by field.
func (v *ObservedFilegroup) Equal(other schemaext.Value) bool {
	w, ok := other.(*ObservedFilegroup)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return Filegroup(*v).equal(Filegroup(*w))
}

// Equal compares declarations field by field.
func (v *DesiredFunction) Equal(other schemaext.Value) bool {
	w, ok := other.(*DesiredFunction)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return PartitionFunction(*v).equal(PartitionFunction(*w))
}

// Equal compares observations field by field.
func (v *ObservedFunction) Equal(other schemaext.Value) bool {
	w, ok := other.(*ObservedFunction)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return PartitionFunction(*v).equal(PartitionFunction(*w))
}

// Equal compares declarations field by field.
func (v *DesiredScheme) Equal(other schemaext.Value) bool {
	w, ok := other.(*DesiredScheme)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return PartitionScheme(*v).equal(PartitionScheme(*w))
}

// Equal compares observations field by field.
func (v *ObservedScheme) Equal(other schemaext.Value) bool {
	w, ok := other.(*ObservedScheme)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return PartitionScheme(*v).equal(PartitionScheme(*w))
}

// Canonical returns the scheme with a list of one repeated filegroup stored
// as that one entry, the form [PartitionScheme.Filegroups] keys on.
func (s PartitionScheme) Canonical() PartitionScheme {
	s = s.clone()
	if len(s.Filegroups) > 1 && !slices.ContainsFunc(s.Filegroups[1:], func(name string) bool { return name != s.Filegroups[0] }) {
		s.Filegroups = s.Filegroups[:1]
	}
	return s
}

// Canonical returns the function with its range in upper case, LEFT for an
// empty one, and its input type in the spelling a read reports; see
// [CanonicalType].
func (f PartitionFunction) Canonical() PartitionFunction {
	f = f.clone()
	f.Range = strings.ToUpper(strings.TrimSpace(f.Range))
	if f.Range == "" {
		f.Range = "LEFT"
	}
	f.Input = CanonicalType(f.Input)
	return f
}

// defaultLengths is the length or precision SQL Server gives a type written
// without one: datetime2, time and datetimeoffset keep seven fractional
// digits, decimal and numeric are (18,0), and a character or binary type is
// one long.
var defaultLengths = map[string]string{
	"datetime2": "(7)", "time": "(7)", "datetimeoffset": "(7)", "decimal": "(18,0)", "numeric": "(18,0)",
	"char": "(1)", "nchar": "(1)", "varchar": "(1)", "nvarchar": "(1)", "binary": "(1)", "varbinary": "(1)",
}

// CanonicalType spells a partition function's input type the way a read
// reports it: lower case, no spaces, and the length or precision SQL Server
// gives a type written without one, so a declared datetime2 is the
// datetime2(7) the server holds.
func CanonicalType(input string) string {
	spelled := strings.ToLower(strings.Join(strings.Fields(input), ""))
	base, args, sized := strings.Cut(spelled, "(")
	switch base {
	case "integer":
		base = "int"
	case "dec":
		base = "decimal"
	case "float":
		if bits, err := strconv.Atoi(strings.TrimSuffix(args, ")")); sized && strings.HasSuffix(args, ")") && err == nil && bits > 0 && bits <= 53 {
			if bits <= 24 {
				return "real"
			}
			return "float"
		}
	}
	if sized {
		if (base == "decimal" || base == "numeric") && !strings.Contains(args, ",") && strings.HasSuffix(args, ")") {
			args = strings.TrimSuffix(args, ")") + ",0)"
		}
		return base + "(" + args
	}
	spelled = base
	if suffix, found := defaultLengths[spelled]; found {
		return spelled + suffix
	}
	return spelled
}

// BoundaryText is a boundary value without its literal syntax: the N prefix
// and the quotes of a string or date literal are removed and a doubled quote
// is read as one. A comparison compares boundaries by it, so N'm' and 'm' are
// one boundary and so are 100 and '100'.
func BoundaryText(value string) string {
	text := strings.TrimSpace(value)
	if len(text) >= 3 && (text[0] == 'N' || text[0] == 'n') && text[1] == '\'' {
		text = text[1:]
	}
	if len(text) >= 2 && text[0] == '\'' && text[len(text)-1] == '\'' {
		text = strings.ReplaceAll(text[1:len(text)-1], "''", "'")
	}
	return text
}

// SameBoundary reports whether a and b are one boundary value of a partition
// function whose parameter type is input, a type CanonicalType has spelled.
//
// SQL Server stores a boundary as a value of that type and reports it in its
// own spelling, so a declaration compared as text would differ from every
// read: 1.5 comes back from a decimal(10,2) parameter as 1.50, and '2024-01-01'
// from a datetime2 one as 2024-01-01T00:00:00. Exact numbers compare as rationals. A float uses its binary precision.
// A date or time compares as an instant after [BoundaryText]. A value
// either side cannot parse as its type is compared as text.
func SameBoundary(input, a, b string) bool {
	input = CanonicalType(input)
	return boundaryKey(input, a) == boundaryKey(input, b)
}

// Validation and comparison must agree on duplicates. Normalize both
// declared and observed values using the precision of the input type.
func boundaryKey(input, value string) string {
	text := BoundaryText(value)
	base, _, _ := strings.Cut(input, "(")
	switch base {
	case "float", "real":
		bits := 64
		if base == "real" {
			bits = 32
		}
		if number, err := strconv.ParseFloat(text, bits); err == nil {
			if number == 0 {
				return "0"
			}
			return strconv.FormatFloat(number, 'g', -1, bits)
		}
	case "tinyint", "smallint", "int", "bigint", "decimal", "numeric", "money", "smallmoney":
		if n, ok := new(big.Rat).SetString(text); ok {
			return n.RatString()
		}
	case "date", "datetime", "datetime2", "smalldatetime", "datetimeoffset", "time":
		if instant, ok := boundaryInstant(text); ok {
			if base == "datetime" {
				// DATETIME stores 300 ticks per second. The last tick can
				// round into the next day.
				ticks := (int64(instant.Nanosecond())*300 + 500000000) / 1000000000
				instant = instant.Truncate(time.Second).Add(time.Duration(ticks) * time.Second / 300)
			}
			return instant.UTC().Format(time.RFC3339Nano)
		}
	case "char", "nchar":
		return strings.TrimRight(text, " ")
	case "uniqueidentifier":
		return strings.ToUpper(text)
	}
	return text
}

// boundaryLayouts are the date and time spellings a boundary is written in:
// the ISO 8601 forms SQL Server reports, with a T or a space between date and
// time, the unseparated date SQL Server also reads, and a time of day alone.
var boundaryLayouts = []string{
	"2006-01-02T15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999 -07:00",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04",
	"2006-01-02 15:04",
	"2006-01-02",
	"20060102",
	"15:04:05.999999999",
	"15:04",
}

// boundaryInstant reads text as a date and time in one of boundaryLayouts.
func boundaryInstant(text string) (time.Time, bool) {
	for _, layout := range boundaryLayouts {
		if instant, err := time.Parse(layout, text); err == nil {
			return instant, true
		}
	}
	return time.Time{}, false
}

// Ref is the identity of a storage object of kind, named as written.
func Ref(kind schemaext.Kind, name string) objectidentity.ID {
	return objectidentity.ID{Kind: objectidentity.Kind(kind), Name: objectidentity.Part{Source: name, Normalized: name}}
}

// RefWith is the identity of a storage object under semantics, the
// identifier rules of a connection: the name compared as the database
// compares a table name, without trailing spaces where the database ignores
// them. A comparison and a plan key an object by it.
func RefWith(semantics identifier.Semantics, kind schemaext.Kind, name string) objectidentity.ID {
	return objectidentity.ID{Kind: objectidentity.Kind(kind), Name: objectidentity.Part{Source: name, Normalized: key(semantics, name)}}
}

func key(semantics identifier.Semantics, name string) string {
	compared := name
	if semantics.TrailingSpacesIgnored {
		compared = strings.TrimRight(name, " ")
	}
	return semantics.TableIdentityKey(compared)
}

// ValidateRef requires an identity [Ref] gives an object of this owner.
func ValidateRef(ref objectidentity.ID) error {
	if !slices.Contains(Kinds(), schemaext.Kind(ref.Kind)) || ref.Name.Normalized == "" || !ref.Schema.Empty() {
		return fmt.Errorf("%w: invalid SQL Server storage identity %v", schemaext.ErrInvalidValue, ref)
	}
	return nil
}

// declared binds a declared object to SQL Server: a storage object is a SQL
// Server object, so a schema rendered or planned for another target leaves it
// out rather than refusing it.
func declared(kind schemaext.Kind, name string, value schemaext.Value) schemaext.Object {
	return schemaext.Object{Ref: Ref(kind, name), Value: value, Targets: []string{platform.SQLServer}}
}

// DeclaredFilegroup records one filegroup a source declares.
func DeclaredFilegroup(value DesiredFilegroup) schemaext.Object {
	return declared(FilegroupKind, value.Name, value.Clone())
}

// DeclaredFunction records one partition function a source declares.
func DeclaredFunction(value DesiredFunction) schemaext.Object {
	return declared(FunctionKind, value.Name, value.Clone())
}

// DeclaredScheme records one partition scheme a source declares.
func DeclaredScheme(value DesiredScheme) schemaext.Object {
	return declared(SchemeKind, value.Name, value.Clone())
}

// ObservedObject records one storage object a read found.
func ObservedObject(value schemaext.Value) (schemaext.Object, error) {
	if err := validateValue(value); err != nil {
		return schemaext.Object{}, err
	}
	return schemaext.Object{Ref: Ref(value.Kind(), nameOf(value)), Value: value.Clone()}, nil
}

func nameOf(value schemaext.Value) string {
	switch typed := value.(type) {
	case *DesiredFilegroup:
		return typed.Name
	case *ObservedFilegroup:
		return typed.Name
	case *DesiredFunction:
		return typed.Name
	case *ObservedFunction:
		return typed.Name
	case *DesiredScheme:
		return typed.Name
	case *ObservedScheme:
		return typed.Name
	default:
		return ""
	}
}

// ValidateDesired validates a declared value of any kind of this owner: a
// filegroup, a partition function or a partition scheme. Any other value, an
// observation included, is refused with schemaext.ErrInvalidValue.
func ValidateDesired(value schemaext.Value) error {
	if !isDesired(value) {
		return fmt.Errorf("%w: expected a declared SQL Server storage value, got %T", schemaext.ErrInvalidValue, value)
	}
	return validateValue(value)
}

// validateValue validates any value of this owner in either representation.
func validateValue(value schemaext.Value) error {
	switch typed := value.(type) {
	case *DesiredFilegroup:
		return ValidateDesiredFilegroup(typed)
	case *ObservedFilegroup:
		return ValidateObservedFilegroup(typed)
	case *DesiredFunction:
		return ValidateDesiredFunction(typed)
	case *ObservedFunction:
		return ValidateObservedFunction(typed)
	case *DesiredScheme:
		return ValidateDesiredScheme(typed)
	case *ObservedScheme:
		return ValidateObservedScheme(typed)
	default:
		return fmt.Errorf("%w: unexpected SQL Server storage value %T", schemaext.ErrInvalidValue, value)
	}
}

// ValidateDesiredFilegroup refuses nil and a filegroup SQL Server cannot
// create; see [ValidateFilegroup].
func ValidateDesiredFilegroup(v *DesiredFilegroup) error {
	if v == nil {
		return invalid(FilegroupKind, schemaext.Desired, fmt.Errorf("%w: nil filegroup declaration", schemaext.ErrInvalidValue))
	}
	return invalid(FilegroupKind, schemaext.Desired, ValidateFilegroup(Filegroup(*v)))
}

// ValidateObservedFilegroup refuses nil and a filegroup SQL Server cannot
// report; see [ValidateFilegroup].
func ValidateObservedFilegroup(v *ObservedFilegroup) error {
	if v == nil {
		return invalid(FilegroupKind, schemaext.Observed, fmt.Errorf("%w: nil filegroup observation", schemaext.ErrInvalidValue))
	}
	return invalid(FilegroupKind, schemaext.Observed, ValidateFilegroup(Filegroup(*v)))
}

// ValidateFilegroup refuses a filegroup without a name, the PRIMARY
// filegroup, a file without a name, two files of one name, and a path that is
// not absolute. Errors wrap schemaext.ErrInvalidValue.
func ValidateFilegroup(f Filegroup) error {
	if err := validName("filegroup", f.Name); err != nil {
		return err
	}
	if strings.EqualFold(strings.TrimSpace(f.Name), PrimaryFilegroup) {
		return fmt.Errorf("%w: the PRIMARY filegroup belongs to every database; it is not declared", schemaext.ErrInvalidValue)
	}
	seen := make(map[string]bool, len(f.Files))
	for _, file := range f.Files {
		if err := validName("file of filegroup "+f.Name, file.Name); err != nil {
			return err
		}
		loose := strings.ToLower(strings.TrimRight(file.Name, " "))
		if seen[loose] {
			return fmt.Errorf("%w: filegroup %q names file %q twice", schemaext.ErrInvalidValue, f.Name, file.Name)
		}
		seen[loose] = true
		if err := schemaext.ValidText("file path", file.Path); err != nil {
			return err
		}
		if file.Path != "" && !absolutePath(file.Path) {
			return fmt.Errorf("%w: file %q of filegroup %q has path %q, which is not absolute; give an absolute path "+
				"on the server, or none to place the file beside the database's primary data file",
				schemaext.ErrInvalidValue, file.Name, f.Name, file.Path)
		}
	}
	return nil
}

// absolutePath reports a path SQL Server reads as absolute on Linux or on
// Windows: a leading slash, a UNC share, or a drive letter. The rule does not
// depend on the machine that runs Ptah.
func absolutePath(path string) bool {
	switch {
	case strings.HasPrefix(path, "/"), strings.HasPrefix(path, `\\`):
		return true
	case len(path) >= 3 && path[1] == ':' && (path[2] == '\\' || path[2] == '/'):
		letter := path[0] | 0x20
		return letter >= 'a' && letter <= 'z'
	default:
		return false
	}
}

// ValidateDesiredFunction refuses nil and a function SQL Server cannot
// create; see [ValidateFunction].
func ValidateDesiredFunction(v *DesiredFunction) error {
	if v == nil {
		return invalid(FunctionKind, schemaext.Desired, fmt.Errorf("%w: nil partition function declaration", schemaext.ErrInvalidValue))
	}
	return invalid(FunctionKind, schemaext.Desired, ValidateFunction(PartitionFunction(*v)))
}

// ValidateObservedFunction refuses nil and a function SQL Server cannot
// report; see [ValidateFunction].
func ValidateObservedFunction(v *ObservedFunction) error {
	if v == nil {
		return invalid(FunctionKind, schemaext.Observed, fmt.Errorf("%w: nil partition function observation", schemaext.ErrInvalidValue))
	}
	return invalid(FunctionKind, schemaext.Observed, ValidateFunction(PartitionFunction(*v)))
}

// ValidateFunction refuses a function without a name or an input type, a
// range other than LEFT or RIGHT, an empty boundary value, and two boundary
// values that are one. Errors wrap schemaext.ErrInvalidValue.
func ValidateFunction(f PartitionFunction) error {
	if err := validName("partition function", f.Name); err != nil {
		return err
	}
	if err := schemaext.ValidText("partition function input type", f.Input); err != nil {
		return err
	}
	if strings.TrimSpace(f.Input) == "" {
		return fmt.Errorf("%w: partition function %q needs an input type", schemaext.ErrInvalidValue, f.Name)
	}
	if strings.ContainsAny(f.Input, ";'\"[]-/*") {
		return fmt.Errorf("%w: partition function %q has input type %q, which is not a type name", schemaext.ErrInvalidValue, f.Name, f.Input)
	}
	switch strings.ToUpper(strings.TrimSpace(f.Range)) {
	case "", "LEFT", "RIGHT":
	default:
		return fmt.Errorf("%w: partition function %q has range %q; SQL Server takes LEFT or RIGHT", schemaext.ErrInvalidValue, f.Name, f.Range)
	}
	seen := make(map[string]bool, len(f.Values))
	for _, value := range f.Values {
		if err := schemaext.ValidText("partition function boundary value", value); err != nil {
			return err
		}
		text := boundaryKey(CanonicalType(f.Input), value)
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("%w: partition function %q has an empty boundary value", schemaext.ErrInvalidValue, f.Name)
		}
		if !literal(value) {
			return fmt.Errorf("%w: partition function %q has boundary value %q, which is not a number or a quoted literal",
				schemaext.ErrInvalidValue, f.Name, value)
		}
		if seen[text] {
			return fmt.Errorf("%w: partition function %q names boundary value %s twice", schemaext.ErrInvalidValue, f.Name, value)
		}
		seen[text] = true
	}
	return nil
}

// literal reports a boundary value a statement can carry as written: a
// number, or one quoted string with an optional N prefix and every inner quote
// doubled. Anything else would be SQL text inside a CREATE PARTITION FUNCTION.
func literal(value string) bool {
	text := strings.TrimSpace(value)
	if text == "" {
		return false
	}
	if text[0] == 'N' || text[0] == 'n' {
		text = text[1:]
	}
	if len(text) >= 2 && text[0] == '\'' && text[len(text)-1] == '\'' {
		return !strings.Contains(strings.ReplaceAll(text[1:len(text)-1], "''", ""), "'")
	}
	if text != strings.TrimSpace(value) {
		return false
	}
	return numberLiteral.MatchString(text)
}

// CONVERT style 3 prints a floating-point boundary in scientific notation.
var numberLiteral = regexp.MustCompile("^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$")

// ValidateDesiredScheme refuses nil and a scheme SQL Server cannot create;
// see [ValidateScheme].
func ValidateDesiredScheme(v *DesiredScheme) error {
	if v == nil {
		return invalid(SchemeKind, schemaext.Desired, fmt.Errorf("%w: nil partition scheme declaration", schemaext.ErrInvalidValue))
	}
	return invalid(SchemeKind, schemaext.Desired, ValidateScheme(PartitionScheme(*v)))
}

// ValidateObservedScheme refuses nil and a scheme SQL Server cannot report;
// see [ValidateScheme].
func ValidateObservedScheme(v *ObservedScheme) error {
	if v == nil {
		return invalid(SchemeKind, schemaext.Observed, fmt.Errorf("%w: nil partition scheme observation", schemaext.ErrInvalidValue))
	}
	return invalid(SchemeKind, schemaext.Observed, ValidateScheme(PartitionScheme(*v)))
}

// ValidateScheme refuses a scheme without a name, a function or a
// filegroup. How many filegroups a scheme needs depends on its function, and
// a comparison, which sees both, checks it. Errors wrap
// schemaext.ErrInvalidValue.
func ValidateScheme(s PartitionScheme) error {
	if err := validName("partition scheme", s.Name); err != nil {
		return err
	}
	if err := validName("partition function of scheme "+s.Name, s.Function); err != nil {
		return err
	}
	if len(s.Filegroups) == 0 {
		return fmt.Errorf("%w: partition scheme %q maps its partitions to no filegroup", schemaext.ErrInvalidValue, s.Name)
	}
	for _, filegroup := range s.Filegroups {
		if err := validName("filegroup of partition scheme "+s.Name, filegroup); err != nil {
			return err
		}
	}
	return nil
}

// validName refuses an empty name, text that is not valid UTF-8 or holds a
// NUL, and a name longer than a sysname.
func validName(field, name string) error {
	if err := schemaext.ValidText(field+" name", name); err != nil {
		return err
	}
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: a %s needs a name", schemaext.ErrInvalidValue, field)
	}
	if len([]rune(name)) > 128 {
		return fmt.Errorf("%w: %s name %q is longer than 128 characters", schemaext.ErrInvalidValue, field, name)
	}
	return nil
}

func invalid(kind schemaext.Kind, representation schemaext.Representation, err error) error {
	if err == nil {
		return nil
	}
	return &schemaext.InvalidModelError{Kind: kind, Representation: representation, Message: err.Error()}
}

// loose is a name without its case and its trailing spaces. SQL Server keeps
// two names apart that differ in more than that under every collation, so it
// orders objects and checks that two operands of a change can be one object;
// it keys nothing, since under a case-sensitive collation [A] and [a] are two
// filegroups.
func loose(value string) string { return strings.ToLower(strings.TrimRight(value, " ")) }
