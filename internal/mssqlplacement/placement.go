// Package mssqlplacement owns where a SQL Server table or index stores its
// rows: on a filegroup, `ON [fg]`, or spread over the filegroups of a
// partition scheme by one column, `ON [ps]([column])`. It holds the desired
// and observed placement with their codecs, the Go attribute that declares
// it, and the conversion and comparison services, which engine/builtin
// registers as a provider of its own on the SQL Server target. The SQL Server
// renderer writes the clause into CREATE TABLE and CREATE INDEX.
//
// A table's placement is the data space of its heap or clustered index, and
// an index's the data space of that index. The reader reports a placement
// other than the PRIMARY filegroup; a table or an index without a value is
// on PRIMARY.
//
// Moving an existing table or index to another data space rebuilds it with
// every row, so a changed placement is refused by name rather than planned.
package mssqlplacement

import (
	"encoding/json"
	"fmt"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
)

// Owner is the provider identity under which the bundled runtime registers
// table and index placement.
const Owner = "ptah.run/mssql/placement"

// Kind identifies the placement of one SQL Server table or index. A table
// holds it in its own facets, and an index in the index's.
const Kind schemaext.Kind = "ptah.run/mssql/placement"

// Primary is the filegroup every database has, where a table or an index
// without a placement is stored.
const Primary = "PRIMARY"

// Placement is the data space a table or an index stores its rows on.
type Placement struct {
	// DataSpace names a filegroup or a partition scheme.
	DataSpace string `json:"data_space"`
	// Column names the partition column when DataSpace is a partition
	// scheme, and is empty for a filegroup.
	Column string `json:"column,omitempty"`
}

// Validate refuses a placement without a data space, and a name SQL Server
// cannot take. The Go annotation has a separate spelling restriction.
func (p Placement) Validate() error {
	if err := validName("data space", p.DataSpace); err != nil {
		return err
	}
	if p.Column != "" {
		return validName("partition column", p.Column)
	}
	return nil
}

// Same reports whether p and other place rows on one data space by one
// column. SQL Server compares the names under the database collation, which
// is case-insensitive by default, so the comparison ignores case.
func (p Placement) Same(other Placement) bool {
	return strings.EqualFold(p.DataSpace, other.DataSpace) && strings.EqualFold(p.Column, other.Column)
}

// Spelling is the placement as the `on` attribute writes it: the data space,
// followed by the partition column in parentheses.
func (p Placement) Spelling() string {
	if p.Column == "" {
		return p.DataSpace
	}
	return p.DataSpace + "(" + p.Column + ")"
}

// Parse reads the `on` attribute: `fg` or `ps(column)`. Surrounding spaces
// are ignored. An error wraps schemaext.ErrInvalidValue and comes with the
// zero placement.
func Parse(text string) (Placement, error) {
	placement, err := parse(text)
	if err != nil {
		return Placement{}, err
	}
	return placement, nil
}

func parse(text string) (Placement, error) {
	written := strings.TrimSpace(text)
	open := strings.IndexByte(written, '(')
	if open < 0 {
		placement := Placement{DataSpace: written}
		return placement, placement.validateAnnotation()
	}
	if !strings.HasSuffix(written, ")") {
		return Placement{}, fmt.Errorf("%w: SQL Server placement %q opens a partition column it does not close", schemaext.ErrInvalidValue, text)
	}
	placement := Placement{
		DataSpace: strings.TrimSpace(written[:open]),
		Column:    strings.TrimSpace(written[open+1 : len(written)-1]),
	}
	if placement.Column == "" {
		return Placement{}, fmt.Errorf("%w: SQL Server placement %q names no partition column", schemaext.ErrInvalidValue, text)
	}
	return placement, placement.validateAnnotation()
}

func validName(label, name string) error {
	switch {
	case strings.TrimSpace(name) == "":
		return fmt.Errorf("%w: a SQL Server placement needs a %s", schemaext.ErrInvalidValue, label)
	case len([]rune(name)) > 128:
		return fmt.Errorf("%w: SQL Server %s %q is longer than 128 characters", schemaext.ErrInvalidValue, label, name)
	default:
		return schemaext.ValidText(label, name)
	}
}

func (p Placement) validateAnnotation() error {
	if err := p.Validate(); err != nil {
		return err
	}
	if err := annotationName("data space", p.DataSpace); err != nil {
		return err
	}
	return annotationName("partition column", p.Column)
}

func annotationName(label, name string) error {
	switch {
	case name != strings.TrimSpace(name) || strings.ContainsAny(name, "()[],\"'"):
		return fmt.Errorf("%w: SQL Server %s %q has a character a placement cannot spell", schemaext.ErrInvalidValue, label, name)
	default:
		return nil
	}
}

// Holds reports whether subject is an object that holds a placement: a named
// table or a named index.
func Holds(subject objectidentity.ID) bool {
	switch subject.Kind {
	case objectidentity.KindTable, objectidentity.KindIndex:
		return !subject.Name.Empty()
	default:
		return false
	}
}

// Desired is the placement a declaration states for one table or index.
type Desired struct {
	Placement
}

// Observed is the placement a read found a table or an index on.
type Observed struct {
	Placement
}

// Kind returns the owned identity.
func (*Desired) Kind() schemaext.Kind { return Kind }

// Kind returns the owned identity.
func (*Observed) Kind() schemaext.Kind { return Kind }

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *Desired) Clone() schemaext.Value {
	if v == nil {
		return (*Desired)(nil)
	}
	return new(*v)
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *Observed) Clone() schemaext.Value {
	if v == nil {
		return (*Observed)(nil)
	}
	return new(*v)
}

// Equal compares declarations field by field.
func (v *Desired) Equal(other schemaext.Value) bool {
	w, ok := other.(*Desired)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// Equal compares observations field by field.
func (v *Observed) Equal(other schemaext.Value) bool {
	w, ok := other.(*Observed)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// ValidateDesired refuses nil and an invalid placement. Errors are
// schemaext.InvalidModelError values wrapping schemaext.ErrInvalidValue.
func ValidateDesired(v *Desired) error {
	if v == nil {
		return validation(schemaext.Desired, fmt.Errorf("%w: nil SQL Server placement declaration", schemaext.ErrInvalidValue))
	}
	return validation(schemaext.Desired, v.Validate())
}

// ValidateObserved refuses nil and an invalid placement.
func ValidateObserved(v *Observed) error {
	if v == nil {
		return validation(schemaext.Observed, fmt.Errorf("%w: nil SQL Server placement observation", schemaext.ErrInvalidValue))
	}
	return validation(schemaext.Observed, v.Validate())
}

func validation(representation schemaext.Representation, err error) error {
	if err == nil {
		return nil
	}
	return &schemaext.InvalidModelError{Kind: Kind, Representation: representation, Message: err.Error()}
}

// Declared is facets holding a declaration of placement, scoped to SQL
// Server, the one target that stores rows on a filegroup.
func Declared(placement Placement) (schemaext.Facets, error) {
	value := &Desired{Placement: placement}
	if err := ValidateDesired(value); err != nil {
		return schemaext.Facets{}, err
	}
	facets, err := schemaext.NewFacets(value)
	if err != nil {
		return schemaext.Facets{}, err
	}
	return facets.WithTargetScope(Kind, platform.SQLServer)
}

// WithObserved adds an observation of placement to facets, without mutating
// them. A placement on PRIMARY adds nothing, since an object without a value
// is there.
func WithObserved(facets schemaext.Facets, placement Placement) (schemaext.Facets, error) {
	if placement.Column == "" && strings.EqualFold(placement.DataSpace, Primary) {
		return facets, nil
	}
	value := &Observed{Placement: placement}
	if err := ValidateObserved(value); err != nil {
		return schemaext.Facets{}, err
	}
	return facets.With(value)
}

// Of reads the placement either representation states in facets. The
// boolean reports whether facets held a value; without one the placement is
// PRIMARY. An invalid value wraps schemaext.ErrInvalidValue.
func Of(facets schemaext.Facets) (Placement, bool, error) {
	value, found, err := facets.Get(Kind)
	if err != nil || !found {
		return Placement{DataSpace: Primary}, false, err
	}
	switch typed := value.(type) {
	case *Desired:
		return typed.Placement, true, ValidateDesired(typed)
	case *Observed:
		return typed.Placement, true, ValidateObserved(typed)
	default:
		return Placement{}, true, fmt.Errorf("%w: SQL Server placement has unexpected type %T", schemaext.ErrInvalidValue, value)
	}
}

// ValidateFacets refuses facets of a SQL Server table or index that hold a
// kind other than the placement, with an error wrapping
// ptaherr.ErrUnsupportedFeature, and an invalid placement, with one wrapping
// schemaext.ErrInvalidValue.
func ValidateFacets(facets schemaext.Facets) error {
	for _, kind := range facets.Kinds() {
		if kind != Kind {
			return fmt.Errorf("%w: feature facet %q is not registered for target %q", ptaherr.ErrUnsupportedFeature, kind, platform.SQLServer)
		}
	}
	_, _, err := Of(facets)
	return err
}

const wireDefinition = `{"type":"object","required":["data_space"],"additionalProperties":false,` +
	`"properties":{"data_space":{"type":"string","minLength":1,"maxLength":128},"column":{"type":"string","maxLength":128}}}`

var placementShape = schemaext.ObjectShape{Name: "SQL Server placement", Allowed: []string{"data_space", "column"}, Required: []string{"data_space"}}

func shape(data json.RawMessage) error {
	_, err := schemaext.DecodeObject(data, placementShape)
	return err
}

// Codecs returns independent version-one desired and observed codecs.
// Unknown fields, null, duplicate keys and an invalid placement are refused.
func Codecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*Desired]{Prototype: &Desired{}, Representation: schemaext.Desired, Version: 1,
			Definition: json.RawMessage(wireDefinition), Shape: shape, Validate: ValidateDesired}.Codec(),
		schemaext.ModelCodec[*Observed]{Prototype: &Observed{}, Representation: schemaext.Observed, Version: 1,
			Definition: json.RawMessage(wireDefinition), Shape: shape, Validate: ValidateObserved}.Codec(),
	}
}

var coverageSource = schemaext.OwnedCoverageSource(Owner, Codecs)

// Coverage records what a source knows about the placement of its tables and
// indexes.
func Coverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	return coverageSource(Kind, representation, knowledge, subjects)
}
