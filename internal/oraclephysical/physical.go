// Package oraclephysical owns the physical attributes an Oracle table and an
// Oracle index are created with: PCTFREE, the share of each block kept free
// for rows to grow into, and INITRANS, the transaction entries each block
// starts with. It holds the desired and observed values with their codecs,
// the change a comparison reports, the operation a plan writes, the SQL a
// schema file spells them in, and every stage's service, which engine/builtin
// registers as a provider of its own on the oracle target.
//
// Measured on Oracle AI Database 26ai Free 23.26.3, USER_TABLES and
// USER_INDEXES hold both values, and a table or an index created without them
// holds the server's defaults: PCTFREE 10 and INITRANS 1 on a table, PCTFREE
// 10 and INITRANS 2 on an index. A value equal to the default is left out on
// both sides, so a schema file that does not write it compares clean against
// a database that holds it.
//
// `ALTER TABLE t PCTFREE n` changes the value for new blocks only, so a plan
// changes a table's values with `ALTER TABLE t MOVE ONLINE PCTFREE n INITRANS
// m`, which rewrites every block, and an index's with `ALTER INDEX i REBUILD
// ONLINE PCTFREE n INITRANS m`. The plan says so in a note, because a move
// takes time and space on a large table.
//
// PCTUSED, MAXTRANS and the STORAGE clause belong to the same Oracle clause
// and are not modeled: a schema file that writes one is refused by name
// rather than read without it.
package oraclephysical

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// Owner is the provider identity under which the bundled runtime registers
// the Oracle physical attributes.
const Owner = "ptah.run/oracle/physical"

// Kind identifies the physical attributes of one Oracle table or index. A
// table holds them in its own facets, and an index in the index's.
const Kind schemaext.Kind = "ptah.run/oracle/physical-attributes"

// The bounds Oracle takes for each attribute: PCTFREE 0 to 99, and INITRANS 1
// to 255, or 2 to 255 on an index. Oracle Free 23.26.3 answers `CREATE INDEX
// ... INITRANS 1` with ORA-02207, invalid INITRANS option value.
const (
	maxPctFree       = 99
	minIniTrans      = 1
	minIndexIniTrans = 2
	maxIniTrans      = 255
)

// Attributes are the values a table or an index is created with. Both are
// always set: a source that writes one of them states the server's default for
// the other, which is what the server creates.
type Attributes struct {
	// PctFree is the percentage of each block kept free for updates, 0 to 99.
	PctFree int `json:"pctfree"`
	// IniTrans is the number of transaction entries each block starts with,
	// 1 to 255.
	IniTrans int `json:"initrans"`
}

// Defaults returns the attributes the server gives an object of kind that
// states none: a table or an index. Another kind has none and returns false.
func Defaults(kind objectidentity.Kind) (Attributes, bool) {
	switch kind {
	case objectidentity.KindTable:
		return Attributes{PctFree: 10, IniTrans: 1}, true
	case objectidentity.KindIndex:
		return Attributes{PctFree: 10, IniTrans: 2}, true
	default:
		return Attributes{}, false
	}
}

// Holds reports whether subject is an object that holds physical attributes:
// a named table or a named index. An Oracle index is named in its schema, not
// in its table, so its identity names no table.
func Holds(subject objectidentity.ID) bool {
	switch subject.Kind {
	case objectidentity.KindTable, objectidentity.KindIndex:
		return !subject.Name.Empty()
	default:
		return false
	}
}

// Validate refuses a value outside the bounds Oracle takes, with an error
// wrapping schemaext.ErrInvalidValue.
func (a Attributes) Validate() error {
	if a.PctFree < 0 || a.PctFree > maxPctFree {
		return fmt.Errorf("%w: Oracle PCTFREE %d is outside 0 to %d", schemaext.ErrInvalidValue, a.PctFree, maxPctFree)
	}
	if a.IniTrans < minIniTrans || a.IniTrans > maxIniTrans {
		return fmt.Errorf("%w: Oracle INITRANS %d is outside %d to %d", schemaext.ErrInvalidValue, a.IniTrans, minIniTrans, maxIniTrans)
	}
	return nil
}

// ValidateFor is [Attributes.Validate] for an object of kind, which also
// refuses an index's INITRANS below 2.
func (a Attributes) ValidateFor(kind objectidentity.Kind) error {
	if err := a.Validate(); err != nil {
		return err
	}
	if kind == objectidentity.KindIndex && a.IniTrans < minIndexIniTrans {
		return fmt.Errorf("%w: Oracle INITRANS %d on an index is outside %d to %d", schemaext.ErrInvalidValue, a.IniTrans, minIndexIniTrans, maxIniTrans)
	}
	return nil
}

// Desired is the attributes a declaration states for one table or index.
type Desired struct {
	Attributes
}

// Observed is the attributes a read found a table or an index holding.
type Observed struct {
	Attributes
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

// Equal compares declarations attribute by attribute.
func (v *Desired) Equal(other schemaext.Value) bool {
	w, ok := other.(*Desired)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// Equal compares observations attribute by attribute.
func (v *Observed) Equal(other schemaext.Value) bool {
	w, ok := other.(*Observed)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// ValidateDesired refuses nil and a value outside Oracle's bounds. Errors are
// schemaext.InvalidModelError values wrapping schemaext.ErrInvalidValue.
func ValidateDesired(v *Desired) error {
	if v == nil {
		return validation(schemaext.Desired, fmt.Errorf("%w: nil Oracle physical attributes declaration", schemaext.ErrInvalidValue))
	}
	return validation(schemaext.Desired, v.Validate())
}

// ValidateObserved refuses nil and a value outside Oracle's bounds.
func ValidateObserved(v *Observed) error {
	if v == nil {
		return validation(schemaext.Observed, fmt.Errorf("%w: nil Oracle physical attributes observation", schemaext.ErrInvalidValue))
	}
	return validation(schemaext.Observed, v.Validate())
}

func validation(representation schemaext.Representation, err error) error {
	if err == nil {
		return nil
	}
	return &schemaext.InvalidModelError{Kind: Kind, Representation: representation, Message: err.Error()}
}

// With adds a declaration of attributes to facets, without mutating facets,
// for an object of kind. Attributes equal to the kind's defaults add nothing,
// as a declaration that writes none adds nothing. A duplicate is refused by
// schemaext.Facets.With.
func With(facets schemaext.Facets, kind objectidentity.Kind, attributes Attributes) (schemaext.Facets, error) {
	if defaults, ok := Defaults(kind); !ok || attributes == defaults {
		return facets, nil
	}
	if err := attributes.ValidateFor(kind); err != nil {
		return schemaext.Facets{}, validation(schemaext.Desired, err)
	}
	return facets.With(&Desired{Attributes: attributes})
}

// WithObserved adds an observation under With's rules.
func WithObserved(facets schemaext.Facets, kind objectidentity.Kind, attributes Attributes) (schemaext.Facets, error) {
	if defaults, ok := Defaults(kind); !ok || attributes == defaults {
		return facets, nil
	}
	value := &Observed{Attributes: attributes}
	if err := ValidateObserved(value); err != nil {
		return schemaext.Facets{}, err
	}
	return facets.With(value)
}

// Of reads the attributes either representation states in facets for an
// object of kind, and the kind's defaults where facets hold none. The boolean
// reports whether facets held a value. An invalid value wraps
// schemaext.ErrInvalidValue.
func Of(facets schemaext.Facets, kind objectidentity.Kind) (Attributes, bool, error) {
	defaults, _ := Defaults(kind)
	value, found, err := facets.Get(Kind)
	if err != nil || !found {
		return defaults, false, err
	}
	switch typed := value.(type) {
	case *Desired:
		if err := ValidateDesired(typed); err != nil {
			return defaults, true, err
		}
		return typed.Attributes, true, nil
	case *Observed:
		if err := ValidateObserved(typed); err != nil {
			return defaults, true, err
		}
		return typed.Attributes, true, nil
	default:
		return defaults, true, fmt.Errorf("%w: Oracle physical attributes have unexpected type %T", schemaext.ErrInvalidValue, value)
	}
}

// wireDefinition is the JSON shape of both representations.
const wireDefinition = `{"type":"object","required":["pctfree","initrans"],"additionalProperties":false,` +
	`"properties":{"pctfree":{"type":"integer","minimum":0,"maximum":99},"initrans":{"type":"integer","minimum":1,"maximum":255}}}`

var attributesShape = schemaext.ObjectShape{Name: "Oracle physical attributes", Allowed: []string{"pctfree", "initrans"}, Required: []string{"pctfree", "initrans"}}

func shape(data json.RawMessage) error {
	_, err := schemaext.DecodeObject(data, attributesShape)
	return err
}

// Codecs returns independent version-one desired and observed codecs. Unknown
// fields, null, duplicate keys, a missing attribute and a value outside
// Oracle's bounds are refused.
func Codecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*Desired]{Prototype: &Desired{}, Representation: schemaext.Desired, Version: 1,
			Definition: json.RawMessage(wireDefinition), Shape: shape, Validate: ValidateDesired}.Codec(),
		schemaext.ModelCodec[*Observed]{Prototype: &Observed{}, Representation: schemaext.Observed, Version: 1,
			Definition: json.RawMessage(wireDefinition), Shape: shape, Validate: ValidateObserved}.Codec(),
	}
}

var coverageSource = schemaext.OwnedCoverageSource(Owner, Codecs)

// Coverage records what a source knows about the physical attributes of its
// tables and indexes. Complete coverage reads an object with no value as one
// holding its kind's defaults. Subject records keep knowledge limits for
// individual objects.
func Coverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	return coverageSource(Kind, representation, knowledge, subjects)
}
