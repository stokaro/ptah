package chschema

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"ptah.run/core/schemaext"
)

// ViewSecurityKind identifies whose rights a view reads its tables with, the
// `DEFINER = <account> SQL SECURITY <mode>` clause of a ClickHouse view. It is
// a setting of the common view and of the common materialized view.
//
// A view that carries no value of the kind has no clause. A plain view without
// one runs as [SecurityInvoker] does. A materialized view without one reads and
// writes with the rights of the account that inserts into its source, which no
// clause states.
const ViewSecurityKind schemaext.Kind = "ptah.run/clickhouse/view-security"

// The modes of SQL SECURITY, as ClickHouse spells them.
const (
	// SecurityDefiner runs the view with the rights of its definer.
	SecurityDefiner = "DEFINER"
	// SecurityInvoker runs the view with the rights of the account that reads
	// it. ClickHouse refuses it on a materialized view.
	SecurityInvoker = "INVOKER"
	// SecurityNone runs the view without checking the rights on what it reads.
	SecurityNone = "NONE"
)

// ViewSecurity is one security clause of a ClickHouse view.
type ViewSecurity struct {
	// Mode is SecurityDefiner, SecurityInvoker or SecurityNone.
	Mode string `json:"mode"`
	// Definer is the account the clause names, as the server names it: an
	// account created for a host holds the host, such as `mira@127.0.0.1`. It
	// is empty for a clause that names none, and the account that runs the
	// statement then becomes the definer of a view in the DEFINER mode. The
	// server keeps an account stated beside another mode and does not use it.
	Definer string `json:"definer,omitempty"`
}

// Clause writes the clause as the server stores it, such as
// "DEFINER = `reporting` SQL SECURITY DEFINER". The account is always quoted, so
// one called CURRENT_USER is not read as the keyword.
func (s ViewSecurity) Clause() string {
	clause := "SQL SECURITY " + s.Mode
	if s.Definer == "" {
		return clause
	}
	name := strings.NewReplacer(`\`, `\\`, "`", "``").Replace(s.Definer)
	return "DEFINER = `" + name + "` " + clause
}

// DesiredViewSecurity is the declared security clause of a view.
type DesiredViewSecurity struct {
	ViewSecurity
}

// ObservedViewSecurity is the security clause a read found a view with.
//
// OwnAccount reports that Definer is the account the read was made with, in a
// database the run built itself, such as a replay of migrations. The server
// stores a name for a clause that names none, so the name there says who
// replayed the statement and not what the statement says. A declaration made
// from the observation names no account.
type ObservedViewSecurity struct {
	ViewSecurity
	OwnAccount bool `json:"own_account,omitempty"`
}

// Kind returns the owned view security model identity.
func (*DesiredViewSecurity) Kind() schemaext.Kind { return ViewSecurityKind }

// Kind returns the owned view security model identity.
func (*ObservedViewSecurity) Kind() schemaext.Kind { return ViewSecurityKind }

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredViewSecurity) Clone() schemaext.Value { return v.Copy() }

// Copy is [DesiredViewSecurity.Clone] without the interface. A nil receiver
// returns nil.
func (v *DesiredViewSecurity) Copy() *DesiredViewSecurity {
	if v == nil {
		return nil
	}
	return new(*v)
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedViewSecurity) Clone() schemaext.Value { return v.Copy() }

// Copy is [ObservedViewSecurity.Clone] without the interface. A nil receiver
// returns nil.
func (v *ObservedViewSecurity) Copy() *ObservedViewSecurity {
	if v == nil {
		return nil
	}
	return new(*v)
}

// Equal reports whether other is a declaration of the same clause.
func (v *DesiredViewSecurity) Equal(other schemaext.Value) bool {
	w, ok := other.(*DesiredViewSecurity)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// Equal reports whether other is an observation of the same clause.
func (v *ObservedViewSecurity) Equal(other schemaext.Value) bool {
	w, ok := other.(*ObservedViewSecurity)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return *v == *w
}

// CompletesDeclaration reports whether v is declared, a DEFINER clause that
// names no account, with an account named. Any definer satisfies such a clause,
// so a comparison names the one the database holds. It implements
// [schemaext.CompletedDeclaration].
func (v *DesiredViewSecurity) CompletesDeclaration(declared schemaext.Value) bool {
	open, ok := declared.(*DesiredViewSecurity)
	return ok && v != nil && open != nil && open.Mode == SecurityDefiner && open.Definer == "" && v.Mode == SecurityDefiner
}

// Desired returns the declaration that gives a view the observed clause. It
// names no account where the observation says that the name is the read's own.
// A nil receiver remains nil.
func (v *ObservedViewSecurity) Desired() *DesiredViewSecurity {
	if v == nil {
		return nil
	}
	declared := &DesiredViewSecurity{ViewSecurity: v.ViewSecurity}
	if v.OwnAccount {
		declared.Definer = ""
	}
	return declared
}

// Observed returns the observation of a view created from the declaration. One
// that names no account stays without a name: which account runs the statement
// is not known here. An invalid declaration returns a
// schemaext.InvalidModelError.
func (v *DesiredViewSecurity) Observed() (*ObservedViewSecurity, error) {
	if err := ValidateDesiredViewSecurity(v); err != nil {
		return nil, err
	}
	return &ObservedViewSecurity{ViewSecurity: v.ViewSecurity}, nil
}

// ValidateDesiredViewSecurity requires a known mode and representable text.
// Invalid values return a schemaext.InvalidModelError wrapping
// schemaext.ErrInvalidValue.
func ValidateDesiredViewSecurity(v *DesiredViewSecurity) error {
	if v == nil {
		return viewSecurityModelError(schemaext.Desired, errNilViewSecurity)
	}
	return viewSecurityModelError(schemaext.Desired, validateViewSecurity(v.ViewSecurity))
}

// ValidateObservedViewSecurity requires a known mode and representable text,
// and a name where the observation says whose it is. Invalid values return a
// schemaext.InvalidModelError wrapping schemaext.ErrInvalidValue.
func ValidateObservedViewSecurity(v *ObservedViewSecurity) error {
	if v == nil {
		return viewSecurityModelError(schemaext.Observed, errNilViewSecurity)
	}
	if v.OwnAccount && v.Definer == "" {
		return viewSecurityModelError(schemaext.Observed, fmt.Errorf("%w: a ClickHouse view definer without a name is no account of the read", schemaext.ErrInvalidValue))
	}
	return viewSecurityModelError(schemaext.Observed, validateViewSecurity(v.ViewSecurity))
}

var errNilViewSecurity = fmt.Errorf("%w: nil ClickHouse view security", schemaext.ErrInvalidValue)

func validateViewSecurity(s ViewSecurity) error {
	if !slices.Contains([]string{SecurityDefiner, SecurityInvoker, SecurityNone}, s.Mode) {
		return fmt.Errorf("%w: ClickHouse view security mode %q is neither %s, %s nor %s",
			schemaext.ErrInvalidValue, s.Mode, SecurityDefiner, SecurityInvoker, SecurityNone)
	}
	if s.Definer != "" && strings.TrimSpace(s.Definer) == "" || !utf8.ValidString(s.Definer) || strings.ContainsRune(s.Definer, 0) {
		return fmt.Errorf("%w: a ClickHouse view definer must be valid text without NUL bytes, and not blank", schemaext.ErrInvalidValue)
	}
	return nil
}

func viewSecurityModelError(representation schemaext.Representation, err error) error {
	if err == nil {
		return nil
	}
	return &schemaext.InvalidModelError{Kind: ViewSecurityKind, Representation: representation, Message: err.Error()}
}

// viewSecurityDefinition describes both representations of a view's security
// clause.
const viewSecurityDefinition = `{"$id":"ptah.run/clickhouse/view-security/v1","values":` +
	`{"type":"object","additionalProperties":false,"required":["mode"],"properties":{` +
	`"mode":{"enum":["DEFINER","INVOKER","NONE"]},"definer":{"type":"string","minLength":1},` +
	`"own_account":{"type":"boolean","description":"observed only: definer is the account of the read, in a database the run built"}}},` +
	`"absent":"a view without DEFINER and SQL SECURITY"}`

// ViewSecurityWireDefinition returns an independent description of both view
// security models.
func ViewSecurityWireDefinition() json.RawMessage { return json.RawMessage(viewSecurityDefinition) }

// ViewSecurityCodecs returns strict versioned codecs for desired and observed
// view security. Every refusal is a schemaext.InvalidModelError.
func ViewSecurityCodecs() []schemaext.Codec {
	properties := []string{"mode", "definer"}
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredViewSecurity]{
			Prototype: &DesiredViewSecurity{}, Representation: schemaext.Desired, Version: 1, Definition: ViewSecurityWireDefinition(),
			Shape:    viewSecurityShape(properties),
			Validate: ValidateDesiredViewSecurity,
			Clone:    (*DesiredViewSecurity).Copy,
		}.Codec(),
		schemaext.ModelCodec[*ObservedViewSecurity]{
			Prototype: &ObservedViewSecurity{}, Representation: schemaext.Observed, Version: 1, Definition: ViewSecurityWireDefinition(),
			Shape:    viewSecurityShape(append(properties, "own_account")),
			Validate: ValidateObservedViewSecurity,
			Clone:    (*ObservedViewSecurity).Copy,
		}.Codec(),
	}
}

// viewSecurityShape checks that a clause states its mode and nothing but
// properties.
func viewSecurityShape(properties []string) func(json.RawMessage) error {
	return func(data json.RawMessage) error {
		_, err := schemaext.DecodeObject(data, schemaext.ObjectShape{
			Name: "ClickHouse view security", Allowed: properties, Required: []string{"mode"}, NonEmpty: []string{"definer", "own_account"},
		})
		return err
	}
}

// ViewSecurityCoverage records knowledge of view security for one
// representation: the whole kind, and any subject that departs from it. A
// source that makes no claim leaves a view it declares without a value with the
// clause the database holds.
func ViewSecurityCoverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	owned := make([]schemaext.OwnedCodec, 0, 2)
	for _, codec := range ViewSecurityCodecs() {
		owned = append(owned, schemaext.OwnedCodec{Owner: Owner, Codec: codec})
	}
	registry, err := schemaext.NewRegistry(owned...)
	if err != nil {
		return schemaext.Coverage{}, err
	}
	for _, model := range registry.Definitions() {
		if model.Kind == ViewSecurityKind && model.Representation == representation {
			return schemaext.NewCoverage(representation, []schemaext.KindCoverage{{Model: model, Knowledge: schemaext.GlobalKnowledge(knowledge)}}, subjects)
		}
	}
	return schemaext.Coverage{}, fmt.Errorf("%w: view security coverage requires a schema representation", schemaext.ErrInvalidValue)
}
