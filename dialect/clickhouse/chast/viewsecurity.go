package chast

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// ModifyViewSecurityKind identifies an in-place change to the security clause
// of a view.
const ModifyViewSecurityKind schemaext.Kind = "ptah.run/clickhouse/modify-view-security"

// ModifyViewSecurity sets the `DEFINER ... SQL SECURITY` clause of a view and
// keeps the rows a materialized view holds. Use it inside
// ast.ExtensionAlterOperation with an ast.AlterTableNode naming the view, which
// is how ClickHouse spells it: `ALTER TABLE <view> MODIFY SQL SECURITY ...`. A
// clause without an account under the DEFINER mode makes the account that runs
// the statement the definer. No ALTER takes the clause away.
type ModifyViewSecurity struct {
	Security chschema.ViewSecurity `json:"security"`
}

// Kind returns the stable operation identity.
func (*ModifyViewSecurity) Kind() schemaext.Kind { return ModifyViewSecurityKind }

// CloneExtension returns an independent operation; a nil receiver remains typed
// nil.
func (v *ModifyViewSecurity) CloneExtension() ast.ExtensionPayload { return v.Copy() }

// Copy is [ModifyViewSecurity.CloneExtension] without the interface. A nil
// receiver returns nil.
func (v *ModifyViewSecurity) Copy() *ModifyViewSecurity {
	if v == nil {
		return nil
	}
	return new(*v)
}

// Effect reports that the view keeps its rows and runs with other rights.
func (*ModifyViewSecurity) Effect() schemaext.Effect {
	return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "MODIFY SQL SECURITY changes whose rights the view runs with; the rows a materialized view holds are kept"}
}

// Validate requires a valid clause.
func (v *ModifyViewSecurity) Validate() error {
	if v == nil {
		return fmt.Errorf("%w: ClickHouse MODIFY SQL SECURITY requires a clause", schemaext.ErrInvalidValue)
	}
	return chschema.ValidateDesiredViewSecurity(&chschema.DesiredViewSecurity{ViewSecurity: v.Security})
}

func viewSecurityCodec() schemaext.Codec {
	return schemaext.ModelCodec[*ModifyViewSecurity]{
		Prototype: &ModifyViewSecurity{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(fmt.Sprintf(`{"security":%s}`, chschema.ViewSecurityWireDefinition())),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, schemaext.ObjectShape{
				Name: "ClickHouse MODIFY SQL SECURITY", Allowed: []string{"security"}, Required: []string{"security"},
			})
			if err != nil {
				return err
			}
			return viewSecurityShape(fields["security"])
		},
		Validate: (*ModifyViewSecurity).Validate,
		Clone:    (*ModifyViewSecurity).Copy,
	}.Codec()
}

// viewSecurityShape refuses data that is not the wire form of a declared
// clause.
func viewSecurityShape(data json.RawMessage) error {
	for _, codec := range chschema.ViewSecurityCodecs() {
		if codec.Representation != schemaext.Desired {
			continue
		}
		if _, err := codec.Decode(data); err != nil {
			return err
		}
	}
	return nil
}
