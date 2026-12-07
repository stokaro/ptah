package oraclephysical

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
)

// ChangeKind identifies a change to the physical attributes of a table or an
// index that survives.
const ChangeKind schemaext.Kind = "ptah.run/oracle/physical-attributes-change"

// OperationKind identifies the statement that changes them: `ALTER TABLE ...
// MOVE ONLINE` for a table, `ALTER INDEX ... REBUILD ONLINE` for an index.
const OperationKind schemaext.Kind = "ptah.run/oracle/reorganize"

// Change retains the attributes an object holds and the attributes a
// declaration states for it, each with the object's defaults filled in.
type Change struct {
	Before Attributes `json:"before"`
	After  Attributes `json:"after"`
}

// Kind returns the owned change identity.
func (*Change) Kind() schemaext.Kind { return ChangeKind }

// CloneChange returns independent operands. A nil receiver remains typed nil.
func (v *Change) CloneChange() schemaext.ChangeValue { return v.Copy() }

// Copy is [Change.CloneChange] without the interface. A nil receiver returns
// nil.
func (v *Change) Copy() *Change {
	if v == nil {
		return nil
	}
	return new(*v)
}

// Effect reports the cost of applying the change: the statement rewrites
// every block of the table or the index. Its rows are unchanged.
func (*Change) Effect() schemaext.Effect {
	return schemaext.Effect{Impact: schemaext.Behavioral,
		Reason: "ALTER TABLE ... MOVE ONLINE rewrites every block of the table, and ALTER INDEX ... REBUILD ONLINE every block of the index, " +
			"so existing blocks take the new PCTFREE and INITRANS; on a large object this takes time and space; its rows are unchanged"}
}

// ValidateChange requires both operands within Oracle's bounds, and two
// different sets of attributes. Errors wrap schemaext.ErrInvalidValue.
func ValidateChange(v *Change) error {
	if v == nil {
		return fmt.Errorf("%w: nil Oracle physical attributes change", schemaext.ErrInvalidValue)
	}
	if err := v.Before.Validate(); err != nil {
		return err
	}
	if err := v.After.Validate(); err != nil {
		return err
	}
	if v.Before == v.After {
		return fmt.Errorf("%w: an Oracle physical attributes change requires two different sets of attributes", schemaext.ErrInvalidValue)
	}
	return nil
}

// Reverse returns the change that undoes v.
func (v *Change) Reverse() (*Change, error) {
	if err := ValidateChange(v); err != nil {
		return nil, err
	}
	return &Change{Before: v.After, After: v.Before}, nil
}

var changeShape = schemaext.ObjectShape{Name: "Oracle physical attributes change", Allowed: []string{"before", "after"}, Required: []string{"before", "after"}}

const changeDefinition = `{"type":"object","required":["before","after"],"additionalProperties":false,` +
	`"properties":{"before":` + wireDefinition + `,"after":` + wireDefinition + `}}`

func changeWireShape(data json.RawMessage) error {
	fields, err := schemaext.DecodeObject(data, changeShape)
	if err != nil {
		return err
	}
	for _, key := range []string{"before", "after"} {
		if err := shape(fields[key]); err != nil {
			return err
		}
	}
	return nil
}

// ChangeCodec returns the strict version-one change codec.
func ChangeCodec() schemaext.Codec {
	return schemaext.ModelCodec[*Change]{Prototype: &Change{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(changeDefinition), Shape: changeWireShape, Validate: ValidateChange, Clone: (*Change).Copy}.Codec()
}

// Reorganize is the statement that rewrites one table or index with the
// attributes Change declares. For a table it is an operation of the ALTER
// TABLE that names the table, and Index and Schema are empty. For an index it
// is a statement of its own: Index names the index as the declaration spells
// it, and Schema the schema the declaration qualifies it with, empty for the
// connection's schema. An Oracle index is named in its schema, so `ALTER
// INDEX` needs no table.
type Reorganize struct {
	Schema string `json:"schema,omitempty"`
	Index  string `json:"index,omitempty"`
	Change Change `json:"change"`
}

// Kind returns the owned operation identity.
func (*Reorganize) Kind() schemaext.Kind { return OperationKind }

// CloneExtension returns independent operands. A nil receiver remains typed
// nil.
func (op *Reorganize) CloneExtension() ast.ExtensionPayload { return cloneReorganize(op) }

func cloneReorganize(op *Reorganize) *Reorganize {
	if op == nil {
		return (*Reorganize)(nil)
	}
	return new(*op)
}

// Effect describes the rewrite.
func (op *Reorganize) Effect() schemaext.Effect { return op.Change.Effect() }

// Note is the comment the plan writes before the statement.
func (op *Reorganize) Note() string {
	if op.Index != "" {
		return "REBUILD ONLINE rewrites every block of index " + op.Index + " with the new PCTFREE and INITRANS; on a large index this takes time and space"
	}
	return "MOVE ONLINE rewrites every block of the table with the new PCTFREE and INITRANS; on a large table this takes time and space"
}

// ValidateReorganize refuses nil, a schema without an index, and an invalid
// change.
func ValidateReorganize(op *Reorganize) error {
	if op == nil {
		return fmt.Errorf("%w: nil Oracle reorganize operation", schemaext.ErrInvalidValue)
	}
	if op.Schema != "" && op.Index == "" {
		return fmt.Errorf("%w: an Oracle reorganize operation names schema %q and no index", schemaext.ErrInvalidValue, op.Schema)
	}
	return ValidateChange(&op.Change)
}

var reorganizeShape = schemaext.ObjectShape{Name: "Oracle reorganize operation", Allowed: []string{"schema", "index", "change"},
	Required: []string{"change"}, NonEmpty: []string{"schema", "index"}}

// OperationCodec returns the strict version-one operation codec.
func OperationCodec() schemaext.Codec {
	return schemaext.ModelCodec[*Reorganize]{Prototype: &Reorganize{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"type":"object","required":["change"],"additionalProperties":false,` +
			`"properties":{"schema":{"type":"string"},"index":{"type":"string"},"change":` + changeDefinition + `}}`),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, reorganizeShape)
			if err != nil {
				return err
			}
			return changeWireShape(fields["change"])
		},
		Validate: ValidateReorganize, Clone: cloneReorganize}.Codec()
}

// Clause is the physical attributes clause of a CREATE TABLE or a CREATE
// INDEX for attributes, and of the statement Reorganize writes.
func Clause(attributes Attributes) string {
	return fmt.Sprintf("PCTFREE %d INITRANS %d", attributes.PctFree, attributes.IniTrans)
}

// Handlers register the Reorganize operation for the Oracle renderer, which
// writes the statement with its own identifier quoting: a table's in an ALTER
// TABLE, and an index's as a statement of its own. Each refuses another
// target, an invalid operation, and an operation in the other position.
func Handlers(render func(renderer.ExtensionContext, *Reorganize) ([]string, error)) []renderer.ExtensionHandler {
	return []renderer.ExtensionHandler{
		renderer.TypedHandler(&Reorganize{}, ast.AlterExtension, validateRender(ast.AlterExtension), render),
		renderer.TypedHandler(&Reorganize{}, ast.StatementExtension, validateRender(ast.StatementExtension), render),
	}
}

func validateRender(role ast.ExtensionRole) func(renderer.ExtensionContext, *Reorganize) error {
	return func(ctx renderer.ExtensionContext, op *Reorganize) error {
		if platform.NormalizeDialect(ctx.Target) != platform.Oracle {
			return renderer.UnsupportedExtension(ctx.Target, OperationKind, role)
		}
		err := ValidateReorganize(op)
		if err == nil && (op.Index == "") != (role == ast.AlterExtension) {
			err = fmt.Errorf("%w: an Oracle reorganize operation of a table belongs in an ALTER TABLE, and one of an index stands alone", schemaext.ErrInvalidValue)
		}
		if err != nil {
			return &ptaherr.RenderError{Dialect: ctx.Target, Err: ptaherr.ErrInvalidSchemaDiff, Message: err.Error()}
		}
		return nil
	}
}

// ValidateFacets refuses a facet of a kind the Oracle renderer does not write,
// and an invalid value of this owner's kind. The Oracle renderer calls it on
// the facets of a table and of an index before writing either.
func ValidateFacets(facets schemaext.Facets) error {
	for _, kind := range facets.Kinds() {
		if kind != Kind {
			return fmt.Errorf("%w: feature facet %q is not registered for target %q", ptaherr.ErrUnsupportedFeature, kind, platform.Oracle)
		}
	}
	_, _, err := Of(facets, objectidentity.KindTable)
	return err
}
