package mssqlplacement

import (
	"encoding/json"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
)

// OperationKind identifies the move of a table or an index to another data
// space. It is the planning vocabulary the engine requires of an owner that
// plans changes. No plan holds one: moving an existing object rebuilds it
// with every row, so [Service.PlanFeatures] refuses each move by name, and
// the renderer has no handler for it.
const OperationKind schemaext.Kind = "ptah.run/mssql/placement-move"

// Move is the move of one table or index from Change.Before to Change.After.
type Move struct {
	Change Change `json:"change"`
}

// Kind returns the owned operation identity.
func (*Move) Kind() schemaext.Kind { return OperationKind }

// CloneExtension returns independent operands. A nil receiver remains typed
// nil.
func (op *Move) CloneExtension() ast.ExtensionPayload { return cloneMove(op) }

func cloneMove(op *Move) *Move {
	if op == nil {
		return (*Move)(nil)
	}
	return new(*op)
}

// Effect describes the move.
func (op *Move) Effect() schemaext.Effect { return op.Change.Effect() }

// ValidateMove requires a valid change.
func ValidateMove(op *Move) error {
	if op == nil {
		return ValidateChange(nil)
	}
	return ValidateChange(&op.Change)
}

var moveShape = schemaext.ObjectShape{Name: "SQL Server placement move", Allowed: []string{"change"}, Required: []string{"change"}}

// OperationCodec returns the strict version-one move codec.
func OperationCodec() schemaext.Codec {
	return schemaext.ModelCodec[*Move]{Prototype: &Move{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"type":"object","required":["change"],"additionalProperties":false,"properties":{"change":` + changeDefinition + `}}`),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, moveShape)
			if err != nil {
				return err
			}
			return changeWireShape(fields["change"])
		},
		Validate: ValidateMove, Clone: cloneMove}.Codec()
}
