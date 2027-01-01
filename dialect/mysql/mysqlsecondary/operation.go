package mysqlsecondary

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
)

// SetEngineKind identifies an ALTER TABLE operation that sets or clears a
// table's secondary engine.
const SetEngineKind schemaext.Kind = "ptah.run/mysql/set-secondary-engine"

// SetEngine is one ALTER TABLE ... SECONDARY_ENGINE = name statement of its
// parent table. An empty Engine writes NULL, which clears it.
type SetEngine struct {
	Engine string `json:"engine"`
}

// Kind returns the stable operation identity.
func (*SetEngine) Kind() schemaext.Kind { return SetEngineKind }

// CloneExtension returns an independent operation. A nil receiver remains
// typed nil.
func (v *SetEngine) CloneExtension() ast.ExtensionPayload { return cloneOf(v) }

// Effect reports what the statement does. It changes no row of the table:
// the table is loaded into the engine by a SECONDARY_LOAD statement, which
// Ptah never writes.
func (v *SetEngine) Effect() schemaext.Effect {
	if v == nil {
		return schemaext.Effect{}
	}
	if v.Engine == "" {
		return schemaext.Effect{Impact: schemaext.Behavioral,
			Reason: "the table leaves its secondary engine, which then answers no query on it; the table's rows are unchanged"}
	}
	return schemaext.Effect{Impact: schemaext.Additive,
		Reason: "the table names a secondary engine; its rows are unchanged, and it is loaded into the engine only by ALTER TABLE ... SECONDARY_LOAD"}
}

// Validate refuses nil and a name no statement can write.
func (v *SetEngine) Validate() error {
	if v == nil {
		return fmt.Errorf("%w: MySQL secondary engine operation is nil", schemaext.ErrInvalidValue)
	}
	return validEngine(schemaext.Desired, v.Engine)
}

// OperationCodecs returns the version-one codec of [SetEngine].
func OperationCodecs() []schemaext.Codec {
	return []schemaext.Codec{schemaext.ModelCodec[*SetEngine]{
		Prototype: &SetEngine{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"engine":"the secondary engine ALTER TABLE names, empty for SECONDARY_ENGINE = NULL"}`),
		Shape:      shape("MySQL secondary engine operation", "engine"),
		Validate:   (*SetEngine).Validate,
		Clone:      cloneOf[SetEngine],
	}.Codec()}
}
