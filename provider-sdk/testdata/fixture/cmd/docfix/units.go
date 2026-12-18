package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// operation is a unit the engine runs: an operation on one collection.
type operation struct {
	owner *protocol.Reference
	value payload
}

// operationOf reads a unit. The engine runs no SQL, and a native body is an
// operation value of this provider's collection model.
func operationOf(unit *protocol.Unit) (operation, error) {
	native := unit.GetNative()
	if native == nil {
		return operation{}, errors.New("the docfix engine runs no SQL")
	}
	model := modelOf(collectionKind, protocol.ValueInput_OPERATION)
	if native.GetProviderId() != providerID || native.GetKind() != collectionKind || native.GetSchemaVersion() != model.GetSchemaVersion() ||
		native.GetEncoding() != model.GetEncoding() || native.GetDefinitionSha256() != model.GetDefinitionSha256() ||
		native.GetOwner().GetEngine() != engineID || native.GetOwner().GetKind() != collectionKind || native.GetOwner().GetName() == "" ||
		len(native.GetRequiredFeatures()) != 0 || native.GetContext() != nil {
		return operation{}, errors.New("the unit is not a collection operation of this engine")
	}
	value, err := decodePayload(protocol.ValueInput_OPERATION, native.GetPayload())
	if err != nil {
		return operation{}, err
	}
	return operation{owner: native.GetOwner(), value: value}, nil
}

// apply runs an operation on a state. A collection a creation finds, one a
// resize or a drop does not, and one of another instance than the resize or
// the drop expects, refuse the operation and change nothing.
func (op operation) apply(current *state) error {
	key := collectionKey(groupOf(op.owner), op.owner.GetName())
	stored, exists := current.Collections[key]
	switch {
	case op.value.Op == opCreate && exists:
		return errors.New("collection " + op.owner.GetName() + " exists")
	case op.value.Op != opCreate && !exists:
		return errors.New("collection " + op.owner.GetName() + " does not exist")
	case op.value.Op != opCreate && op.value.Instance != "" && op.value.Instance != stored.Instance:
		return errors.New("collection " + op.owner.GetName() + " is not the instance the unit was planned against")
	}
	switch op.value.Op {
	case opCreate:
		current.Collections[key] = &collection{Schema: groupOf(op.owner), Name: op.owner.GetName(), Capacity: *op.value.Capacity,
			Shape: op.value.Shape, Instance: rand.Text()}
		delete(current.Checkpoints, key)
	case opResize:
		stored.Capacity = *op.value.Capacity
	case opDrop:
		delete(current.Collections, key)
	}
	return nil
}

// interruption runs an attempt of a creation the store does not finish
// answering, and returns why the outcome is unknown. Every attempt of a
// creation of stalledName keeps its checkpoint. The first attempt of one of
// interruptedName keeps its checkpoint, and the first of one of
// unrepeatableName commits; any other unit, and a rerun of either, is not
// interrupted.
func (op operation) interruption(current *state) (string, bool) {
	key := collectionKey(groupOf(op.owner), op.owner.GetName())
	_, exists := current.Collections[key]
	if op.value.Op == opCreate && !exists && op.owner.GetName() == stalledName {
		current.Checkpoints[key] = true
		return "the store stopped answering during the backfill of " + stalledName, true
	}
	if op.value.Op != opCreate || exists || current.Checkpoints[key] {
		return "", false
	}
	switch op.owner.GetName() {
	case interruptedName:
		current.Checkpoints[key] = true
		return "the store stopped answering during the backfill of " + interruptedName + ", which keeps a checkpoint to continue from", true
	case unrepeatableName:
		if err := op.apply(current); err != nil {
			return "", false
		}
		return "the store stopped answering after it created " + unrepeatableName, true
	}
	return "", false
}

// Execute runs the units in order. Each unit applies whole or not at all;
// the units before a refused one stay applied, and the reply says how many.
// A result that is not APPLIED gives its reason as a diagnostic, which the
// fixture writes itself and which quotes no value.
// A unit the store stops answering on, see [operation.interruption], ends
// the call with an UNKNOWN outcome that names the reason.
func (o *documentOwner) Execute(ctx context.Context, request *protocol.ExecuteRequest) (*protocol.Execution, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s, err := o.lookup(request.GetSessionId())
	if err != nil {
		return nil, err
	}
	if err := s.guard(); err != nil {
		return nil, err
	}
	current, commit, err := s.view(request.GetTransactionId())
	if err != nil {
		return nil, err
	}
	changed := current.clone()
	var applied uint32
	var refused error
	for _, unit := range request.GetUnits() {
		if refused = ctx.Err(); refused != nil {
			break
		}
		op, err := operationOf(unit)
		if err != nil {
			refused = err
			break
		}
		if reason, interrupted := op.interruption(changed); interrupted {
			if err := commit(changed); err != nil {
				return &protocol.Execution{Outcome: protocol.Execution_UNKNOWN, Message: err.Error()}, nil
			}
			return &protocol.Execution{Outcome: protocol.Execution_UNKNOWN, AppliedCount: applied, Message: reason,
				Diagnostic: &protocol.ProviderDiagnostic{Reason: reason}}, nil
		}
		if refused = op.apply(changed); refused != nil {
			break
		}
		applied++
	}
	if applied > 0 {
		if err := commit(changed); err != nil {
			return &protocol.Execution{Outcome: protocol.Execution_UNKNOWN, Message: err.Error()}, nil
		}
	}
	switch {
	case refused == nil:
		return &protocol.Execution{Outcome: protocol.Execution_APPLIED, AppliedCount: applied}, nil
	case applied == 0:
		return &protocol.Execution{Outcome: protocol.Execution_NOT_APPLIED, Message: refused.Error(),
			Diagnostic: &protocol.ProviderDiagnostic{Reason: refused.Error()}}, nil
	default:
		return &protocol.Execution{Outcome: protocol.Execution_PARTIAL, AppliedCount: applied, Message: refused.Error(),
			Diagnostic: &protocol.ProviderDiagnostic{Reason: refused.Error()}}, nil
	}
}

// migrationFile is a migration file of the engine's format: a JSON object
// that names its format and direction and lists its units in run order.
type migrationFile struct {
	Format      string            `json:"format"`
	Direction   string            `json:"direction"`
	Description string            `json:"description,omitempty"`
	Units       []json.RawMessage `json:"units"`
}

// migrationUnit is one unit of a migration file: the collection it operates
// on, by its group and name, and the operation's payload.
type migrationUnit struct {
	Schema    string          `json:"schema,omitempty"`
	Name      string          `json:"name"`
	Operation json.RawMessage `json:"operation"`
}

// fileFormat is the format line of every file, which a later format version
// would change.
const fileFormat = migrationFormat + "/1"

// encodeRefusal refuses one unit of a migration.
func encodeRefusal(unit *protocol.Unit, reason string) *protocol.EncodedMigration {
	return &protocol.EncodedMigration{Refusal: &protocol.MigrationEncodeRefusal{ChangeId: unit.GetChangeId(), Reason: reason}}
}

// EncodeMigration writes the units as a file of the engine's format. It
// refuses a unit it cannot write so that the split of the file returns it
// unchanged: SQL, another model, a payload not in its canonical form, and a
// collection whose name the format reserves. A provider that lists
// render.file-units also refuses a unit bound to an instance, which a file
// that applies to any store cannot carry; one that does not writes it.
func (o *documentOwner) EncodeMigration(_ context.Context, request *protocol.EncodeMigrationRequest) (*protocol.EncodedMigration, error) {
	if request.GetDescription() == blankDescription {
		return &protocol.EncodedMigration{Body: "\n"}, nil
	}
	file := migrationFile{Format: fileFormat, Direction: "up", Description: request.GetDescription(), Units: make([]json.RawMessage, 0)}
	if request.GetDirection() == protocol.EncodeMigrationRequest_DOWN {
		file.Direction = "down"
	}
	for _, unit := range request.GetUnits() {
		op, err := operationOf(unit)
		if err != nil {
			return encodeRefusal(unit, err.Error()), nil
		}
		if !bytes.Equal(op.value.canonical(), unit.GetNative().GetPayload()) {
			return encodeRefusal(unit, "the unit's payload is not in its canonical form"), nil
		}
		if op.owner.GetName() == unwritableName {
			return encodeRefusal(unit, "the "+migrationFormat+" format reserves the collection name "+unwritableName), nil
		}
		if o.fileUnits && op.value.Instance != "" {
			return encodeRefusal(unit, "the unit binds collection "+op.owner.GetName()+
				" to its instance in the planned store, which a migration file cannot carry"), nil
		}
		encoded, err := json.Marshal(migrationUnit{Schema: groupOf(op.owner), Name: op.owner.GetName(), Operation: op.value.canonical()})
		if err != nil {
			return nil, err
		}
		file.Units = append(file.Units, encoded)
	}
	body, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return nil, err
	}
	return &protocol.EncodedMigration{Body: string(body) + "\n"}, nil
}

// SplitMigration reads a file of the engine's format into its units. The
// source of a unit is its JSON text as the file writes it.
func (o *documentOwner) SplitMigration(_ context.Context, request *protocol.SplitMigrationRequest) (*protocol.MigrationSplit, error) {
	refuse := func(reason string) *protocol.MigrationSplit {
		return &protocol.MigrationSplit{Refusal: &protocol.SplitRefusal{Start: 0, End: uint32(len(request.GetBody())), Reason: reason}} // #nosec G115 -- the host caps a body far below 4 GiB
	}
	if request.GetFormat() != migrationFormat {
		return refuse("the docfix engine reads " + migrationFormat + " files only"), nil
	}
	decoder := json.NewDecoder(bytes.NewReader([]byte(request.GetBody())))
	decoder.DisallowUnknownFields()
	var file migrationFile
	if err := decoder.Decode(&file); err != nil || decoder.More() {
		return refuse("the body is not one JSON object of the file format"), nil
	}
	if file.Format != fileFormat || file.Direction != "up" && file.Direction != "down" {
		return refuse("the body names another format or no direction"), nil
	}
	result := &protocol.MigrationSplit{}
	for _, raw := range file.Units {
		unit, err := o.splitUnit(raw)
		if err != nil {
			return refuse(err.Error()), nil
		}
		result.Units = append(result.Units, unit)
	}
	return result, nil
}

func (o *documentOwner) splitUnit(raw json.RawMessage) (*protocol.MigrationUnit, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var written migrationUnit
	if err := decoder.Decode(&written); err != nil || written.Name == "" {
		return nil, errors.New("a unit names its collection and its operation")
	}
	value, err := decodePayload(protocol.ValueInput_OPERATION, written.Operation)
	if err != nil {
		return nil, err
	}
	switch written.Name {
	case sqlUnitName:
		return &protocol.MigrationUnit{Sql: "CREATE COLLECTION " + written.Name, Source: string(raw), Placement: protocol.MigrationUnit_OUTSIDE}, nil
	case sqlDataUnitName:
		return &protocol.MigrationUnit{Sql: "INSERT INTO " + written.Name, Source: string(raw), Placement: protocol.MigrationUnit_WITH_CHECKPOINT}, nil
	}
	native := envelope(collectionKind, protocol.ValueInput_OPERATION, o.collectionOwner(written.Schema, written.Name), value)
	return &protocol.MigrationUnit{Native: native, Source: string(raw), Placement: protocol.MigrationUnit_OUTSIDE}, nil
}

var (
	_ provider.Executor          = (*documentOwner)(nil)
	_ provider.MigrationSplitter = (*documentOwner)(nil)
	_ provider.MigrationEncoder  = (*documentOwner)(nil)
)
