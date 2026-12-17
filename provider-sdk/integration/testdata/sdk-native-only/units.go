package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strconv"

	"google.golang.org/protobuf/proto"

	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// operation is a unit the engine runs: an operation on one collection.
type operation struct {
	owner *protocol.Reference
	value payload
}

// operationOf reads a unit. The engine runs no SQL, and a native body is an
// operation value of this provider's collection model, owned by a collection
// named by a schema and a name and nothing else.
func operationOf(unit *protocol.Unit) (operation, error) {
	native := unit.GetNative()
	if native == nil {
		return operation{}, errors.New("the document engine runs no SQL")
	}
	model := collectionModels()[representationIndex(protocol.ValueInput_OPERATION)]
	owner := native.GetOwner()
	if native.GetProviderId() != providerID || native.GetKind() != collectionKind || native.GetSchemaVersion() != model.GetSchemaVersion() ||
		native.GetEncoding() != model.GetEncoding() || native.GetDefinitionSha256() != model.GetDefinitionSha256() ||
		owner.GetName() == "" || !proto.Equal(owner, collectionOwner(owner.GetSchema(), owner.GetName())) ||
		len(native.GetRequiredFeatures()) != 0 || native.GetContext() != nil {
		return operation{}, errors.New("the unit is not a collection operation of this engine")
	}
	value, err := decodePayload(protocol.ValueInput_OPERATION, native.GetPayload())
	if err != nil {
		return operation{}, err
	}
	return operation{owner: native.GetOwner(), value: value}, nil
}

// apply runs an operation on a state. It rechecks the operation's
// preconditions first: a collection a creation finds, or a UUID other than
// the one the operation expects, refuses the operation and changes nothing.
func (op operation) apply(current *state) error {
	key := collectionKey(op.owner.GetSchema(), op.owner.GetName())
	stored, exists := current.Collections[key]
	switch {
	case op.value.Op == opCreate && exists:
		return errors.New("the collection exists")
	case op.value.Op != opCreate && !exists:
		return errors.New("the collection does not exist")
	case op.value.Op != opCreate && op.value.UUID != "" && stored.UUID != op.value.UUID:
		return errors.New("the collection is another instance than the operation expects")
	}
	switch op.value.Op {
	case opCreate:
		current.Collections[key] = &collection{Schema: op.owner.GetSchema(), Name: op.owner.GetName(), Capacity: strconv.FormatInt(*op.value.Capacity, 10),
			UUID: rand.Text()}
	case opResize:
		stored.Capacity = strconv.FormatInt(*op.value.Capacity, 10)
	case opDrop:
		delete(current.Collections, key)
	}
	return nil
}

// Execute runs the units in order. Each unit applies whole or not at all;
// the units before a refused one stay applied, and the reply says how many.
func (o *documentOwner) Execute(ctx context.Context, request *protocol.ExecuteRequest) (*protocol.Execution, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s, err := o.lookup(request.GetSessionId())
	if err != nil {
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
		if err == nil {
			err = op.apply(changed)
		}
		if refused = err; refused != nil {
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
		return &protocol.Execution{Outcome: protocol.Execution_NOT_APPLIED, Message: refused.Error()}, nil
	default:
		return &protocol.Execution{Outcome: protocol.Execution_PARTIAL, AppliedCount: applied, Message: refused.Error()}, nil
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
// on and the operation's payload.
type migrationUnit struct {
	Schema    string          `json:"schema,omitempty"`
	Name      string          `json:"name"`
	Operation json.RawMessage `json:"operation"`
}

// fileFormat is the format line of every file, which a later format version
// would change.
const fileFormat = migrationFormat + "/1"

// EncodeMigration writes the units as a file of the engine's format, each as
// the request holds it. It refuses a unit it cannot write so that the split of
// the file returns it unchanged: SQL, another model, and a payload not in its
// canonical form. It also refuses a unit bound to a collection instance, which
// a file applied to another database must not hold, rather than write it
// without the UUID: the FILE form of Render leaves the UUID out.
func (o *documentOwner) EncodeMigration(_ context.Context, request *protocol.EncodeMigrationRequest) (*protocol.EncodedMigration, error) {
	file := migrationFile{Format: fileFormat, Direction: "up", Description: request.GetDescription(), Units: []json.RawMessage{}}
	if request.GetDirection() == protocol.EncodeMigrationRequest_DOWN {
		file.Direction = "down"
	}
	refuse := func(unit *protocol.Unit, reason string) *protocol.EncodedMigration {
		return &protocol.EncodedMigration{Refusal: &protocol.MigrationEncodeRefusal{ChangeId: unit.GetChangeId(), Reason: reason}}
	}
	for _, unit := range request.GetUnits() {
		op, err := operationOf(unit)
		if err != nil {
			return refuse(unit, err.Error()), nil
		}
		if !bytes.Equal(op.value.canonical(), unit.GetNative().GetPayload()) {
			return refuse(unit, "the unit's payload is not in its canonical form"), nil
		}
		if op.value.UUID != "" {
			return refuse(unit, "the unit is bound to the collection instance it was planned against; render it in the FILE form"), nil
		}
		encoded, err := json.Marshal(migrationUnit{Schema: op.owner.GetSchema(), Name: op.owner.GetName(), Operation: op.value.canonical()})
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
		return refuse("the document engine reads " + migrationFormat + " files only"), nil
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
		unit, err := splitUnit(raw)
		if err != nil {
			return refuse(err.Error()), nil
		}
		result.Units = append(result.Units, unit)
	}
	return result, nil
}

func splitUnit(raw json.RawMessage) (*protocol.MigrationUnit, error) {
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
	native := envelope(protocol.ValueInput_OPERATION, collectionOwner(written.Schema, written.Name), value)
	return &protocol.MigrationUnit{Native: native, Source: string(raw), Placement: protocol.MigrationUnit_OUTSIDE}, nil
}

var (
	_ provider.Executor          = (*documentOwner)(nil)
	_ provider.MigrationSplitter = (*documentOwner)(nil)
	_ provider.MigrationEncoder  = (*documentOwner)(nil)
)
