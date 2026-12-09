package mssqlstorage

import (
	"encoding/json"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
)

// Action is what an [Operation] does.
type Action string

// The statements a storage change takes.
const (
	// CreateFilegroup adds a filegroup and then each of its files.
	CreateFilegroup Action = "create_filegroup"
	// DropFilegroup removes each file of a filegroup and then the filegroup.
	DropFilegroup Action = "drop_filegroup"
	// AddFile adds the one file of [Operation.Filegroup] to that filegroup.
	AddFile Action = "add_file"
	// RemoveFile removes the one file of [Operation.Filegroup].
	RemoveFile Action = "remove_file"
	// CreateFunction creates a partition function.
	CreateFunction Action = "create_function"
	// DropFunction drops a partition function.
	DropFunction Action = "drop_function"
	// CreateScheme creates a partition scheme.
	CreateScheme Action = "create_scheme"
	// DropScheme drops a partition scheme.
	DropScheme Action = "drop_scheme"
)

// Operation is one planned storage statement group. Exactly one of
// Filegroup, Function and Scheme is set, the one the action names. A file
// action carries the filegroup with only the file it adds or removes.
type Operation struct {
	Action    Action             `json:"action"`
	Filegroup *Filegroup         `json:"filegroup,omitzero"`
	Function  *PartitionFunction `json:"function,omitzero"`
	Scheme    *PartitionScheme   `json:"scheme,omitzero"`
}

// Kind returns the stable operation identity.
func (*Operation) Kind() schemaext.Kind { return OperationKind }

// Subject is the identity of the object the operation creates, changes or
// drops, as the declaration spells it. A nil operation has the zero identity.
func (v *Operation) Subject() objectidentity.ID {
	switch {
	case v == nil:
		return objectidentity.ID{}
	case v.Filegroup != nil:
		return Ref(FilegroupKind, v.Filegroup.Name)
	case v.Function != nil:
		return Ref(FunctionKind, v.Function.Name)
	case v.Scheme != nil:
		return Ref(SchemeKind, v.Scheme.Name)
	default:
		return objectidentity.ID{}
	}
}

// CloneExtension returns an independent operation; a nil receiver remains
// typed nil.
func (v *Operation) CloneExtension() ast.ExtensionPayload { return v.Copy() }

// Copy is [Operation.CloneExtension] without the interface.
func (v *Operation) Copy() *Operation {
	if v == nil {
		return nil
	}
	clone := &Operation{Action: v.Action}
	if v.Filegroup != nil {
		clone.Filegroup = new(v.Filegroup.clone())
	}
	if v.Function != nil {
		clone.Function = new(v.Function.clone())
	}
	if v.Scheme != nil {
		clone.Scheme = new(v.Scheme.clone())
	}
	return clone
}

// Effect rates the operation for the migration safety report. Removing a
// file or a filegroup is destructive: SQL Server refuses to remove one that
// holds data, and the plan is the place to see that it will be asked to.
// Dropping a function or a scheme changes nothing a row holds, since SQL
// Server refuses to drop one a table or an index still uses.
func (v *Operation) Effect() schemaext.Effect {
	switch v.Action {
	case DropFilegroup, RemoveFile:
		return schemaext.Effect{Impact: schemaext.Destructive,
			Reason: "removes database files; SQL Server refuses a file or filegroup that still holds data"}
	case DropFunction, DropScheme:
		return schemaext.Effect{Impact: schemaext.Behavioral,
			Reason: "drops a partitioning object; SQL Server refuses one a table or an index still uses"}
	default:
		return schemaext.Effect{Impact: schemaext.Additive, Reason: "adds database storage; no row is read or written"}
	}
}

// Transaction is the execution mode the operation needs. SQL Server refuses
// ALTER DATABASE inside a user transaction (error 226), so every filegroup
// and file statement runs outside one. A partition function or scheme
// statement runs in either.
func (v *Operation) Transaction() plangraph.Transaction {
	if v.Filegroup != nil {
		return plangraph.TransactionForbidden
	}
	return plangraph.TransactionAllowed
}

// Validate requires a known action, the one object it names, and a valid
// object. A file action names exactly one file.
func (v *Operation) Validate() error {
	if v == nil {
		return fmt.Errorf("%w: SQL Server storage operation is nil", schemaext.ErrInvalidValue)
	}
	set := 0
	for _, present := range []bool{v.Filegroup != nil, v.Function != nil, v.Scheme != nil} {
		if present {
			set++
		}
	}
	if set != 1 {
		return fmt.Errorf("%w: SQL Server storage operation %q names %d objects, not one", schemaext.ErrInvalidValue, v.Action, set)
	}
	switch v.Action {
	case CreateFilegroup, DropFilegroup, AddFile, RemoveFile:
		if v.Filegroup == nil {
			return fmt.Errorf("%w: SQL Server storage operation %q names no filegroup", schemaext.ErrInvalidValue, v.Action)
		}
		if (v.Action == AddFile || v.Action == RemoveFile) && len(v.Filegroup.Files) != 1 {
			return fmt.Errorf("%w: SQL Server storage operation %q names %d files, not one", schemaext.ErrInvalidValue, v.Action, len(v.Filegroup.Files))
		}
		return ValidateFilegroup(*v.Filegroup)
	case CreateFunction, DropFunction:
		if v.Function == nil {
			return fmt.Errorf("%w: SQL Server storage operation %q names no partition function", schemaext.ErrInvalidValue, v.Action)
		}
		return ValidateFunction(*v.Function)
	case CreateScheme, DropScheme:
		if v.Scheme == nil {
			return fmt.Errorf("%w: SQL Server storage operation %q names no partition scheme", schemaext.ErrInvalidValue, v.Action)
		}
		return ValidateScheme(*v.Scheme)
	default:
		return fmt.Errorf("%w: SQL Server storage operation has action %q", schemaext.ErrInvalidValue, v.Action)
	}
}

var actions = []Action{CreateFilegroup, DropFilegroup, AddFile, RemoveFile, CreateFunction, DropFunction, CreateScheme, DropScheme}

func operationCodec() schemaext.Codec {
	shape := schemaext.ObjectShape{Name: "SQL Server storage operation", Allowed: []string{"action", "filegroup", "function", "scheme"}, Required: []string{"action"}}
	return schemaext.ModelCodec[*Operation]{
		Prototype: &Operation{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"action":"` + fmt.Sprint(actions) + `","filegroup":"the filegroup, with only the file a file action names",` +
			`"function":"the partition function","scheme":"the partition scheme"}`),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, shape)
			if err != nil {
				return err
			}
			var action Action
			if err := json.Unmarshal(fields["action"], &action); err != nil || !slices.Contains(actions, action) {
				return fmt.Errorf("%w: SQL Server storage operation has an unknown action", schemaext.ErrInvalidValue)
			}
			return nil
		},
		Validate: (*Operation).Validate,
		Clone:    (*Operation).Copy,
	}.Codec()
}
