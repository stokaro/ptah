package atlasschema

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"

	"ptah.run/catalog"
)

// heldObjectDrop matches the DROP of an object a plan can create again with
// what the database held on it. It also matches the words in a literal, which
// binds a plan to more than it needs and to nothing wrong.
var heldObjectDrop = regexp.MustCompile(`(?i)\bDROP\s+(MATERIALIZED\s+)?(VIEW|FUNCTION|PROCEDURE)\b`)

// heldState is what a plan that drops a view or a routine and creates it again
// takes from the read and no serialized field of [catalog.Database] carries:
// what exists on each view, the privileges the server gives a new object, the
// grants a selector took out of the description, and the owner of each
// routine.
type heldState struct {
	ViewParts          []catalog.ViewParts         `json:"view_parts,omitempty"`
	CreationPrivileges []catalog.CreationPrivilege `json:"creation_privileges,omitempty"`
	Grants             []catalog.Grant             `json:"grants,omitempty"`
	RoutineOwners      []routineOwner              `json:"routine_owners,omitempty"`
}

// routineOwner is the owner of one overload.
type routineOwner struct {
	Schema    string `json:"schema,omitempty"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
	Owner     string `json:"owner"`
}

// heldStateSource is the held state of current as text, where a statement of
// bodies drops an object that has any, and empty otherwise. A plan that drops
// no such object restores nothing from it, so a new comment on some view does
// not make that plan stale.
func heldStateSource(current *catalog.Database, bodies []string) (string, error) {
	if !slices.ContainsFunc(bodies, heldObjectDrop.MatchString) {
		return "", nil
	}
	held := heldState{
		ViewParts:          current.ViewParts,
		CreationPrivileges: current.CreationPrivileges,
		Grants:             current.OutOfScope.Grants,
	}
	for _, function := range current.Functions {
		if function.Owner != "" {
			held.RoutineOwners = append(held.RoutineOwners, routineOwner{
				Schema: function.Schema, Name: function.Name, Arguments: function.Parameters, Owner: function.Owner,
			})
		}
	}
	encoded, err := json.Marshal(held)
	if err != nil {
		return "", fmt.Errorf("encode what the database holds on its views and routines: %w", err)
	}
	if string(encoded) == "{}" {
		return "", nil
	}
	return string(encoded), nil
}
