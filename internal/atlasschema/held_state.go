package atlasschema

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/deporder"
)

// heldObjectDrop matches the DROP of an object a plan can create again with
// what the database held on it, and the name behind it. It also matches the
// words in a literal, which binds a plan to more than it needs and to nothing
// wrong.
var heldObjectDrop = regexp.MustCompile(`(?i)\bDROP\s+(?:MATERIALIZED\s+)?(VIEW|FUNCTION|PROCEDURE)\b(?:\s+IF\s+EXISTS\b)?` +
	`(?:\s+((?:"(?:[^"]|"")+"|[\p{L}_][\p{L}\p{N}_$]*)(?:\s*\.\s*(?:"(?:[^"]|"")+"|[\p{L}_][\p{L}\p{N}_$]*))*)(\s*,)?)?`)

// heldDrops is the objects the statements of a plan drop.
type heldDrops struct {
	views, routines []string
	// unread reports a DROP whose names this reader does not take apart, such
	// as a list in a plan somebody edited, so every object counts.
	unread    bool
	semantics identifier.Semantics
}

func readHeldDrops(bodies []string, semantics identifier.Semantics) heldDrops {
	drops := heldDrops{semantics: semantics}
	for _, body := range bodies {
		for _, drop := range heldObjectDrop.FindAllStringSubmatch(body, -1) {
			kind, name, listed := drop[1], drop[2], drop[3]
			switch {
			case name == "" || listed != "":
				drops.unread = true
			case strings.EqualFold(kind, "VIEW"):
				drops.views = append(drops.views, name)
			default:
				drops.routines = append(drops.routines, name)
			}
		}
	}
	return drops
}

func (d heldDrops) none() bool {
	return !d.unread && len(d.views) == 0 && len(d.routines) == 0
}

// drops reports whether one of names is the object named name in schema.
func (d heldDrops) drops(names []string, schema, name string) bool {
	return d.unread || slices.ContainsFunc(names, func(dropped string) bool {
		return deporder.ReferencesRelation(dropped, catalog.QualifyTableName(schema, name), d.semantics)
	})
}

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

// heldStateSource is the part of current's held state the statements of bodies
// write back, as text, empty where they write none. Only what is on an object
// they drop counts, and the default privileges of the kinds they create: a new
// comment on another view does not make the plan stale.
func heldStateSource(current *catalog.Database, bodies []string, semantics identifier.Semantics) (string, error) {
	drops := readHeldDrops(bodies, semantics)
	if drops.none() {
		return "", nil
	}
	var held heldState
	for _, parts := range current.ViewParts {
		if drops.drops(drops.views, parts.Schema, parts.Name) {
			held.ViewParts = append(held.ViewParts, parts)
		}
	}
	for _, privilege := range current.CreationPrivileges {
		if drops.unread || privilege.ObjectType == "TABLE" && len(drops.views) > 0 || privilege.ObjectType == "FUNCTION" && len(drops.routines) > 0 {
			held.CreationPrivileges = append(held.CreationPrivileges, privilege)
		}
	}
	for _, grant := range current.OutOfScope.Grants {
		if drops.drops(slices.Concat(drops.views, drops.routines), grant.Schema, grant.ObjectName) {
			held.Grants = append(held.Grants, grant)
		}
	}
	for _, function := range current.Functions {
		if function.Owner != "" && drops.drops(drops.routines, function.Schema, function.Name) {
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
