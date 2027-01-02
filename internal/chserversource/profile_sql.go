package chserversource

import (
	"context"
	"fmt"

	"ptah.run/core/objectidentity"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/sqlext"
	"ptah.run/dialect/clickhouse/chprofile"
)

// ProfileSQL reads CREATE SETTINGS PROFILE. A statement that names several
// profiles declares each of them. ALTER and DROP are read as the commands of a
// migration, which no schema file declares an object with.
func ProfileSQL() sqlext.Extension {
	return sqlext.Extension{Owner: chprofile.Owner, Targets: ownTargets(), Kinds: []schemaext.Kind{chprofile.Kind},
		Patterns: []sqlext.Pattern{
			{Name: "create-settings-profile", Site: sqlext.Statement, Words: []string{"CREATE", "SETTINGS", "PROFILE"}, Targeted: true},
			{Name: "create-profile", Site: sqlext.Statement, Words: []string{"CREATE", "PROFILE"}, Targeted: true},
			{Name: alterProfile, Site: sqlext.Statement, Words: []string{"ALTER", "SETTINGS", "PROFILE"}, Targeted: true},
			{Name: dropProfile, Site: sqlext.Statement, Words: []string{"DROP", "SETTINGS", "PROFILE"}, Targeted: true},
		},
		Parser:   profileStatements{},
		Coverage: func(sqlext.CoverageRequest) (schemaext.Coverage, error) { return ProfileCoverage() },
	}
}

const (
	alterProfile = "alter-settings-profile"
	dropProfile  = "drop-settings-profile"
)

type profileStatements struct{}

// ParseSQL reads each claim as the declaration of its profiles, or as the
// command of a migration.
func (profileStatements) ParseSQL(ctx context.Context, request sqlext.Request) (sqlext.Result, error) {
	if err := requireContext(ctx, "settings profile SQL"); err != nil {
		return sqlext.Result{}, err
	}
	result := sqlext.Result{Values: make([]sqlext.Value, 0, len(request.Claims))}
	for _, claim := range request.Claims {
		if claim.Pattern == alterProfile || claim.Pattern == dropProfile {
			command, err := readProfileCommand(claim.Text)
			if err != nil {
				return sqlext.Result{}, ptaherr.At(claim.Offset, fmt.Errorf("%w: %w", schemaext.ErrInvalidValue, err))
			}
			result.Values = append(result.Values, sqlext.Value{Statement: command, UnmodeledReason: migrationOnly("SETTINGS PROFILE")})
			continue
		}
		read, err := readProfiles(claim.Text)
		if err != nil {
			return sqlext.Result{}, ptaherr.At(claim.Offset, fmt.Errorf("%w: %w", schemaext.ErrInvalidValue, err))
		}
		var value sqlext.Value
		declared := make(map[objectidentity.Key]bool)
		for _, name := range read.names {
			object, err := declareProfile(name, read.Definition, "", nil)
			if err != nil {
				return sqlext.Result{}, ptaherr.At(claim.Offset, err)
			}
			if declared[object.Ref.Key()] {
				return sqlext.Result{}, ptaherr.At(claim.Offset, fmt.Errorf("%w: CREATE SETTINGS PROFILE names %q twice", schemaext.ErrDuplicate, name))
			}
			declared[object.Ref.Key()] = true
			if value.Statement == nil {
				value.Statement = &chprofile.Operation{Name: name, Change: chprofile.Change{After: object.Value.(*chprofile.Desired).Copy()}}
			}
			value.Objects = append(value.Objects, object)
		}
		result.Values = append(result.Values, value)
	}
	return result, ctx.Err()
}

// declareProfile builds the object of one declaration.
func declareProfile(name string, definition chprofile.Definition, structName string, targets []string) (schemaext.Object, error) {
	object, err := chprofile.DesiredObject(name, &chprofile.Desired{Definition: definition, StructName: structName})
	if err != nil {
		return schemaext.Object{}, fmt.Errorf("settings profile %q: %w", name, err)
	}
	return scoped(object, targets), nil
}

// declaredProfile is the declaration of an object a format writes.
func declaredProfile(object schemaext.Object) (*chprofile.Desired, error) {
	declared, ok := object.Value.(*chprofile.Desired)
	if !ok {
		return nil, fmt.Errorf("%w: a source writes declared settings profiles, not %T", schemaext.ErrInvalidValue, object.Value)
	}
	if err := chprofile.ValidateDesired(declared); err != nil {
		return nil, err
	}
	return declared, chprofile.ValidateRef(object.Ref)
}
