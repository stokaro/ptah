package postgres

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/difftypes"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgpublication"
)

// keepPublicationOwners returns changes with each publication a change drops
// and creates again given back to the owner the read reported, where no
// declaration names one. CREATE PUBLICATION gives the publication to the role
// that runs it, so without this a rebuild would move an unmanaged publication
// to whichever role applies the plan. The owner is restored rather than
// decided, as a rebuilt view's is (see keepHeldOwner): a declaration that
// names an owner keeps it, and a publication the role that read the database
// owns, or one whose owner the read does not report, is created as it is. The
// rollback the reversal plans gives the publication back to the same owner.
//
// PostgreSQL requires the owner of a publication FOR ALL TABLES or FOR TABLES
// IN SCHEMA to be a superuser. Where the publication is created again in such
// a form and the owner is not one once the plan's role changes have run, as
// far as the read and those changes say, the plan is refused: giving the
// publication back would fail at the server, and keeping it with the applying
// role would hand it over in silence. Where nothing says whether the owner is
// a superuser, the plan gives the publication back and the server decides.
//
// changes is not changed: a record that receives an owner is a copy.
func keepPublicationOwners(diff *difftypes.SchemaDiff, changes []schemaext.ChangeRecord) ([]schemaext.ChangeRecord, error) {
	kept := slices.Clone(changes)
	for i, record := range kept {
		change, ok := record.Value.(*pgpublication.Change)
		if !ok || !change.Rebuild || change.Before == nil || change.After == nil || change.Owner != "" {
			continue
		}
		held := change.Before.Owner
		if held == "" || held == diff.ConnectedRole {
			continue
		}
		form, restricted := superuserForm(change.After)
		if superuser, known := superuserAfterRoleChanges(diff, held); restricted && known && !superuser {
			return nil, fmt.Errorf("%w: publication %q: the plan drops it and creates it again %s, and its owner %q is not a superuser, "+
				"which PostgreSQL requires of the owner of such a publication; declare an owner that is a superuser, or make %q one",
				ptaherr.ErrUnsupportedFeature, pgpublication.Name(record.Subject), form, held, held)
		}
		given := change.Copy()
		given.Owner = held
		kept[i].Value = given
	}
	return kept, nil
}

// superuserForm is the membership clause of publication when PostgreSQL
// requires its owner to be a superuser, FOR ALL TABLES or FOR TABLES IN
// SCHEMA, and restricted is false for a publication that names its tables.
func superuserForm(publication *pgpublication.DesiredPublication) (form string, restricted bool) {
	switch {
	case publication.AllTables:
		return "FOR ALL TABLES", true
	case len(publication.Schemas) != 0:
		return "FOR TABLES IN SCHEMA", true
	}
	return "", false
}

// superuserAfterRoleChanges reports whether role is a superuser once the
// plan's role changes have run, and known reports that something says so: a
// change of the role's superuser attribute the plan makes, or otherwise what
// the read reported ([difftypes.SchemaDiff.CurrentSuperuser]).
func superuserAfterRoleChanges(diff *difftypes.SchemaDiff, role string) (superuser, known bool) {
	for _, modified := range diff.RolesModified {
		if modified.RoleName != role {
			continue
		}
		if _, after, found := strings.Cut(modified.Changes["superuser"], " -> "); found {
			if value, err := strconv.ParseBool(after); err == nil {
				return value, true
			}
		}
	}
	superuser, known = diff.CurrentSuperuser[role]
	return superuser, known
}
