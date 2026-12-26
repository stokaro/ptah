package postgres

import (
	"slices"

	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgpublication"
)

// keepPublicationOwners returns changes with each publication a change drops
// and creates again given back to the owner the read reported, where no
// declaration names one. CREATE PUBLICATION gives the publication to the role
// that runs it, so without this a rebuild would move an unmanaged publication
// to whichever role applies the plan. The owner is restored rather than
// decided, as a rebuilt view's is (see takeHeldOwner): a declaration that
// names an owner keeps it, and a publication the role the plan connects as
// owns, or one whose owner the read does not report, is created as it is. The
// rollback the reversal plans gives the publication back to the same owner.
//
// No attribute of the owner decides whether giving the publication back
// succeeds, so the plan checks none and the server decides. A superuser may
// give a publication FOR ALL TABLES or FOR TABLES IN SCHEMA to a role that is
// not one, and a role that is not a superuser cannot create either form.
//
// changes is not changed: a record that receives an owner is a copy.
func keepPublicationOwners(diff *difftypes.SchemaDiff, changes []schemaext.ChangeRecord) []schemaext.ChangeRecord {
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
		given := change.Copy()
		given.Owner = held
		kept[i].Value = given
	}
	return kept
}
