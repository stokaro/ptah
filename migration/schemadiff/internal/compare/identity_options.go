package compare

import (
	"cmp"
	"math/big"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/oracleidentity"
)

// applyFixedIdentitySeed compares the start and the increment of an identity
// column that keeps the ones it was created with. Only what the declaration
// states is compared: an auto-increment flag asks for a counter and not for a
// start, and it compares equal to one created with any. A value one side
// leaves out is 1, which the server takes for it.
func applyFixedIdentitySeed(colDiff *difftypes.ColumnDiff, genCol schemamodel.Field, dbCol catalog.Column) {
	stated := strings.TrimSpace(genCol.IdentityStart) != "" || strings.TrimSpace(genCol.IdentityIncrement) != ""
	if !stated || !dbCol.IsAutoIncrement && dbCol.IdentityGeneration == "" {
		return
	}
	held := identitySeed(dbCol.IdentityStart, dbCol.IdentityIncrement)
	declared := identitySeed(genCol.IdentityStart, genCol.IdentityIncrement)
	if held != declared {
		colDiff.Changes["identity_options"] = difftypes.ChangeText(held, declared)
	}
}

// identitySeed spells a start and an increment the way an option list does,
// each number without the sign, zeros and spaces that do not change it.
func identitySeed(start, increment string) string {
	return "START WITH " + plainInteger(start) + " INCREMENT BY " + plainInteger(increment)
}

func plainInteger(text string) string {
	text = cmp.Or(strings.TrimSpace(text), "1")
	number, ok := new(big.Int).SetString(strings.TrimPrefix(text, "+"), 10)
	if !ok {
		return text
	}
	return number.String()
}

// applyOracleIdentityOptions compares the options of an identity column both
// sides hold. The two sides of the change are the options that differ, as the
// MODIFY that applies it, and the one that undoes it, name them. An option
// list with a word Ptah does not know is not compared, because nothing says
// what the column holds for it.
func applyOracleIdentityOptions(colDiff *difftypes.ColumnDiff, genCol schemamodel.Field, dbCol catalog.Column) {
	if genCol.IdentityGeneration == "" || dbCol.IdentityGeneration == "" {
		return
	}
	held, heldErr := oracleidentity.Parse(dbCol.IdentityOptions, dbCol.IdentityStart, dbCol.IdentityIncrement)
	declared, declaredErr := oracleidentity.Parse(genCol.IdentityOptions, genCol.IdentityStart, genCol.IdentityIncrement)
	if heldErr != nil || declaredErr != nil {
		return
	}
	if changes := declared.Changes(held); changes != "" {
		colDiff.Changes["identity_options"] = difftypes.ChangeText(held.Changes(declared), changes)
	}
}
