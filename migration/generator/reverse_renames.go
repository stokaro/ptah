package generator

import (
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/planshape"
)

func inverseDeclaredRenames(renames []difftypes.DeclaredRename) []difftypes.DeclaredRename {
	inverse := slices.Clone(renames)
	slices.Reverse(inverse)
	for i := range inverse {
		inverse[i].From, inverse[i].To = inverse[i].To, inverse[i].From
	}
	return inverse
}

// alignRollbackWithRenames keeps each inverse rename where the plan placed it,
// so catalog shaping can only move steps within the ordinary rollback delta.
func alignRollbackWithRenames(dialect string, forward, reverse []ast.Node, diff *difftypes.SchemaDiff) []ast.Node {
	if len(diff.Renames) == 0 {
		return planshape.AlignRollback(dialect, forward, reverse, diff)
	}
	if diff.RenamesAfterChanges {
		boundary := len(reverse) - len(diff.Renames)
		return slices.Concat(planshape.AlignRollback(dialect, forward, reverse[:boundary], diff), reverse[boundary:])
	}
	boundary := len(diff.Renames)
	return slices.Concat(reverse[:boundary], planshape.AlignRollback(dialect, forward, reverse[boundary:], diff))
}

func refuseSplitDeclaredRenames(diff *difftypes.SchemaDiff) error {
	if len(diff.Renames) != 0 {
		return fmt.Errorf("%w: a plan with declared renames cannot be split across autocommit migrations",
			ptaherr.ErrUnsupportedFeature)
	}
	return nil
}
