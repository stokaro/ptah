// Package privilegereverse restores captured default ACLs without enumerating
// the server's interpretation of ALL. It performs no catalog reads.
package privilegereverse

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgdefaultprivilege"
	"ptah.run/internal/ownerservice"
)

var serviceOwner = ownerservice.Owner{Label: "default privilege", Serves: platform.IsPostgresFamily}

// Service reconstructs the entire prior ACL delta. A grant of ALL can add only
// part of its rights when some already exist, so revoking ALL alone is not its
// inverse. The captured before value supplies the rights that must remain.
type Service struct{}

// ReverseChanges returns exact restoration changes in input order. An unread
// initial ACL refuses the entire batch; no inverse guesses that it was empty.
func (Service) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return serviceOwner.Reverse(ctx, request, reverse)
}

func reverse(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	change, ok := record.Value.(*pgdefaultprivilege.Change)
	if !ok {
		return schemaext.Reversal{}, fmt.Errorf("%w: default privilege reversal got %T", schemaext.ErrInvalidValue, record.Value)
	}
	if err := change.Validate(); err != nil {
		return schemaext.Reversal{}, err
	}
	if _, err := pgdefaultprivilege.IdentityOf(record.Subject); err != nil {
		return schemaext.Reversal{}, err
	}
	if change.Before == nil || change.UnknownBefore {
		return schemaext.Reversal{}, fmt.Errorf("%w: default privilege initial ACL is not captured for %s", schemaext.ErrIrreversible, record.Subject)
	}
	return schemaext.Reversal{Change: schemaext.ChangeRecord{Subject: record.Subject, Value: &pgdefaultprivilege.Change{Restore: change.Before.Copy()}},
		Strategy: "restore the captured default ACL, including its grant options and built-in revocations"}, nil
}
