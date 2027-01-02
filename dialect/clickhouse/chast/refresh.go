package chast

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/wireshape"
)

// ModifyRefreshKind identifies an in-place change to a refreshable
// materialized view's schedule.
const ModifyRefreshKind schemaext.Kind = "ptah.run/clickhouse/modify-refresh"

// ModifyRefresh sets the refresh schedule of a materialized view that already
// has one, keeping the rows the view holds. Use it inside
// ast.ExtensionAlterOperation with an ast.AlterTableNode naming the view, which
// is how ClickHouse spells it: `ALTER TABLE <view> MODIFY REFRESH ...`. A
// plain view cannot gain a schedule this way, a refreshable one cannot lose
// its schedule, and APPEND cannot be added or removed; each replaces the view.
type ModifyRefresh struct {
	Schedule chschema.Schedule `json:"schedule"`
}

// Kind returns the stable operation identity.
func (*ModifyRefresh) Kind() schemaext.Kind { return ModifyRefreshKind }

// CloneExtension returns an independent schedule; a nil receiver remains typed
// nil.
func (v *ModifyRefresh) CloneExtension() ast.ExtensionPayload {
	if v == nil {
		return (*ModifyRefresh)(nil)
	}
	return &ModifyRefresh{Schedule: v.Schedule.Clone()}
}

// Effect reports that the view keeps its rows and is refreshed on the new
// schedule.
func (*ModifyRefresh) Effect() schemaext.Effect {
	return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "MODIFY REFRESH changes when the view is refreshed; the rows it holds are kept"}
}

// Validate requires a valid schedule.
func (v *ModifyRefresh) Validate() error {
	if v == nil {
		return fmt.Errorf("%w: ClickHouse MODIFY REFRESH requires a schedule", schemaext.ErrInvalidValue)
	}
	return chschema.ValidateDesiredRefresh(&chschema.DesiredRefresh{Schedule: v.Schedule})
}

func refreshCodec() schemaext.Codec {
	schedule := chschema.RefreshCodecs()[0]
	keys := []string{"schedule"}
	return operationCodec(&ModifyRefresh{}, fmt.Sprintf(`{"schedule":%s}`, schedule.Definition),
		wireshape.Operation(schemaext.ObjectShape{Name: "ClickHouse MODIFY REFRESH", Allowed: keys, Required: keys}, "schedule", schedule))
}
