package providerhost

import (
	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemamodel"
	protocol "ptah.run/provider-sdk/protocol/experimental"
)

func copyPlanningPointer[T any](value *T) *T {
	if value == nil {
		return nil
	}
	return new(*value)
}
func planningInt64Pointer(value *int) *int64 {
	if value == nil {
		return nil
	}
	return new(int64(*value))
}
func optionalPlanningIdentity(value objectidentity.ID) *protocol.ComparisonIdentity {
	if value == (objectidentity.ID{}) {
		return nil
	}
	return comparisonIdentity(value)
}

// plannedIndexPartFields are the fields of a key both models share with the
// protocol. A key that states anything else, such as a collation, is refused.
var plannedIndexPartFields = []string{"Name", "Expr", "Operator", "Prefix", "Desc", "NullsOrder"}

func declaredPlanningIndexParts(parts []schemamodel.IndexPart) ([]*protocol.CapturedIndexPart, error) {
	result := make([]*protocol.CapturedIndexPart, len(parts))
	for i, part := range parts {
		if err := onlyFields(part, plannedIndexPartFields...); err != nil {
			return nil, err
		}
		result[i] = &protocol.CapturedIndexPart{Column: part.Name, Expression: part.Expr, OperatorClass: part.Operator, Prefix: part.Prefix, Descending: part.Desc, Nulls: part.NullsOrder}
	}
	return result, nil
}

func observedPlanningIndexParts(parts []catalog.IndexPart) ([]*protocol.CapturedIndexPart, error) {
	result := make([]*protocol.CapturedIndexPart, len(parts))
	for i, part := range parts {
		if err := onlyFields(part, plannedIndexPartFields...); err != nil {
			return nil, err
		}
		result[i] = &protocol.CapturedIndexPart{Column: part.Name, Expression: part.Expr, OperatorClass: part.Operator, Prefix: part.Prefix, Descending: part.Desc, Nulls: part.NullsOrder}
	}
	return result, nil
}
