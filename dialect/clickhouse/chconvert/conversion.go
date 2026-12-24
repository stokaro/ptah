// Package chconvert projects ClickHouse storage settings, refresh schedules,
// materialized view storage, view security, row policies and workload entities
// between desired and observed representations. Target default resolution
// belongs to preparation.
package chconvert

import (
	"context"
	"fmt"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/clickhouse/internal/chsql"
)

// Service preserves observed table, skipping-index, refresh-schedule,
// view-storage, view-security and row-policy properties when reconstructing a
// declaration. Projection to observed state requires fully explicit intent;
// unresolved settings cannot become claims about an inspected database.
type Service struct{}

// ConvertFeatures converts an ordered batch without mutating inputs. It accepts
// only the clickhouse target and opposite desired/observed representations.
// Invalid values or directions wrap schemaext.ErrInvalidValue; other targets
// wrap ptaherr.ErrUnsupportedDialect. Nil context is invalid. Any error,
// including cancellation, returns no partial result. An empty batch succeeds.
func (Service) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: conversion requires a context", schemaext.ErrInvalidValue)
	}
	if request.Target != "clickhouse" {
		return nil, fmt.Errorf("%w: ClickHouse conversion on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if (request.From != schemaext.Desired && request.From != schemaext.Observed) ||
		(request.To != schemaext.Desired && request.To != schemaext.Observed) || request.From == request.To {
		return nil, fmt.Errorf("%w: invalid ClickHouse conversion direction", schemaext.ErrInvalidValue)
	}
	result := make([]schemaext.Value, 0, len(request.Values))
	for _, value := range request.Values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		converted, err := convertValue(request.From, value)
		if err != nil {
			return nil, err
		}
		result = append(result, converted)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func convertValue(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	switch v := value.(type) {
	case *chschema.DesiredWorkloadEntity:
		return v.Observed()
	case *chschema.ObservedWorkloadEntity:
		if err := chschema.ValidateObservedWorkloadEntity(v); err != nil {
			return nil, err
		}
		return v.Desired(), nil
	default:
		return convertSettings(from, value)
	}
}

func convertSettings(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	if from == schemaext.Desired {
		return observedSettings(value)
	}
	return desiredSettings(value)
}

func observedSettings(value schemaext.Value) (schemaext.Value, error) {
	switch v := value.(type) {
	case *chschema.DesiredTable:
		return v.Observed()
	case *chschema.DesiredIndex:
		return v.Observed()
	case *chschema.DesiredRefresh:
		return v.Observed()
	case *chschema.DesiredRowPolicy:
		return v.Observed()
	case *chschema.DesiredViewStorage:
		return v.Observed()
	case *chschema.DesiredViewSecurity:
		return v.Observed()
	case *chschema.DesiredColumn:
		if err := chschema.ValidateDesiredColumn(v); err != nil {
			return nil, err
		}
		return v.Observed(), nil
	default:
		return nil, fmt.Errorf("%w: expected desired ClickHouse storage settings, got %T", schemaext.ErrInvalidValue, value)
	}
}

func desiredSettings(value schemaext.Value) (schemaext.Value, error) {
	switch v := value.(type) {
	case *chschema.ObservedTable:
		if err := chschema.ValidateObserved(v); err != nil {
			return nil, err
		}
		return declaredTable(v), nil
	case *chschema.ObservedIndex:
		if err := chschema.ValidateObservedIndex(v); err != nil {
			return nil, err
		}
		return v.Desired(), nil
	case *chschema.ObservedRefresh:
		if err := chschema.ValidateObservedRefresh(v); err != nil {
			return nil, err
		}
		return v.Desired(), nil
	case *chschema.ObservedRowPolicy:
		if err := chschema.ValidateObservedRowPolicy(v); err != nil {
			return nil, err
		}
		return v.Desired(), nil
	case *chschema.ObservedViewStorage:
		return chsql.DeclaredViewStorage(v)
	case *chschema.ObservedViewSecurity:
		if err := chschema.ValidateObservedViewSecurity(v); err != nil {
			return nil, err
		}
		return v.Desired(), nil
	case *chschema.ObservedColumn:
		if err := chschema.ValidateObservedColumn(v); err != nil {
			return nil, err
		}
		return v.Desired(), nil
	default:
		return nil, fmt.Errorf("%w: expected observed ClickHouse storage settings, got %T", schemaext.ErrInvalidValue, value)
	}
}

// declaredTable is the declaration of the table observed records: every
// property as observed, and the engine without the Keeper path and replica
// name where they are the server's defaults ([chsql.DeclaredEngine]), so an
// inspected or checkpointed table applies to a Replicated database on every
// supported line.
func declaredTable(observed *chschema.ObservedTable) *chschema.DesiredTable {
	declared := observed.Desired()
	declared.Engine.Value = chsql.DeclaredEngine(observed)
	return declared
}
