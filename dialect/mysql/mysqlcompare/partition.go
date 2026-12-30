package mysqlcompare

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqldiff"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/mysqlpartition"
)

// PartitionService compares the partitioning of MySQL and MariaDB tables.
// Its zero value is ready for concurrent use.
type PartitionService struct{}

// CompareFacets reports a change for a table both sides hold whose declared
// partitioning differs from the one it holds, compared in the form
// [mysqlpartition.Comparable] gives, since the server stores an expression
// and a bound in its own spelling.
//
// A table declared without partitioning is not partitioned when its source
// claims to describe partitioning; a source that makes no claim keeps the
// partitioning the table holds. A current table without an observation is
// not partitioned when the read claims to describe it. An explicit knowledge
// limit on either side, such as a form the read does not model, is reported
// as undecided. The declarations are returned as they were. Invalid input and
// cancellation return a zero result.
func (PartitionService) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	if ctx == nil {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: comparison requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	if request.Target != platform.MySQL && request.Target != platform.MariaDB {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: MySQL partitioning comparison on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{mysqlschema.PartitionKind}) {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: unsupported MySQL partitioning comparison kinds", schemaext.ErrInvalidValue)
	}
	result := schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired}
	result.Desired.Records = slices.Clone(result.Desired.Records)
	for _, owner := range request.Owners {
		if err := ctx.Err(); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if owner.Subject.Kind != objectidentity.KindTable {
			return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: MySQL partitioning attaches to a table, not %s", schemaext.ErrInvalidValue, owner.Subject)
		}
		change, undecided, err := comparePartition(request, owner)
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if change != nil {
			result.Changes = append(result.Changes, schemaext.FacetChange{Kind: mysqlschema.PartitionKind,
				Change: schemaext.ChangeRecord{Subject: owner.Subject, Value: change}})
		}
		if undecided != "" {
			result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: mysqlschema.PartitionKind, Subject: owner.Subject, Reason: undecided})
		}
	}
	return result, ctx.Err()
}

// comparePartition returns the change one table needs, or the reason it
// cannot be decided. Each value is validated, a table on one side only
// included.
func comparePartition(request schemaext.FacetComparisonRequest, owner schemaext.ParentState) (*mysqldiff.Partition, string, error) {
	desired, current, err := partitionsOf(request, owner)
	if err != nil {
		return nil, "", err
	}
	if !owner.Desired || !owner.Current || !request.Includes(mysqlschema.PartitionKind, owner.Subject) {
		return nil, "", nil
	}
	if reason := limitedPartition(request.Desired.Coverage, owner.Subject); reason != "" {
		return nil, "the desired source could not describe the table's MySQL partitioning: " + reason, nil
	}
	if reason := limitedPartition(request.Current.Coverage, owner.Subject); reason != "" {
		return nil, "the table's MySQL partitioning was not fully read: " + reason, nil
	}
	if desired == nil && !describesPartition(request.Desired.Coverage, owner.Subject) {
		return nil, "", nil
	}
	if current == nil && !describesPartition(request.Current.Coverage, owner.Subject) {
		if desired != nil {
			return nil, "the current source does not describe the table's MySQL partitioning", nil
		}
		return nil, "", nil
	}
	switch {
	case desired == nil && current == nil:
		return nil, "", nil
	case desired != nil && current != nil && mysqlpartition.Equivalent(mysqlschema.Partitioning(*desired), mysqlschema.Partitioning(*current)):
		return nil, "", nil
	}
	change := &mysqldiff.Partition{}
	if current != nil {
		change.Before = new(mysqlschema.ObservedPartition(mysqlschema.Partitioning(*current).Copy()))
	}
	if desired != nil {
		change.After = new(mysqlschema.DesiredPartition(mysqlschema.Partitioning(*desired).Copy()))
	}
	return change, "", nil
}

// partitionsOf returns the desired and the current partitioning of one table,
// each validated, nil where that side holds none.
func partitionsOf(request schemaext.FacetComparisonRequest, owner schemaext.ParentState) (*mysqlschema.DesiredPartition, *mysqlschema.ObservedPartition, error) {
	desired, _, err := schemaext.FacetAs[*mysqlschema.DesiredPartition](facetsOf(request.Desired, owner.Subject), mysqlschema.PartitionKind)
	if err != nil {
		return nil, nil, err
	}
	if desired != nil {
		if err := mysqlschema.ValidateDesiredPartition(desired); err != nil {
			return nil, nil, err
		}
	}
	current, _, err := schemaext.FacetAs[*mysqlschema.ObservedPartition](facetsOf(request.Current, owner.Subject), mysqlschema.PartitionKind)
	if err != nil {
		return nil, nil, err
	}
	if current != nil {
		if err := mysqlschema.ValidateObservedPartition(current); err != nil {
			return nil, nil, err
		}
	}
	return desired, current, nil
}

// describesPartition reports a claim that the source describes the
// partitioning of subject, so partitioning it does not hold is partitioning
// the table does not have.
func describesPartition(coverage schemaext.Coverage, subject objectidentity.ID) bool {
	switch coverage.Lookup(mysqlschema.PartitionKind, subject).State {
	case schemaext.Complete, schemaext.Absent, schemaext.Defaulted:
		return true
	default:
		return false
	}
}

// limitedPartition returns the reason of an explicit claim that the source
// could not describe the partitioning of subject, and "" for none.
func limitedPartition(coverage schemaext.Coverage, subject objectidentity.ID) string {
	knowledge, found := coverage.SubjectKnowledge(mysqlschema.PartitionKind, subject)
	if found && (knowledge.State == schemaext.Uninspected || knowledge.State == schemaext.Unrepresentable) {
		return knowledge.Reason
	}
	return ""
}
