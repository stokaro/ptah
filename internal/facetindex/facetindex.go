// Package facetindex finds the settings of one object in a facet comparison
// without reading the records of every other. An owner compares the settings of
// each table, index or role of a schema, and each comparison asks for both sides
// of one object; a request indexed once answers that from a map.
//
// The feature owners and the engine that checks their replies use it. It reads
// requests alone and knows no model.
package facetindex

import (
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// Comparison is a facet comparison request with its records and owners indexed
// by object. The request is not copied, so it must not change while the
// Comparison is in use. Where a request holds two records for one object, which
// the engine never builds, the first one counts.
type Comparison struct {
	schemaext.FacetComparisonRequest

	desired, current, owners map[objectidentity.Key]int
	// adopted holds where [Comparison.Edit] put a record the request had none
	// for.
	adopted map[objectidentity.Key]int
}

// New indexes request.
func New(request schemaext.FacetComparisonRequest) Comparison {
	return Comparison{
		FacetComparisonRequest: request,
		desired:                index(request.Desired.Records, func(record schemaext.FacetRecord) objectidentity.ID { return record.Subject }),
		current:                index(request.Current.Records, func(record schemaext.FacetRecord) objectidentity.ID { return record.Subject }),
		owners:                 index(request.Owners, func(owner schemaext.ParentState) objectidentity.ID { return owner.Subject }),
		adopted:                make(map[objectidentity.Key]int),
	}
}

func index[T any](values []T, subject func(T) objectidentity.ID) map[objectidentity.Key]int {
	positions := make(map[objectidentity.Key]int, len(values))
	for position, value := range values {
		key := subject(value).Key()
		if _, found := positions[key]; !found {
			positions[key] = position
		}
	}
	return positions
}

// DesiredValues returns the declared settings of subject, empty for none.
func (c Comparison) DesiredValues(subject objectidentity.ID) schemaext.Facets {
	if position, found := c.desired[subject.Key()]; found {
		return c.Desired.Records[position].Values
	}
	return schemaext.Facets{}
}

// CurrentValues returns the settings the current side holds for subject, empty
// for none.
func (c Comparison) CurrentValues(subject objectidentity.ID) schemaext.Facets {
	record, _ := c.CurrentRecord(subject)
	return record.Values
}

// CurrentRecord returns the record of subject on the current side, whose own
// subject is spelled as that side spells it.
func (c Comparison) CurrentRecord(subject objectidentity.ID) (schemaext.FacetRecord, bool) {
	position, found := c.current[subject.Key()]
	if !found {
		return schemaext.FacetRecord{}, false
	}
	return c.Current.Records[position], true
}

// Owner returns the lifecycle of subject among the owners of the request.
func (c Comparison) Owner(subject objectidentity.ID) (schemaext.ParentState, bool) {
	position, found := c.owners[subject.Key()]
	if !found {
		return schemaext.ParentState{}, false
	}
	return c.Owners[position], true
}

// Includes answers as [schemaext.FacetComparisonRequest.Includes] does.
func (c Comparison) Includes(kind schemaext.Kind, subject objectidentity.ID) bool {
	position, found := c.desired[subject.Key()]
	if !found {
		return true
	}
	values := c.Desired.Records[position].Values
	return !slices.Contains(values.DeclaredKinds(), kind) || slices.Contains(values.Kinds(), kind)
}

// Edit replaces the declared settings of subject in result with what edit makes
// of them, and adds a record for a subject that has none. result must hold the
// desired records of the request, in their order, in an array of its own.
func (c Comparison) Edit(result *schemaext.FacetComparisonResult, subject objectidentity.ID, edit func(schemaext.Facets) (schemaext.Facets, error)) error {
	key := subject.Key()
	position, found := c.desired[key]
	if !found {
		position, found = c.adopted[key]
	}
	if !found {
		values, err := edit(schemaext.Facets{})
		if err != nil {
			return err
		}
		c.adopted[key] = len(result.Desired.Records)
		result.Desired.Records = append(result.Desired.Records, schemaext.FacetRecord{Subject: subject, Values: values})
		return nil
	}
	values, err := edit(result.Desired.Records[position].Values)
	if err != nil {
		return err
	}
	result.Desired.Records[position].Values = values
	return nil
}

// Adopt adds value to the declared settings of subject in result: what the
// current side holds, for a source that leaves it unmanaged. See
// [Comparison.Edit].
func (c Comparison) Adopt(result *schemaext.FacetComparisonResult, subject objectidentity.ID, value schemaext.Value) error {
	return c.Edit(result, subject, func(values schemaext.Facets) (schemaext.Facets, error) { return values.With(value) })
}
