// Package tsdiff owns captured directional changes to TimescaleDB state: a
// surviving table's hypertable settings and a continuous aggregate. Each change
// carries complete operands and its conservative safety effect, and contains
// no plan, SQL or database access.
package tsdiff

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/timescaledb/tsschema"
	"ptah.run/internal/wireshape"
)

const (
	// HypertableKind identifies a change to a surviving table's partitioning.
	HypertableKind schemaext.Kind = "ptah.run/timescaledb/hypertable-change"
	// ContinuousAggregateKind identifies a change to one continuous aggregate.
	ContinuousAggregateKind schemaext.Kind = "ptah.run/timescaledb/continuous-aggregate-change"
)

// Hypertable records how a surviving table's partitioning differs. A nil
// Before is an ordinary table the declaration partitions; a nil After is a
// hypertable the declaration leaves ordinary. Both describe established state,
// never an unread one. Creation and removal of the table itself carry its
// settings with the common table lifecycle and never appear here.
type Hypertable struct {
	Before *tsschema.ObservedHypertable `json:"before"`
	After  *tsschema.DesiredHypertable  `json:"after"`
}

// Kind returns the stable change identity.
func (*Hypertable) Kind() schemaext.Kind { return HypertableKind }

// CloneChange returns independent operands. A nil receiver remains typed nil.
func (v *Hypertable) CloneChange() schemaext.ChangeValue {
	if v == nil {
		return (*Hypertable)(nil)
	}
	cloned := &Hypertable{}
	if v.Before != nil {
		cloned.Before = new(*v.Before)
	}
	if v.After != nil {
		cloned.After = new(*v.After)
	}
	return cloned
}

// Validate refuses missing or invalid operands and a pair that agrees.
func (v *Hypertable) Validate() error {
	if v == nil || (v.Before == nil && v.After == nil) {
		return fmt.Errorf("%w: a hypertable change requires a before or after operand", schemaext.ErrInvalidValue)
	}
	if v.Before != nil {
		if err := tsschema.ValidateObservedHypertable(v.Before); err != nil {
			return err
		}
	}
	if v.After != nil {
		if err := tsschema.ValidateDesiredHypertable(v.After); err != nil {
			return err
		}
	}
	if v.Before != nil && v.After != nil && tsschema.SamePartitioning(v.After, v.Before) {
		return fmt.Errorf("%w: hypertable operands describe the same partitioning", schemaext.ErrInvalidValue)
	}
	return nil
}

// Effect records the consequences the operands establish. Partitioning an
// existing table changes where its rows live; there is no statement that undoes
// it, which is why a removal or a repartitioning is refused by its planner.
func (v *Hypertable) Effect() schemaext.Effect {
	if v == nil || v.Validate() != nil {
		return schemaext.Effect{}
	}
	switch {
	case v.Before == nil:
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "create_hypertable partitions the table into chunks; TimescaleDB has no statement that turns it back into an ordinary table"}
	case v.After == nil:
		return schemaext.Effect{Impact: schemaext.Destructive, Reason: "turning a hypertable back into an ordinary table needs its rows copied out of every chunk"}
	default:
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "repartitioning a hypertable changes where its rows live"}
	}
}

// ContinuousAggregate records a change to one aggregate. A nil Before creates
// it, and a nil After drops it. Both together set the option in place where the
// option is all that differs ([ContinuousAggregate.SetsOption]), and replace
// the aggregate otherwise: there is no CREATE OR REPLACE for one.
type ContinuousAggregate struct {
	Before *tsschema.ObservedContinuousAggregate `json:"before"`
	After  *tsschema.DesiredContinuousAggregate  `json:"after"`
	// ReadBy names, schema-qualified where the read qualifies them, the other
	// aggregates the read found whose definitions name this one, for a change
	// that drops it. The server refuses the drop while one of them exists, and
	// its message names internal views rather than the aggregate.
	ReadBy []string `json:"read_by,omitempty"`
}

// Kind returns the stable change identity.
func (*ContinuousAggregate) Kind() schemaext.Kind { return ContinuousAggregateKind }

// CloneChange returns independent operands. A nil receiver remains typed nil.
func (v *ContinuousAggregate) CloneChange() schemaext.ChangeValue { return v.Copy() }

// Copy is [ContinuousAggregate.CloneChange] without the interface: it shares
// no operand with v, and a nil receiver returns nil.
func (v *ContinuousAggregate) Copy() *ContinuousAggregate {
	if v == nil {
		return nil
	}
	return &ContinuousAggregate{Before: v.Before.Copy(), After: v.After.Copy(), ReadBy: slices.Clone(v.ReadBy)}
}

// Validate refuses missing or invalid operands.
func (v *ContinuousAggregate) Validate() error {
	if v == nil || (v.Before == nil && v.After == nil) {
		return fmt.Errorf("%w: a continuous aggregate change requires a before or after operand", schemaext.ErrInvalidValue)
	}
	if v.Before != nil {
		if err := tsschema.ValidateObservedContinuousAggregate(v.Before); err != nil {
			return err
		}
	}
	if v.After != nil {
		if err := tsschema.ValidateDesiredContinuousAggregate(v.After); err != nil {
			return err
		}
	}
	return nil
}

// SetsOption reports whether the change sets materialized_only on an aggregate
// that keeps its body. ALTER MATERIALIZED VIEW does that in place, and the
// aggregate keeps the data it holds. The option only decides how queries read
// the aggregate, and where a retention policy has removed the raw rows, a new
// aggregate could not be filled again.
func (v *ContinuousAggregate) SetsOption() bool {
	return v != nil && v.Before != nil && v.After != nil && v.After.MaterializedOnly != nil && tsschema.SameBody(v.After, v.Before)
}

// Effect records what the change does to the aggregate's materialized data.
// The aggregate is created WITH NO DATA, so a replacement leaves it empty until
// an operator refreshes it.
func (v *ContinuousAggregate) Effect() schemaext.Effect {
	if v == nil || v.Validate() != nil {
		return schemaext.Effect{}
	}
	switch {
	case v.Before == nil:
		return schemaext.Effect{Impact: schemaext.Additive, Reason: "creates a continuous aggregate WITH NO DATA; its first refresh is run separately"}
	case v.After == nil:
		return schemaext.Effect{Impact: schemaext.Destructive, Reason: "DROP MATERIALIZED VIEW discards the aggregate and its materialized data"}
	case v.SetsOption():
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "materialized_only decides whether a query on the aggregate also reads the raw rows since the last refresh; the materialized data stays"}
	default:
		return schemaext.Effect{Impact: schemaext.Destructive, Reason: "replacing a continuous aggregate drops its materialized data; the new one is empty until a refresh, " +
			"which cannot restore a period whose raw rows are gone"}
	}
}

// Codecs returns the version-one change codecs.
func Codecs() []schemaext.Codec {
	return []schemaext.Codec{HypertableCodec(), ContinuousAggregateCodec()}
}

// HypertableCodec describes the complete before/after wire of a hypertable change.
func HypertableCodec() schemaext.Codec {
	return changeCodec(&Hypertable{}, tsschema.HypertableCodecs(), "hypertable")
}

// ContinuousAggregateCodec describes the complete before/after wire of an
// aggregate change.
func ContinuousAggregateCodec() schemaext.Codec {
	return changeCodec(&ContinuousAggregate{}, tsschema.ContinuousAggregateCodecs(), "continuous aggregate", "read_by")
}

// changeCodec describes a change of family with the operands before and after,
// each null where the change does not have that side. lists are the optional
// lists of names the family adds to them. Every refusal is a
// [schemaext.InvalidModelError].
func changeCodec[T interface {
	schemaext.ChangeValue
	Validate() error
}](prototype T, models []schemaext.Codec, family string, lists ...string) schemaext.Codec {
	// tsschema returns each model's codecs as desired, then observed.
	desired, observed := models[0], models[1]
	var definition strings.Builder
	fmt.Fprintf(&definition, `{"type":"object","required":["before","after"],"additionalProperties":false,"properties":{`+
		`"before":{"anyOf":[{"type":"null"},%s]},"after":{"anyOf":[{"type":"null"},%s]}`, observed.Definition, desired.Definition)
	for _, name := range lists {
		fmt.Fprintf(&definition, `,%q:{"type":"array","items":{"type":"string","minLength":1}}`, name)
	}
	definition.WriteString("}}")
	sides := []string{"before", "after"}
	keys := slices.Concat(sides, lists)
	return schemaext.ModelCodec[T]{
		Prototype: prototype, Representation: schemaext.Change, Version: 1, Definition: json.RawMessage(definition.String()),
		// A list written as null reads as one the change leaves out.
		Shape: wireshape.Change(schemaext.ObjectShape{Name: "TimescaleDB " + family + " change",
			Allowed: keys, Required: sides, Nullable: keys}, models),
		Validate: T.Validate,
		Clone:    wireshape.CloneChange[T],
	}.Codec()
}

// RemovesState reports a drop so additive schema tests keep unrelated objects.
func (v *ContinuousAggregate) RemovesState() bool {
	return v != nil && v.Before != nil && v.After == nil
}
