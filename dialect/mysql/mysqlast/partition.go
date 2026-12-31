package mysqlast

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/mysqlpartition"
)

// AlterPartitioningKind identifies an ALTER TABLE operation that changes a
// table's partitioning.
const AlterPartitioningKind schemaext.Kind = "ptah.run/mysql/alter-partitioning"

// The actions of [AlterPartitioning].
const (
	// AddPartition is `ADD PARTITION (definitions)`: new RANGE partitions
	// after the last one, or new LIST partitions.
	AddPartition = "add"
	// DropPartition is `DROP PARTITION names`, which deletes the rows the
	// partitions hold.
	DropPartition = "drop"
	// ReorganizePartition is `REORGANIZE PARTITION names INTO
	// (definitions)`, which moves the rows of the named partitions into the
	// new ones.
	ReorganizePartition = "reorganize"
	// Repartition is `PARTITION BY ...`, which rewrites every row of the
	// table into the declared partitioning.
	Repartition = "partition-by"
	// RemovePartitioning is `REMOVE PARTITIONING`, which rewrites every row
	// of the table into one unpartitioned table.
	RemovePartitioning = "remove"
)

// AlterPartitioning is one ALTER TABLE statement that changes the
// partitioning of its parent table.
type AlterPartitioning struct {
	// Action is one of the actions above.
	Action string `json:"action"`
	// Partitioning is the declared partitioning: the whole clause of
	// PARTITION BY, and the method ADD and REORGANIZE write definitions for.
	// DROP and REMOVE PARTITIONING take none.
	Partitioning *mysqlschema.Partitioning `json:"partitioning,omitempty"`
	// Names are the partitions DROP and REORGANIZE take, in order.
	Names []string `json:"names,omitempty"`
	// Partitions are the definitions ADD writes and REORGANIZE writes INTO.
	Partitions []mysqlschema.PartitionDefinition `json:"partitions,omitempty"`
}

// Kind returns the stable operation identity.
func (*AlterPartitioning) Kind() schemaext.Kind { return AlterPartitioningKind }

// CloneExtension returns independent operands; a nil receiver remains typed
// nil.
func (v *AlterPartitioning) CloneExtension() ast.ExtensionPayload { return v.Clone() }

// Clone is [AlterPartitioning.CloneExtension] without the interface. A nil
// receiver returns nil.
func (v *AlterPartitioning) Clone() *AlterPartitioning {
	if v == nil {
		return nil
	}
	result := &AlterPartitioning{Action: v.Action, Names: slices.Clone(v.Names), Partitions: slices.Clone(v.Partitions)}
	if v.Partitioning != nil {
		result.Partitioning = new(v.Partitioning.Copy())
	}
	return result
}

// Effect reports what the statement does to the table's rows.
func (v *AlterPartitioning) Effect() schemaext.Effect {
	if v == nil {
		return schemaext.Effect{}
	}
	switch v.Action {
	case AddPartition:
		return schemaext.Effect{Impact: schemaext.Additive, Reason: "ADD PARTITION adds empty partitions; on LIST and RANGE no existing row moves"}
	case DropPartition:
		return schemaext.Effect{Impact: schemaext.Destructive,
			Reason: "DROP PARTITION deletes every row partition " + strings.Join(v.Names, ", ") + " holds"}
	case ReorganizePartition:
		return schemaext.Effect{Impact: schemaext.Behavioral,
			Reason: "REORGANIZE PARTITION copies the rows of partition " + strings.Join(v.Names, ", ") +
				" into the new partitions and blocks writes to the table while it runs; a row no new partition takes fails the statement"}
	default:
		return schemaext.Effect{Impact: schemaext.Behavioral,
			Reason: "the statement rewrites every row of the table into its new layout and blocks writes to it while it runs; its rows are unchanged"}
	}
}

// Validate requires an action and the operands it takes.
func (v *AlterPartitioning) Validate() error {
	if v == nil {
		return fmt.Errorf("%w: MySQL partitioning change is nil", schemaext.ErrInvalidValue)
	}
	needsPartitioning := v.Action == AddPartition || v.Action == ReorganizePartition || v.Action == Repartition
	needsNames := v.Action == DropPartition || v.Action == ReorganizePartition
	needsPartitions := v.Action == AddPartition || v.Action == ReorganizePartition
	switch {
	case !slices.Contains([]string{AddPartition, DropPartition, ReorganizePartition, Repartition, RemovePartitioning}, v.Action):
		return fmt.Errorf("%w: MySQL partitioning action %q", schemaext.ErrInvalidValue, v.Action)
	case needsPartitioning != (v.Partitioning != nil), needsNames != (len(v.Names) > 0), needsPartitions != (len(v.Partitions) > 0):
		return fmt.Errorf("%w: MySQL partitioning action %q has operands it does not take or lacks one it needs", schemaext.ErrInvalidValue, v.Action)
	}
	if v.Partitioning != nil {
		if err := v.Partitioning.Validate(); err != nil {
			return err
		}
	}
	for _, text := range v.Names {
		if err := schemaext.ValidText("partition name", text); err != nil {
			return err
		}
	}
	return nil
}

// SQL writes the operation as the ALTER TABLE clause that follows the table's
// name. Call [AlterPartitioning.Validate] first for the reason an invalid
// operation returns an empty clause.
func (v *AlterPartitioning) SQL() string {
	if v.Validate() != nil {
		return ""
	}
	names := make([]string, 0, len(v.Names))
	for _, name := range v.Names {
		names = append(names, mysqlpartition.QuoteName(name))
	}
	switch v.Action {
	case AddPartition:
		return "ADD PARTITION (" + mysqlpartition.Definitions(*v.Partitioning, v.Partitions) + ")"
	case DropPartition:
		return "DROP PARTITION " + strings.Join(names, ", ")
	case ReorganizePartition:
		return "REORGANIZE PARTITION " + strings.Join(names, ", ") + " INTO (" + mysqlpartition.Definitions(*v.Partitioning, v.Partitions) + ")"
	case Repartition:
		return "PARTITION BY " + mysqlpartition.Clause(*v.Partitioning)
	case RemovePartitioning:
		return "REMOVE PARTITIONING"
	default:
		return ""
	}
}

// PartitionChanges returns the statements that change a table partitioned as
// before into one partitioned as after, in order; nil stands for a table that
// is not partitioned. Equivalent partitionings, compared as
// [mysqlpartition.Equivalent] compares them, need none.
//
// Partitioning a table, removing its partitioning, and changing its method or
// key rewrite the table with PARTITION BY or REMOVE PARTITIONING, and so does
// any change to HASH or KEY partitions. For RANGE and LIST with the same key
// the change is narrowed to the partitions that differ:
//
//   - RANGE partitions are compared by position. Partitions added after the
//     last one are added with ADD PARTITION, partitions removed are dropped
//     with DROP PARTITION, and a span that changes otherwise is reorganized
//     into the declared partitions with REORGANIZE PARTITION.
//   - LIST partitions that change or whose values move are reorganized.
//     A removed partition is dropped only when none of its values are
//     declared. Partial coverage is handled by repartitioning, which refuses
//     a table with rows that the new partitioning cannot hold.
func PartitionChanges(before, after *mysqlschema.Partitioning) []*AlterPartitioning {
	switch {
	case before == nil && after == nil:
		return nil
	case after == nil:
		return []*AlterPartitioning{{Action: RemovePartitioning}}
	case before == nil:
		return []*AlterPartitioning{repartition(*after)}
	case mysqlpartition.Equivalent(*before, *after):
		return nil
	case !mysqlpartition.SameKey(*before, *after) || after.Method == mysqlschema.PartitionHash || after.Method == mysqlschema.PartitionKey:
		return []*AlterPartitioning{repartition(*after)}
	case after.Method == mysqlschema.PartitionList:
		return listChanges(*before, *after)
	default:
		return rangeChanges(*before, *after)
	}
}

func repartition(after mysqlschema.Partitioning) *AlterPartitioning {
	return &AlterPartitioning{Action: Repartition, Partitioning: new(after.Copy())}
}

// sameDefinition compares two partitions of p, a partitioning by their
// method and key, in their comparable forms.
func sameDefinition(p mysqlschema.Partitioning, a, b mysqlschema.PartitionDefinition) bool {
	return a.Comment == b.Comment && strings.EqualFold(a.Name, b.Name) && mysqlpartition.ComparableBound(p, a.Values) == mysqlpartition.ComparableBound(p, b.Values)
}

func rangeChanges(before, after mysqlschema.Partitioning) []*AlterPartitioning {
	b, a := before.Partitions, after.Partitions
	prefix := 0
	for prefix < len(b) && prefix < len(a) && sameDefinition(after, b[prefix], a[prefix]) {
		prefix++
	}
	suffix := 0
	for suffix < len(b)-prefix && suffix < len(a)-prefix && sameDefinition(after, b[len(b)-1-suffix], a[len(a)-1-suffix]) {
		suffix++
	}
	taken, written := b[prefix:len(b)-suffix], a[prefix:len(a)-suffix]
	switch {
	case len(taken) == 0 && suffix == 0:
		return []*AlterPartitioning{{Action: AddPartition, Partitioning: new(after.Copy()), Partitions: slices.Clone(written)}}
	case len(written) == 0:
		return []*AlterPartitioning{{Action: DropPartition, Names: names(taken)}}
	case len(taken) == 0:
		// Partitions inserted before a partition that stays: the server adds
		// RANGE partitions only after the last one, so the one after them is
		// reorganized into them and itself.
		taken, written = b[prefix:prefix+1], a[prefix:len(a)-suffix+1]
	}
	return []*AlterPartitioning{{Action: ReorganizePartition, Partitioning: new(after.Copy()), Names: names(taken), Partitions: slices.Clone(written)}}
}

func listChanges(before, after mysqlschema.Partitioning) []*AlterPartitioning {
	held := make(map[string]mysqlschema.PartitionDefinition, len(before.Partitions))
	for _, partition := range before.Partitions {
		held[strings.ToLower(partition.Name)] = partition
	}
	declared := make(map[string]mysqlschema.PartitionDefinition, len(after.Partitions))
	declaredValues := make(map[string]bool)
	var written []mysqlschema.PartitionDefinition
	for _, partition := range after.Partitions {
		declared[strings.ToLower(partition.Name)] = partition
		for _, value := range mysqlpartition.ComparableListValues(after, partition.Values) {
			declaredValues[value] = true
		}
		current, found := held[strings.ToLower(partition.Name)]
		if !found || !sameDefinition(after, current, partition) {
			written = append(written, partition)
		}
	}
	var moved, dropped []string
	for _, partition := range before.Partitions {
		target, stays := declared[strings.ToLower(partition.Name)]
		if stays && sameDefinition(after, partition, target) {
			continue
		}
		values := mysqlpartition.ComparableListValues(before, partition.Values)
		retained := 0
		for _, value := range values {
			if declaredValues[value] {
				retained++
			}
		}
		switch {
		case !stays && retained == 0:
			dropped = append(dropped, partition.Name)
		case retained != len(values):
			return []*AlterPartitioning{repartition(after)}
		default:
			moved = append(moved, partition.Name)
		}
	}
	var result []*AlterPartitioning
	switch {
	case len(moved) > 0:
		result = append(result, &AlterPartitioning{Action: ReorganizePartition, Partitioning: new(after.Copy()),
			Names: moved, Partitions: written})
	case len(written) > 0:
		result = append(result, &AlterPartitioning{Action: AddPartition, Partitioning: new(after.Copy()), Partitions: written})
	}
	// Install the new bounds before dropping legacy values. If the server
	// treats two differently written values as equal (such as under a column
	// collation), the overlap must fail before any partition is dropped.
	if len(dropped) > 0 {
		result = append(result, &AlterPartitioning{Action: DropPartition, Names: dropped})
	}
	return result
}

func names(partitions []mysqlschema.PartitionDefinition) []string {
	result := make([]string, 0, len(partitions))
	for _, partition := range partitions {
		result = append(result, partition.Name)
	}
	return result
}

var alterPartitioningShape = schemaext.ObjectShape{Name: "MySQL partitioning change",
	Allowed: []string{"action", "partitioning", "names", "partitions"}, Required: []string{"action"},
	NonEmpty: []string{"partitioning", "names", "partitions"}}

// PartitionCodecs returns the version-one codec of [AlterPartitioning]. A
// decoder accepts only the spelling the encoder writes.
func PartitionCodecs() []schemaext.Codec {
	return []schemaext.Codec{schemaext.ModelCodec[*AlterPartitioning]{
		Prototype: &AlterPartitioning{}, Representation: schemaext.Operation, Version: 1,
		Definition: json.RawMessage(`{"action":"add, drop, reorganize, partition-by or remove",` +
			`"partitioning":"the declared partitioning, in the table partitioning wire form",` +
			`"names":"the partitions DROP and REORGANIZE take","partitions":"the definitions ADD writes and REORGANIZE writes INTO",` +
			`"constraint":"an operand the action does not take is omitted"}`),
		Shape: func(data json.RawMessage) error {
			_, err := schemaext.DecodeObject(data, alterPartitioningShape)
			return err
		},
		Validate: (*AlterPartitioning).Validate,
		Clone:    (*AlterPartitioning).Clone,
	}.Codec()}
}
