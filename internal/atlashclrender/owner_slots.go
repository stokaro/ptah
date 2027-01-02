package atlashclrender

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"

	"ptah.run/core/hclext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
)

// tableLayout is the tables a render writes, in the order it writes them,
// with the columns, indexes and constraints each holds. It is computed once,
// so the blocks the owners are handed are the blocks the render writes.
type tableLayout struct {
	tables             []schemamodel.Table
	fieldsByStruct     map[string][]schemamodel.Field
	indexesByTable     map[string][]schemamodel.Index
	orphanIndexes      []schemamodel.Index
	constraintsByTable map[string][]schemamodel.Constraint
	orphanConstraints  []schemamodel.Constraint
}

func layTables(db *schemamodel.Database) tableLayout {
	tables := append([]schemamodel.Table(nil), db.Tables...)
	sort.Slice(tables, func(i, j int) bool {
		return tables[i].QualifiedName() < tables[j].QualifiedName()
	})
	layout := tableLayout{tables: tables, fieldsByStruct: groupFieldsByStruct(db.Fields)}
	layout.indexesByTable, layout.orphanIndexes = groupIndexesByTable(db.Indexes, tables)
	layout.constraintsByTable, layout.orphanConstraints = groupConstraintsByTable(db.Constraints, tables)
	return layout
}

// slotPositions are the attributes of an owner the writer's blocks have a
// place for, by kind of block: the places the Atlas layout fixes for them. A
// table's `engine` stands first and takes the place of the common engine, its
// `charset` after its API names, and `auto_increment`, `strict` and
// `without_rowid` after its comment; a column's `on_update` after its default
// and its `charset` after its check name; an index's `parser` after its type.
var slotPositions = map[hclext.SlotKind][]string{
	hclext.SlotTable:  {"engine", "charset", "auto_increment", "strict", "without_rowid"},
	hclext.SlotColumn: {"on_update", "charset"},
	hclext.SlotIndex:  {"parser"},
}

// slotOwnNames are the attributes and nested blocks a kind of block the
// writer writes has a place for its owners' other attributes in, and writes
// itself, so an owner may not write them: an index writes its owners' other
// attributes after its include list, such as a YDB vector index's settings,
// and a column after its comment, such as a ClickHouse column's codec.
// A kind of block missing here has no such place, and refuses every
// attribute its positions do not name.
var slotOwnNames = map[hclext.SlotKind][]string{
	hclext.SlotKey: {"columns", "on", "include", "type", "without_overlaps", "using", "check", "nulls_distinct", "period",
		"foreign_table", "foreign_columns", "on_delete", "on_update", "deferrable", "initially", "comment", "disabled"},
	hclext.SlotColumn: {"type", "api_name", "openapi_name", "graphql_name", "proto_name", "api_type", "api_expose", "null", "auto_increment",
		"unique", "default", "as", "identity", "unique_expr", "enum", "check", "check_name", "collate", "comment", "unsigned", "platform"},
	hclext.SlotTable: {"schema", "qualifier", "depends_on", "api_name", "openapi_name", "graphql_name", "proto_name", "collate", "comment",
		"checks", "custom", "platform", "row_security", "column", "primary_key", "index", "foreign_key", "check", "partition"},
	hclext.SlotMaterializedView: {"schema", "as", "refresh_strategy", "comment", "depends_on", "column"},
	hclext.SlotFunction:         {"schema", "params", "lang", "return", "return_set", "return_table", "security", "volatility", "set", "as", "comment", "arg"},
	hclext.SlotProcedure:        {"schema", "params", "lang", "security", "volatility", "set", "as", "comment", "arg"},
	hclext.SlotIndex: {"unique", "type", "where", "comment", "ops", "nulls_distinct", "include", "page_per_range", "storage_params",
		"platform", "on", "columns"},
}

// ownerSlot is what the owners add to one of the writer's blocks: the
// attributes by name and in the owners' order, a table's platform overrides
// by label and key, and the losses in the owners' order.
type ownerSlot struct {
	attributes map[string]hclext.Value
	ordered    []hclext.EncodedAttribute
	overrides  map[string]map[string]string
	losses     []string
}

// texts are the attributes by name, each as the text a platform property holds.
func (s ownerSlot) texts() map[string]string {
	texts := make(map[string]string, len(s.attributes))
	for name, value := range s.attributes {
		texts[name] = value.Text
		if value.Kind == hclext.Bool {
			texts[name] = strconv.FormatBool(value.Bool)
		}
	}
	return texts
}

// with is the slot with the attributes names alone.
func (s ownerSlot) with(names []string) ownerSlot {
	kept := ownerSlot{attributes: make(map[string]hclext.Value, len(names)), overrides: s.overrides, losses: s.losses}
	for _, attribute := range s.ordered {
		if slices.Contains(names, attribute.Name) {
			kept.attributes[attribute.Name], kept.ordered = attribute.Value, append(kept.ordered, attribute)
		}
	}
	return kept
}

// slotTable names a table as the owners are handed it.
func slotTable(table schemamodel.Table) hclext.Table {
	return hclext.Table{Schema: table.Schema, Name: table.Name, Struct: table.StructName}
}

// slotRequest is the writer's blocks the render writes that hold facets, as
// the owners are handed them: the tables in the document's order, then each
// table's columns, primary key, constraints and indexes, in the order they
// are written. A document that writes one block twice with facets an owner
// writes is refused, since HCL cannot tell the two apart.
func (r *renderer) slotRequest() (hclext.EncodeRequest, error) {
	var request hclext.EncodeRequest
	slots := slotCollector{owners: r.owners, seen: make(map[hclext.Slot]bool)}
	for _, table := range r.db.Tables {
		slot := hclext.Slot{Kind: hclext.SlotTable, Table: slotTable(table)}
		if err := slots.claim(slot, table.Facets); err != nil {
			return hclext.EncodeRequest{}, err
		}
		request.Tables = append(request.Tables, hclext.TableFacets{Table: slot.Table, Facets: table.Facets})
	}
	for _, table := range r.layout.tables {
		if err := r.tableSlots(&slots, &request, table); err != nil {
			return hclext.EncodeRequest{}, err
		}
	}
	for _, routine := range r.db.Functions {
		if err := slots.add(&request.Routines, routineSlot(routine), routine.Facets); err != nil {
			return hclext.EncodeRequest{}, err
		}
	}
	for _, view := range r.db.MaterializedViews {
		if err := slots.add(&request.MaterializedViews, materializedViewSlot(view), view.Facets); err != nil {
			return hclext.EncodeRequest{}, err
		}
	}
	return request, nil
}

func routineSlot(routine schemamodel.Function) hclext.Slot {
	kind := hclext.SlotFunction
	if routine.IsProcedure() {
		kind = hclext.SlotProcedure
	}
	return hclext.Slot{Kind: kind, Name: routine.Name, Parameters: routine.Parameters}
}

// tableSlots adds a table's columns, primary key, constraints and indexes
// that hold facets to request.
func (r *renderer) tableSlots(slots *slotCollector, request *hclext.EncodeRequest, table schemamodel.Table) error {
	owner := slotTable(table)
	fields := r.layout.fieldsByStruct[table.StructName]
	for _, field := range fields {
		if err := slots.add(&request.Columns, hclext.Slot{Kind: hclext.SlotColumn, Table: owner, Name: field.Name}, field.Facets); err != nil {
			return err
		}
	}
	if writesPrimaryKey(table, fields) {
		if err := slots.add(&request.Keys, hclext.Slot{Kind: hclext.SlotKey, Table: owner, Primary: true}, table.PrimaryKeyFacets); err != nil {
			return err
		}
	}
	for _, constraint := range r.layout.constraintsByTable[table.QualifiedName()] {
		if err := slots.add(&request.Keys, hclext.Slot{Kind: hclext.SlotKey, Table: owner, Name: constraint.Name}, constraint.Facets); err != nil {
			return err
		}
		if constraint.Facets.Len() > 0 {
			request.Keys[len(request.Keys)-1].Key = &hclext.KeyContext{Type: constraint.Type, Columns: slices.Clone(constraint.Columns)}
		}
	}
	for _, index := range r.layout.indexesByTable[table.QualifiedName()] {
		if err := slots.add(&request.Indexes, hclext.Slot{Kind: hclext.SlotIndex, Table: owner, Name: index.Name}, index.Facets); err != nil {
			return err
		}
	}
	return nil
}

// slotCollector gathers the blocks the owners are handed, and refuses one
// the document writes twice with facets an owner writes.
type slotCollector struct {
	owners hclext.Set
	seen   map[hclext.Slot]bool
}

// claim records a block whose facets hold a kind an owner writes, and
// refuses one recorded before.
func (s *slotCollector) claim(slot hclext.Slot, facets schemaext.Facets) error {
	if !slices.ContainsFunc(facets.Kinds(), s.owners.Encodes) {
		return nil
	}
	if s.seen[slot] {
		return fmt.Errorf("the document writes %s twice with owner settings, which HCL cannot tell apart", slot)
	}
	s.seen[slot] = true
	return nil
}

// add hands a block that holds facets to the owners.
func (s *slotCollector) add(slots *[]hclext.SlotFacets, slot hclext.Slot, facets schemaext.Facets) error {
	if facets.Len() == 0 {
		return nil
	}
	if err := s.claim(slot, facets); err != nil {
		return err
	}
	*slots = append(*slots, hclext.SlotFacets{Slot: slot, Facets: facets})
	return nil
}

// collectSlots merges what the owners add to the writer's blocks, by block,
// and refuses an attribute the block has no place for or writes itself.
func collectSlots(written []hclext.SlotAttributes) (map[hclext.Slot]ownerSlot, error) {
	slots := make(map[hclext.Slot]ownerSlot, len(written))
	for _, entry := range written {
		slot := slots[entry.Slot]
		for _, attribute := range entry.Attributes {
			if err := placeSlotAttribute(entry.Slot, attribute.Name); err != nil {
				return nil, err
			}
			if slot.attributes == nil {
				slot.attributes = make(map[string]hclext.Value)
			}
			slot.attributes[attribute.Name] = attribute.Value
			slot.ordered = append(slot.ordered, attribute)
		}
		for _, override := range entry.Overrides {
			if slot.overrides == nil {
				slot.overrides = make(map[string]map[string]string)
			}
			if slot.overrides[override.Platform] == nil {
				slot.overrides[override.Platform] = make(map[string]string)
			}
			slot.overrides[override.Platform][override.Key] = override.Value
		}
		slot.losses = append(slot.losses, entry.Losses...)
		slots[entry.Slot] = slot
	}
	return slots, nil
}

// addOwnerIndexes writes each index an owner writes whole as an index block
// of its table, among the table's own indexes by name, with the owner's
// attributes where an index block takes an owner's. A name the table's own
// indexes take is refused, since reading the document back would find one
// index twice, and so is an attribute an index block has no place for.
func (r *renderer) addOwnerIndexes(indexes []hclext.EncodedIndex) error {
	for _, encoded := range indexes {
		qualified := ""
		for _, table := range r.layout.tables {
			if table.Schema == encoded.Table.Schema && table.Name == encoded.Table.Name {
				qualified = table.QualifiedName()
			}
		}
		slot := hclext.Slot{Kind: hclext.SlotIndex, Table: encoded.Table, Name: encoded.Name}
		if qualified == "" || slices.ContainsFunc(r.layout.indexesByTable[qualified], func(index schemamodel.Index) bool { return index.Name == encoded.Name }) {
			return fmt.Errorf("an HCL encoder wrote %s, which the document writes no table for or writes already", slot)
		}
		written := ownerSlot{attributes: make(map[string]hclext.Value, len(encoded.Attributes))}
		for _, attribute := range encoded.Attributes {
			if err := placeSlotAttribute(slot, attribute.Name); err != nil {
				return err
			}
			written.attributes[attribute.Name] = attribute.Value
			written.ordered = append(written.ordered, attribute)
		}
		if r.ownerIndexes == nil {
			r.ownerIndexes = make(map[hclext.Slot]ownerSlot)
		}
		if r.layout.indexesByTable == nil {
			r.layout.indexesByTable = make(map[string][]schemamodel.Index)
		}
		r.ownerIndexes[slot] = written
		r.layout.indexesByTable[qualified] = append(r.layout.indexesByTable[qualified], schemamodel.Index{StructName: encoded.Table.Struct, Name: encoded.Name,
			TableName: qualified, Fields: slices.Clone(encoded.Columns), IncludeColumns: slices.Clone(encoded.Include), Unique: encoded.Unique,
			Type: encoded.Type, Operator: encoded.Ops, Comment: encoded.Comment})
		slices.SortStableFunc(r.layout.indexesByTable[qualified], func(a, b schemamodel.Index) int { return strings.Compare(a.Name, b.Name) })
	}
	return nil
}

// ownerSlot is what the owners add to the block slot names, which holds
// facets. A block whose facets hold no kind an owner writes takes nothing,
// even where another block of the same name does: only blocks with such
// facets are refused when they repeat a name (see [renderer.slotRequest]),
// so only their name is theirs alone.
func (r *renderer) ownerSlot(slot hclext.Slot, facets schemaext.Facets) ownerSlot {
	if !slices.ContainsFunc(facets.Kinds(), r.owners.Encodes) {
		return ownerSlot{}
	}
	return r.slots[slot]
}

// joinTableOverrides joins the platform overrides of each table an owner
// writes some of with the table's own, by the table's block.
func (r *renderer) joinTableOverrides() (map[hclext.Slot]map[string]map[string]string, error) {
	joined := make(map[hclext.Slot]map[string]map[string]string)
	for _, table := range r.layout.tables {
		slot := hclext.Slot{Kind: hclext.SlotTable, Table: slotTable(table)}
		owned := r.ownerSlot(slot, table.Facets)
		if len(owned.overrides) == 0 {
			continue
		}
		overrides, err := tableOverrides(table, owned)
		if err != nil {
			return nil, err
		}
		joined[slot] = overrides
	}
	return joined, nil
}

// tableOverrides joins a table's own platform overrides and those its owners
// write, and refuses a label and key both hold: a document cannot write one
// override twice.
func tableOverrides(table schemamodel.Table, slot ownerSlot) (map[string]map[string]string, error) {
	if len(slot.overrides) == 0 {
		return table.Overrides, nil
	}
	joined := make(map[string]map[string]string, len(table.Overrides)+len(slot.overrides))
	for platform, values := range table.Overrides {
		joined[platform] = maps.Clone(values)
	}
	for platform, values := range slot.overrides {
		if joined[platform] == nil {
			joined[platform] = make(map[string]string, len(values))
		}
		for key, value := range values {
			if _, held := joined[platform][key]; held {
				return nil, fmt.Errorf("an HCL encoder wrote platform %q override %q of table %q, which the table holds already", platform, key, table.QualifiedName())
			}
			joined[platform][key] = value
		}
	}
	return joined, nil
}

// placeSlotAttribute refuses an attribute a block has no place for, or
// writes itself.
func placeSlotAttribute(slot hclext.Slot, name string) error {
	own, placed := slotOwnNames[slot.Kind]
	switch {
	case slices.Contains(slotPositions[slot.Kind], name):
		return nil
	case !placed:
		return fmt.Errorf("an HCL encoder wrote attribute %q of %s, which the writer has no place for", name, slot)
	case slices.Contains(own, name):
		return fmt.Errorf("an HCL encoder wrote attribute %q of %s, which the writer writes itself", name, slot)
	default:
		return nil
	}
}

// slotOthers writes the attributes the owners gave the block that the
// Atlas layout places nowhere, in the owners' order.
func (r *renderer) slotOthers(indent int, slot ownerSlot, kind hclext.SlotKind) {
	for _, attribute := range slot.ordered {
		if !slices.Contains(slotPositions[kind], attribute.Name) {
			r.ownerAttr(indent, attribute.Name, attribute.Value)
		}
	}
}

// slotAttr writes the attribute name an owner gave the block, if one did.
func (r *renderer) slotAttr(indent int, slot ownerSlot, name string) {
	if value, found := slot.attributes[name]; found {
		r.ownerAttr(indent, name, value)
	}
}

// reportSlotLosses reports the losses the owners name for a block at the
// path this writer names the block with.
func (r *renderer) reportSlotLosses(path string, slot ownerSlot) {
	for _, loss := range slot.losses {
		r.warn(path, loss)
	}
}

// primaryKeyPath names a table's primary key in a diagnostic.
func primaryKeyPath(table schemamodel.Table) string {
	return "tables[" + strconv.Quote(table.Name) + "].primary_key"
}

// constraintPath names a constraint in a diagnostic.
func constraintPath(constraint schemamodel.Constraint) string {
	return "constraints[" + strconv.Quote(constraint.Name) + "]"
}

func materializedViewSlot(view schemamodel.MaterializedView) hclext.Slot {
	return hclext.Slot{Kind: hclext.SlotMaterializedView, Name: view.Name}
}
