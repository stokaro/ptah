package schemaprojection

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/internal/capturefacets"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
)

// TableCreationInput captures a scoped declaration for offline CREATE prediction.
// It carries no current state: creation rules must not pretend to inspect a table.
type TableCreationInput struct {
	Subject     objectidentity.ID
	Declaration schemacapture.TableDeclaration
}

// FacetOwners returns the sorted common objects eligible for CREATE effects,
// including empty facet slots. It shares the inventory used by acceptance so
// transports cannot grant providers authority over a different owner set.
// Invalid or duplicate declarations wrap ErrInvalid and return no identities.
func (t TableCreationInput) FacetOwners(semantics identifier.Semantics) ([]objectidentity.ID, error) {
	declared, err := capturefacets.Declared(t.Declaration, t.Subject, semantics)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	result := make([]objectidentity.ID, 0, len(declared))
	for _, record := range declared {
		result = append(result, record.Subject)
	}
	slices.SortFunc(result, schemaext.CompareRefs)
	return result, nil
}

// TableCreationRequest predicts a batch of newly created tables in input order.
// Source properties must already be decoded by their selected owners. Services
// must not read files, inspect a server, or mutate captured declarations.
type TableCreationRequest struct {
	Target       string
	Identifiers  identifier.Semantics
	Capabilities capability.Capabilities
	Tables       []TableCreationInput
	// CharsetDefaultCollations is the default collation of each character
	// set on the server the tables are predicted for, in the shape of
	// [ptah.run/catalog.Database.CharsetDefaultCollations]: a dev database's
	// read where the caller has one, or the target descriptor's static table.
	// A service resolves nothing that needs a character set's default where
	// it is nil.
	CharsetDefaultCollations map[string]string
	// CharsetAliases is the character set each alias names on that server,
	// in the shape of [ptah.run/catalog.Database.CharsetAliases], nil where
	// no server was read.
	CharsetAliases map[string]string
}

// Clone returns independent declarations and target facts.
func (r TableCreationRequest) Clone() TableCreationRequest {
	r.Identifiers = r.Identifiers.Clone()
	r.CharsetDefaultCollations = maps.Clone(r.CharsetDefaultCollations)
	r.CharsetAliases = maps.Clone(r.CharsetAliases)
	r.Tables = slices.Clone(r.Tables)
	for i := range r.Tables {
		r.Tables[i].Declaration = r.Tables[i].Declaration.Clone()
	}
	return r
}

// TableCreation contains computed effects, separate from authored intent. Facets
// identifies the captured table, index, primary key, or named constraint owning
// each computed value set, using
// the Desired representation for subsequent owner conversion to Observed.
// They may supply undeclared defaults, but cannot restore an excluded kind.
// Values carry no target bindings; the host retains existing bindings and binds
// new kinds to the selected target. Missing kinds retain their source values.
// ColumnPrimaryKeys is authoritative only when ColumnPrimaryKeysPrepared is true;
// an empty prepared list means the table has no primary-key columns.
type TableCreation struct {
	Subject objectidentity.ID
	// Columns contains complete effective common-column predictions when prepared.
	// These values do not establish catalog inspection and carry no feature facets.
	Columns []catalog.Column
	// ColumnsPrepared distinguishes no override from a complete empty inventory.
	ColumnsPrepared bool
	Facets          []schemaext.FacetRecord
	// Observed holds what a CREATE of the declaration leaves that its
	// declared values do not convert to, because it depends on the table
	// rather than on the value alone: a conversion sees one value at a time,
	// so it cannot know it. Each record names the table or one of its
	// declared indexes or constraints and holds complete values in the Observed
	// representation. A value replaces the conversion of its owner's value of
	// that kind, or adds one where the declaration holds none, after every
	// declared value has been converted. It cannot restore an excluded kind.
	Observed                  []schemaext.FacetRecord
	ColumnPrimaryKeys         []string
	ColumnPrimaryKeysPrepared bool
	// Collation is the default collation a read of the created table
	// reports, on a target whose tables hold one, and empty where the owner
	// predicts none. It replaces the projected table's collation only where
	// it is not empty.
	Collation string
	// ColumnCollations maps a declared column that names no collation to
	// the collation a read of the created table reports for it, the one it
	// inherits. A column it leaves out keeps the collation it declares.
	ColumnCollations map[string]string
	// ColumnTypes maps a declared column the target stores under another
	// type to the type a read of the created table reports for it: MySQL and
	// MariaDB store `varchar(10) CHARACTER SET binary` as varbinary(10). A
	// column it leaves out keeps the type it declares.
	ColumnTypes map[string]string
	// ColumnNullability maps a declared column to the nullability a read of
	// the created table reports for it, where that differs from what the
	// column declares: on ClickHouse, a column the sorting key uses as an
	// element of its own is NOT NULL, and one whose type is Nullable(T) holds
	// NULL, whatever the column declares. A column it leaves out keeps the
	// nullability it declares.
	ColumnNullability map[string]bool
}

// TableCreationResult explicitly completes the whole batch, including an empty
// request. It establishes a prediction, never execution or catalog inspection.
type TableCreationResult struct {
	Complete bool
	Tables   []TableCreation
}

// Clone returns independent common data and immutable feature snapshots.
func (r TableCreationResult) Clone() TableCreationResult {
	r.Tables = slices.Clone(r.Tables)
	for i := range r.Tables {
		r.Tables[i].Columns = slices.Clone(r.Tables[i].Columns)
		for j := range r.Tables[i].Columns {
			r.Tables[i].Columns[j] = r.Tables[i].Columns[j].Clone()
		}
		r.Tables[i].Facets = slices.Clone(r.Tables[i].Facets)
		r.Tables[i].Observed = slices.Clone(r.Tables[i].Observed)
		r.Tables[i].ColumnPrimaryKeys = slices.Clone(r.Tables[i].ColumnPrimaryKeys)
		r.Tables[i].ColumnCollations = maps.Clone(r.Tables[i].ColumnCollations)
		r.Tables[i].ColumnTypes = maps.Clone(r.Tables[i].ColumnTypes)
		r.Tables[i].ColumnNullability = maps.Clone(r.Tables[i].ColumnNullability)
	}
	return r
}

// TableCreationService supplies target-owned CREATE effects. It is safe for
// concurrent calls. Errors and cancellation must publish no partial result.
type TableCreationService interface {
	ProjectTableCreations(context.Context, TableCreationRequest) (TableCreationResult, error)
}

// IdentityCreations explicitly selects no additional CREATE effects. Missing
// registration does not imply this policy. Its zero value is usable.
type IdentityCreations struct{}

// ProjectTableCreations completes a batch without overriding any source value.
// Nil context wraps ErrInvalid; cancellation returns the context error.
func (IdentityCreations) ProjectTableCreations(ctx context.Context, request TableCreationRequest) (TableCreationResult, error) {
	if ctx == nil {
		return TableCreationResult{}, fmt.Errorf("%w: creation projection requires a context", ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return TableCreationResult{}, err
	}
	result := TableCreationResult{Complete: true, Tables: make([]TableCreation, len(request.Tables))}
	for i, table := range request.Tables {
		result.Tables[i].Subject = table.Subject
	}
	if err := ctx.Err(); err != nil {
		return TableCreationResult{}, err
	}
	return result, nil
}

// AcceptTableCreations checks completeness, identity, exclusions, and column
// membership before returning an independent result. Model codec and owner
// validation belong to the selected runtime. Neither input is mutated. Invalid
// replies wrap ErrInvalid and return no partial result.
func AcceptTableCreations(request TableCreationRequest, result TableCreationResult) (TableCreationResult, error) {
	if !result.Complete || len(result.Tables) != len(request.Tables) {
		return TableCreationResult{}, fmt.Errorf("%w: creation projection did not complete the batch", ErrInvalid)
	}
	for i, table := range request.Tables {
		if err := validateTableCreation(table, result.Tables[i], request.Identifiers); err != nil {
			return TableCreationResult{}, err
		}
	}
	return result.Clone(), nil
}

func validateTableCreation(input TableCreationInput, output TableCreation, semantics identifier.Semantics) error {
	if !reflect.DeepEqual(input.Subject, output.Subject) {
		return fmt.Errorf("%w: creation projection changed table identity", ErrInvalid)
	}
	if err := validateCreationColumns(input, output); err != nil {
		return err
	}
	if err := validateCreationFacets(input, output.Facets, semantics); err != nil {
		return err
	}
	if err := validateCreationFacets(input, output.Observed, semantics); err != nil {
		return err
	}
	if len(output.ColumnPrimaryKeys) != 0 && !output.ColumnPrimaryKeysPrepared {
		return fmt.Errorf("%w: projected column keys have no completion receipt", ErrInvalid)
	}
	if err := validateCreationCollations(input, output.ColumnCollations); err != nil {
		return err
	}
	if err := validateCreationTypes(input, output.ColumnTypes); err != nil {
		return err
	}
	if err := validateCreationNullability(input, output.ColumnNullability); err != nil {
		return err
	}
	columns := make(map[string]bool)
	for _, field := range input.Declaration.Fields {
		columns[field.Name] = true
	}
	seen := make(map[string]bool)
	for _, name := range output.ColumnPrimaryKeys {
		if name == "" || seen[name] || !columns[name] {
			return fmt.Errorf("%w: creation projection names an unknown or duplicate key column", ErrInvalid)
		}
		seen[name] = true
	}
	return nil
}

// validateCreationCollations refuses a predicted collation for a column the
// declaration does not declare, one that declares its own, and an empty one.
func validateCreationCollations(input TableCreationInput, predicted map[string]string) error {
	declared := make(map[string]string, len(input.Declaration.Fields))
	for _, field := range input.Declaration.Fields {
		declared[field.Name] = field.Collate
	}
	for _, name := range slices.Sorted(maps.Keys(predicted)) {
		own, found := declared[name]
		switch {
		case !found:
			return fmt.Errorf("%w: creation projection names a collation for undeclared column %q", ErrInvalid, name)
		case own != "":
			return fmt.Errorf("%w: creation projection names a collation for column %q, which declares its own", ErrInvalid, name)
		case predicted[name] == "":
			return fmt.Errorf("%w: creation projection names an empty collation for column %q", ErrInvalid, name)
		}
	}
	return nil
}

// validateCreationTypes refuses a predicted type for a column the declaration
// does not declare, and an empty one.
func validateCreationTypes(input TableCreationInput, predicted map[string]string) error {
	declared := make(map[string]bool, len(input.Declaration.Fields))
	for _, field := range input.Declaration.Fields {
		declared[field.Name] = true
	}
	for _, name := range slices.Sorted(maps.Keys(predicted)) {
		switch {
		case !declared[name]:
			return fmt.Errorf("%w: creation projection names a type for undeclared column %q", ErrInvalid, name)
		case predicted[name] == "":
			return fmt.Errorf("%w: creation projection names an empty type for column %q", ErrInvalid, name)
		}
	}
	return nil
}

// validateCreationNullability refuses a predicted nullability for a column the
// declaration does not declare.
func validateCreationNullability(input TableCreationInput, predicted map[string]bool) error {
	declared := make(map[string]bool, len(input.Declaration.Fields))
	for _, field := range input.Declaration.Fields {
		declared[field.Name] = true
	}
	for _, name := range slices.Sorted(maps.Keys(predicted)) {
		if !declared[name] {
			return fmt.Errorf("%w: creation projection names a nullability for undeclared column %q", ErrInvalid, name)
		}
	}
	return nil
}

func validateCreationFacets(input TableCreationInput, records []schemaext.FacetRecord, semantics identifier.Semantics) error {
	declared, err := capturefacets.Declared(input.Declaration, input.Subject, semantics)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	seen := make(map[objectidentity.Key]bool)
	for _, record := range records {
		original, found := declared[record.Subject.Key()]
		if !found || original.Subject != record.Subject || seen[record.Subject.Key()] || record.Values.IsZero() {
			return fmt.Errorf("%w: unknown, duplicate, or empty computed facet owner %s", ErrInvalid, record.Subject)
		}
		seen[record.Subject.Key()] = true
		for _, kind := range record.Values.DeclaredKinds() {
			if !slices.Contains(record.Values.Kinds(), kind) || len(record.Values.TargetScope(kind)) != 0 ||
				(slices.Contains(original.Values.DeclaredKinds(), kind) && !slices.Contains(original.Values.Kinds(), kind)) {
				return fmt.Errorf("%w: creation projection changed a facet exclusion or binding", ErrInvalid)
			}
		}
	}
	return nil
}

func validateCreationColumns(input TableCreationInput, output TableCreation) error {
	if !output.ColumnsPrepared {
		if len(output.Columns) != 0 {
			return fmt.Errorf("%w: creation columns have no completion receipt", ErrInvalid)
		}
		return nil
	}
	if len(input.Declaration.Fields) != len(output.Columns) {
		return fmt.Errorf("%w: incomplete creation columns", ErrInvalid)
	}
	for i, column := range output.Columns {
		if column.Name != input.Declaration.Fields[i].Name || column.RawType() == "" || (column.IsNullable != "YES" && column.IsNullable != "NO") || !column.Facets.IsZero() {
			return fmt.Errorf("%w: creation column changes identity, omits facts or supplies unbound facets", ErrInvalid)
		}
	}
	return nil
}
