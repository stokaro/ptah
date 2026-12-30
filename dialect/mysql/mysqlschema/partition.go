package mysqlschema

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/internal/sqlident"
)

// PartitionKind identifies how a MySQL or MariaDB table is partitioned:
// `PARTITION BY RANGE | LIST | [LINEAR] HASH | [LINEAR] KEY`, the COLUMNS
// forms of RANGE and LIST, and the partitions the table holds. A table
// without the facet is not partitioned where the source's coverage says it
// describes partitioning.
const PartitionKind schemaext.Kind = "ptah.run/mysql/table-partition"

// The partitioning methods the model holds.
const (
	PartitionRange = "RANGE"
	PartitionList  = "LIST"
	PartitionHash  = "HASH"
	PartitionKey   = "KEY"
)

// Partitioning is a MySQL-family table's partitioning, in either
// representation.
type Partitioning struct {
	// Method is RANGE, LIST, HASH or KEY.
	Method string `json:"method"`
	// Linear selects LINEAR HASH or LINEAR KEY. Only HASH and KEY take it.
	Linear bool `json:"linear,omitempty"`
	// Expr is the partitioning expression of RANGE, LIST and HASH, as SQL
	// text without its parentheses. It is empty for the COLUMNS forms and
	// for KEY.
	Expr string `json:"expr,omitempty"`
	// Columns are the columns of RANGE COLUMNS, LIST COLUMNS and KEY,
	// without quotes. RANGE and LIST with columns are the COLUMNS forms. KEY
	// with none partitions by the primary key.
	Columns []string `json:"columns,omitempty"`
	// Count is the number of partitions HASH and KEY declare with PARTITIONS
	// n and no partition definitions, which the server names p0 to pn-1.
	// It is zero where Partitions lists them.
	Count uint64 `json:"count,omitempty"`
	// Partitions are the partition definitions, in order. RANGE and LIST
	// require at least one; HASH and KEY list them only to name them.
	Partitions []PartitionDefinition `json:"partitions,omitempty"`
}

// PartitionDefinition is one partition: its name and, for RANGE and LIST,
// its bound.
type PartitionDefinition struct {
	// Name is the partition's name, without quotes.
	Name string `json:"name"`
	// Values is the bound of a RANGE or LIST partition as SQL text: the list
	// inside `VALUES LESS THAN (...)` or `VALUES IN (...)` without its
	// parentheses, or MAXVALUE for `VALUES LESS THAN MAXVALUE`. HASH and KEY
	// partitions have none.
	Values string `json:"values,omitempty"`
	// Comment is the partition comment. Empty omits COMMENT.
	Comment string `json:"comment,omitempty"`
}

// DesiredPartition is the partitioning a declaration states for a table.
type DesiredPartition Partitioning

// ObservedPartition is the partitioning a read found a table holding.
type ObservedPartition Partitioning

// Kind returns the partitioning identity.
func (*DesiredPartition) Kind() schemaext.Kind { return PartitionKind }

// Expressions returns the partition key expression or its quoted columns.
func (v *DesiredPartition) Expressions() []string {
	if v == nil {
		return nil
	}
	if v.Expr != "" {
		return []string{v.Expr}
	}
	expressions := make([]string, 0, len(v.Columns))
	for _, name := range v.Columns {
		expressions = append(expressions, sqlident.Quote(platform.MySQL, name))
	}
	return expressions
}

// Kind returns the partitioning identity.
func (*ObservedPartition) Kind() schemaext.Kind { return PartitionKind }

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredPartition) Clone() schemaext.Value {
	if v == nil {
		return (*DesiredPartition)(nil)
	}
	return new(DesiredPartition((*Partitioning)(v).Copy()))
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedPartition) Clone() schemaext.Value {
	if v == nil {
		return (*ObservedPartition)(nil)
	}
	return new(ObservedPartition((*Partitioning)(v).Copy()))
}

// Equal compares declarations as written.
func (v *DesiredPartition) Equal(other schemaext.Value) bool {
	w, ok := other.(*DesiredPartition)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return (*Partitioning)(v).identical((*Partitioning)(w))
}

// Equal compares observations as read.
func (v *ObservedPartition) Equal(other schemaext.Value) bool {
	w, ok := other.(*ObservedPartition)
	if !ok || v == nil || w == nil {
		return ok && v == nil && w == nil
	}
	return (*Partitioning)(v).identical((*Partitioning)(w))
}

// Copy returns a partitioning that shares no slice with p.
func (p Partitioning) Copy() Partitioning {
	p.Columns = slices.Clone(p.Columns)
	p.Partitions = slices.Clone(p.Partitions)
	return p
}

func (p *Partitioning) identical(q *Partitioning) bool {
	return p.Method == q.Method && p.Linear == q.Linear && p.Expr == q.Expr && p.Count == q.Count &&
		slices.Equal(p.Columns, q.Columns) && slices.Equal(p.Partitions, q.Partitions)
}

// Observed projects a declaration as the partitioning a read of a table
// created from it reports. Nil and invalid declarations are refused with
// schemaext.ErrInvalidValue.
func (v *DesiredPartition) Observed() (*ObservedPartition, error) {
	if err := ValidateDesiredPartition(v); err != nil {
		return nil, err
	}
	return new(ObservedPartition((*Partitioning)(v).Copy())), nil
}

// Desired captures the observation as a declaration that keeps it. A nil
// receiver remains nil.
func (v *ObservedPartition) Desired() *DesiredPartition {
	if v == nil {
		return nil
	}
	return new(DesiredPartition((*Partitioning)(v).Copy()))
}

// ValidateDesiredPartition refuses a declaration no statement can write; see
// [Partitioning.Validate]. Nil is invalid. Errors are
// schemaext.InvalidModelError values wrapping schemaext.ErrInvalidValue.
func ValidateDesiredPartition(v *DesiredPartition) error {
	if v == nil {
		return partitionValidation(schemaext.Desired, fmt.Errorf("%w: nil MySQL partitioning declaration", schemaext.ErrInvalidValue))
	}
	return partitionValidation(schemaext.Desired, (*Partitioning)(v).Validate())
}

// ValidateObservedPartition applies the rules of [ValidateDesiredPartition]
// to an observation.
func ValidateObservedPartition(v *ObservedPartition) error {
	if v == nil {
		return partitionValidation(schemaext.Observed, fmt.Errorf("%w: nil MySQL partitioning observation", schemaext.ErrInvalidValue))
	}
	return partitionValidation(schemaext.Observed, (*Partitioning)(v).Validate())
}

// Validate refuses a partitioning no statement can write: an unknown method,
// LINEAR on RANGE or LIST, an expression and columns together, RANGE, LIST
// and HASH with neither, a count beside partition definitions or on RANGE
// and LIST, RANGE and LIST without partitions, a bound on a HASH or KEY
// partition or none on a RANGE or LIST one, a partition name used twice, and
// text that is blank, invalid UTF-8 or holds NUL. Errors wrap
// schemaext.ErrInvalidValue.
func (p Partitioning) Validate() error {
	if err := p.validateShape(); err != nil {
		return err
	}
	for _, text := range append([]string{p.Expr}, p.Columns...) {
		if err := schemaext.ValidText("partitioning expression", text); err != nil {
			return err
		}
	}
	for _, column := range p.Columns {
		if strings.TrimSpace(column) == "" {
			return invalidPartitioning("names a blank column")
		}
	}
	return p.validateDefinitions()
}

// invalidPartitioning returns an error wrapping schemaext.ErrInvalidValue.
func invalidPartitioning(format string, args ...any) error {
	return fmt.Errorf("%w: MySQL partitioning "+format, append([]any{schemaext.ErrInvalidValue}, args...)...)
}

// ranged reports a method whose partitions carry bounds.
func (p Partitioning) ranged() bool {
	return p.Method == PartitionRange || p.Method == PartitionList
}

// validateShape refuses a method, a key and a count that do not fit together.
func (p Partitioning) validateShape() error {
	fail := invalidPartitioning
	ranged := p.ranged()
	switch {
	case !ranged && p.Method != PartitionHash && p.Method != PartitionKey:
		return fail("method %q is not RANGE, LIST, HASH or KEY", p.Method)
	case p.Linear && ranged:
		return fail("%s takes no LINEAR", p.Method)
	case p.Expr != "" && len(p.Columns) > 0:
		return fail("states both an expression and columns")
	case p.Expr == "" && len(p.Columns) == 0 && p.Method != PartitionKey:
		return fail("%s needs an expression or columns", p.Method)
	case p.Expr != "" && p.Method == PartitionKey:
		return fail("KEY takes columns, not an expression")
	case len(p.Columns) > 0 && p.Method == PartitionHash:
		return fail("HASH takes an expression, not columns")
	case p.Count > 0 && (ranged || len(p.Partitions) > 0):
		return fail("states a partition count beside partition definitions")
	case ranged && len(p.Partitions) == 0:
		return fail("%s needs at least one partition definition", p.Method)
	}
	return nil
}

// validateDefinitions refuses a partition without a name, a name used twice,
// and a bound where the method takes none or none where it needs one.
func (p Partitioning) validateDefinitions() error {
	fail := invalidPartitioning
	ranged := p.ranged()
	seen := make(map[string]bool, len(p.Partitions))
	for _, partition := range p.Partitions {
		folded := strings.ToLower(partition.Name)
		switch {
		case strings.TrimSpace(partition.Name) == "":
			return fail("has a partition without a name")
		case seen[folded]:
			return fail("names partition %q twice", partition.Name)
		case ranged && strings.TrimSpace(partition.Values) == "":
			return fail("partition %q of %s needs a bound", partition.Name, p.Method)
		case !ranged && partition.Values != "":
			return fail("partition %q of %s takes no bound", partition.Name, p.Method)
		}
		seen[folded] = true
		for _, text := range []string{partition.Name, partition.Values, partition.Comment} {
			if err := schemaext.ValidText("partition definition", text); err != nil {
				return err
			}
		}
	}
	return nil
}

func partitionValidation(representation schemaext.Representation, err error) error {
	if err == nil {
		return nil
	}
	return &schemaext.InvalidModelError{Kind: PartitionKind, Representation: representation, Message: err.Error()}
}

// WithObservedPartition returns facets with the observation added, bound to
// [Targets], as a read of a MySQL or MariaDB server records it. A collection
// that already holds the kind, and an invalid observation, are refused.
func WithObservedPartition(facets schemaext.Facets, observed *ObservedPartition) (schemaext.Facets, error) {
	if err := ValidateObservedPartition(observed); err != nil {
		return schemaext.Facets{}, err
	}
	return withScoped(facets, observed)
}

// WithDesiredPartition returns facets with the declaration added, bound to
// [Targets], as a source records it. A collection that already holds the
// kind, and an invalid declaration, are refused.
func WithDesiredPartition(facets schemaext.Facets, desired *DesiredPartition) (schemaext.Facets, error) {
	if err := ValidateDesiredPartition(desired); err != nil {
		return schemaext.Facets{}, err
	}
	return withScoped(facets, desired)
}
