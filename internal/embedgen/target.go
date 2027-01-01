package embedgen

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/embeddigest"
)

// TargetObjects is the schema a generation needs in order to exist: the column
// its vectors live in, and the index its queries use.
//
// It is a description rather than DDL. Ptah already renders, compares and plans
// schema objects for every target it supports, so a generation says what it
// needs in that vocabulary and the existing pipeline decides how to bring it
// about. Writing a second DDL path here would be a second answer to what a
// vector column is (stokaro/ptah#2068).
type TargetObjects struct {
	// Column is the vector column this generation writes.
	Column schemamodel.Field
	// Index is the vector index over it, and is empty when the specification
	// names no index method.
	Index schemamodel.Index
	// HasIndex reports whether Index is set, because a zero Index is a
	// legitimate answer -- a generation may be backfilled before its index is
	// built, which is what Phase G is for.
	HasIndex bool
	// RequiredExtensions names what the target needs installed before any of
	// this can be created.
	RequiredExtensions []string
	// OwnsTable reports whether the target relation is one Ptah creates for
	// this generation and drops when it is retired, rather than one the
	// application maintains and Ptah adds columns to.
	//
	// Carried here rather than read from the layout at each site because
	// creation and destruction have to agree, and the failure this repository
	// already paid for was two derivations of one name disagreeing
	// (stokaro/ptah#2642).
	OwnsTable bool
	// ForeignKeyName is the constraint tying an owned target relation to the
	// source rows its keys name, and is empty when OwnsTable is false.
	ForeignKeyName string
	// TableComment is what Ptah writes on an owned target relation, and what it
	// reads back before dropping one. It is empty when OwnsTable is false.
	TableComment string
}

// TargetObjects derives the schema objects this generation needs.
//
// The vector column is NEW, never a replacement: Decision 6 says an existing
// generation is not overwritten in place, and this is where that becomes
// structural. Two generations over one table produce two columns, and the
// cutover that follows is a pointer move rather than a data migration.
func (s Spec) TargetObjects() (TargetObjects, error) {
	if err := s.validateTarget(); err != nil {
		return TargetObjects{}, err
	}

	objects := TargetObjects{
		Column: schemamodel.Field{
			StructName: s.Target.Table,
			Name:       s.Target.Column,
			Type:       fmt.Sprintf("%s(%d)", s.Target.Representation, s.Model.ReportedDimension),
			// Nullable because a generation is populated over time and a row
			// without its vector yet is the normal state during a backfill, not
			// an error. Verification is what reports coverage; NOT NULL would
			// make the column uncreatable until the backfill finished.
			Nullable: true,
			Comment:  s.ColumnComment(),
		},
		RequiredExtensions: []string{"vector"},
		OwnsTable:          s.Target.Layout.OwnsTable(),
	}
	if objects.OwnsTable {
		objects.ForeignKeyName = ForeignKeyName(s.Target.Table, s.Target.Column, s.Identity().Digest)
		objects.TableComment = TableComment(s.Identity().Digest)
	}
	if strings.TrimSpace(s.Target.IndexMethod) == "" {
		return objects, nil
	}

	operatorClass, err := s.OperatorClass()
	if err != nil {
		return TargetObjects{}, err
	}
	objects.Index = schemamodel.Index{
		StructName: s.Target.Table,
		Name:       s.indexName(),
		Fields:     []string{s.Target.Column},
		Type:       s.Target.IndexMethod,
		Operator:   operatorClass,
	}
	objects.HasIndex = true
	return objects, nil
}

// validateTarget refuses a target that cannot describe a vector column.
func (s Spec) validateTarget() error {
	switch {
	case strings.TrimSpace(s.Target.Table) == "":
		return fmt.Errorf("target objects: the specification names no target table")
	case strings.TrimSpace(s.Target.Column) == "":
		return fmt.Errorf("target objects: the specification names no target column")
	case strings.TrimSpace(s.Target.Representation) == "":
		return fmt.Errorf("target objects: the specification names no target representation")
	case !s.Chunks() && s.Preprocessing.OverlapBytes != 0:
		// An overlap is read only by the split, and the split runs only under
		// TruncateChunk. Accepting it elsewhere would take a number an author
		// wrote, do nothing with it, and leave it out of the identity too --
		// so two specifications differing only in it would be one generation.
		return fmt.Errorf(
			"target objects: overlap_bytes is %d and the truncation policy is %q, which does "+
				"not split anything. It is read only under %q",
			s.Preprocessing.OverlapBytes, string(s.Preprocessing.Truncate), string(TruncateChunk))
	case s.Chunks() && !s.Target.Layout.OwnsTable():
		// A source row that produces a set of chunks has nowhere to put it in
		// the row it was split from: the columns beside that row hold one
		// vector. Accepting this would embed the row, write the first chunk
		// over the second, and report a covered corpus holding one piece of
		// each row (ADR 0017).
		return fmt.Errorf(
			"target objects: the specification splits a row into a set of chunks, and layout %q "+
				"stores one vector per source row. A set needs a relation of its own: set "+
				"target.layout to %q",
			string(LayoutSourceColumns), string(LayoutOwnTable))
	case !KnownLayout(s.Target.Layout):
		return fmt.Errorf("target objects: %q is not a target layout", string(s.Target.Layout))
	case s.Target.Layout.OwnsTable() && sameRelation(
		s.Target.Schema, s.Target.Table, s.Source.Schema, s.Source.Table):
		// Under this layout Ptah creates the relation and, at retirement,
		// drops it. Named at the source, that is Ptah being asked to create
		// the application's own table and later to destroy it with every row
		// in it. The refusal is here, offline, because the alternative place
		// to notice is a CREATE TABLE that finds the relation already there.
		return fmt.Errorf(
			"target objects: layout %q names the source relation %s as its target, "+
				"and under this layout Ptah creates that relation and drops it when the "+
				"generation is retired. Name a relation of the generation's own, or use "+
				"the default layout to put the columns on the source",
			string(LayoutOwnTable), qualifiedName(s.Target.Schema, s.Target.Table))
	case s.Model.ReportedDimension <= 0:
		// The dimension comes from the PROVIDER, so a specification that has
		// not asked one yet cannot describe its column. Guessing it from the
		// requested dimension would build a column the first response does not
		// fit.
		return fmt.Errorf(
			"target objects: the model reports no output dimension yet; run the provider test first")
	default:
		return nil
	}
}

// indexName is the generation's index name.
//
// The identity's short form is in the name because two generations over one
// table each need their own index, and a name derived from the column alone
// would collide the moment a second generation appeared -- which is the whole
// shape this design is for.
func (s Spec) indexName() string {
	return IndexName(s.Target.Table, s.Target.Column, s.Identity().Digest)
}

// IndexName is the name a generation's index has, from the three facts that
// decide it.
//
// It takes the facts rather than a specification because retirement has no
// specification for the generation it is destroying -- it has a registry row,
// which records the table, the column and the identity and nothing else.
// Building the name from the CURRENT specification with the column swapped in
// takes the digest from a hybrid that is no generation at all, because
// Target.Column is an identity field: the `DROP INDEX IF EXISTS` then matches
// nothing, the index survives, and the verb reports the generation gone at exit
// 0 (stokaro/ptah#2642).
//
// One function, so a name that is created and a name that is dropped cannot
// come from two derivations.
func IndexName(table, column, identity string) string {
	return ObjectName(table+"_"+column, identity, "_idx")
}

// ForeignKeyName is the name of the constraint tying an owned target relation
// to the source rows its keys address.
//
// It takes the same three facts [IndexName] takes, and for the same reason: a
// constraint that is created under one derivation and looked for under another
// is a constraint nothing can find. The generation's short identity is in it
// because two generations over one source each own a relation.
func ForeignKeyName(table, column, identity string) string {
	return ObjectName(table+"_"+column, identity, "_fkey")
}

// ObjectName keeps the digest and role suffix when PostgreSQL would truncate
// a generated name at 63 bytes. Only the readable prefix can lose characters.
func ObjectName(prefix, identity, suffix string) string {
	tail := "_" + embeddigest.Short(identity) + suffix
	for len(prefix)+len(tail) > 63 && len(prefix) > 0 {
		_, width := utf8.DecodeLastRuneInString(prefix)
		prefix = prefix[:len(prefix)-width]
	}
	return prefix + tail
}

// ColumnComment is what Ptah writes on a generation's vector column: the
// generation, the model and the metric, so a person reading the table sees
// which generation a column holds. One derivation, so every engine writes the
// same comment.
func (s Spec) ColumnComment() string {
	return fmt.Sprintf("%s%s, %s)", ColumnCommentStart(s.Identity().Digest), s.Model.Identifier, s.Target.Metric)
}

// ColumnCommentStart is how the [Spec.ColumnComment] of the generation with this
// identity begins. A retirement holds no specification of the generation it
// ends, and looks for a renamed vector column by it.
func ColumnCommentStart(identity string) string {
	return ColumnCommentPrefix + embeddigest.Short(identity) + " ("
}

// ColumnCommentPrefix starts every [Spec.ColumnComment], so an engine can tell
// its own comment from one somebody else wrote.
const ColumnCommentPrefix = "embedding generation "

// TableComment is what Ptah writes on a target relation it created, and reads
// back before dropping one.
//
// It is the record of ownership, and it is a comment because a comment is what
// a person reading the table in psql sees too: a relation nobody remembers
// creating says whose it is without a registry lookup. Retirement requires it
// to name the generation being retired before it issues DROP TABLE, so a
// relation Ptah did not create is never destroyed by a retirement that merely
// pointed at it.
//
// One function for the writing and the reading, which is [IndexName]'s lesson
// applied to the one object whose removal takes every row with it.
func TableComment(identity string) string {
	return "ptah embedding target for generation " + identity
}

// sameRelation reports whether two authored names refer to one relation.
//
// An empty schema means the specification named none, so it is the same
// authored spelling as another empty one and different from an explicit one.
// This is a comparison of what was WRITTEN rather than of what search_path
// resolves: the resolved answer needs a server, and this refusal is one a
// specification can fail before a connection exists. A specification that
// spells its source `public.documents` and its target `documents` is not
// caught here; the creation path meets it with the relation already existing
// and no comment of Ptah's on it, which is the refusal that needs the catalog
// anyway.
func sameRelation(schemaA, tableA, schemaB, tableB string) bool {
	return authoredSchema(schemaA) == authoredSchema(schemaB) &&
		strings.TrimSpace(tableA) == strings.TrimSpace(tableB)
}

// authoredSchema is schema as the relation's SQL names it: its bytes, since
// ` a` and `a` are two schemas, or none when it is blank.
func authoredSchema(schema string) string {
	if strings.TrimSpace(schema) == "" {
		return ""
	}
	return schema
}

// qualifiedName renders an authored relation name for a diagnostic.
func qualifiedName(schema, table string) string {
	if strings.TrimSpace(schema) == "" {
		return table
	}
	return schema + "." + table
}

// OperatorClass is the pgvector operator class for this representation and
// metric.
//
// The pair is looked up rather than composed, because the combinations that
// exist are a fact about pgvector and not a naming pattern: a composed name
// that happened to be wrong would fail at CREATE INDEX with the target's own
// error, after the column and the backfill.
//
// Which classes exist is only half the question, and this half is answered
// offline. The other half is which ACCESS METHOD accepts one:
// `sparsevec_cosine_ops` is a real class that `hnsw` takes and `ivfflat` does
// not, so the pair below is satisfied and the index still fails
// (stokaro/ptah#2648 finding 1). That question needs the target's catalog,
// which is why this is exported -- the planner asks about the name the index
// would actually be built with rather than one it composed for itself.
func (s Spec) OperatorClass() (string, error) {
	classes := map[string]map[DistanceMetric]string{
		"vector": {
			MetricCosine:       "vector_cosine_ops",
			MetricL2:           "vector_l2_ops",
			MetricInnerProduct: "vector_ip_ops",
		},
		"halfvec": {
			MetricCosine:       "halfvec_cosine_ops",
			MetricL2:           "halfvec_l2_ops",
			MetricInnerProduct: "halfvec_ip_ops",
		},
		"sparsevec": {
			MetricCosine:       "sparsevec_cosine_ops",
			MetricL2:           "sparsevec_l2_ops",
			MetricInnerProduct: "sparsevec_ip_ops",
		},
	}
	byMetric, known := classes[strings.ToLower(strings.TrimSpace(s.Target.Representation))]
	if !known {
		return "", fmt.Errorf(
			"target objects: no operator class is known for representation %q", s.Target.Representation)
	}
	class, known := byMetric[s.Target.Metric]
	if !known {
		return "", fmt.Errorf(
			"target objects: no operator class is known for representation %q under metric %q",
			s.Target.Representation, s.Target.Metric)
	}
	return class, nil
}
