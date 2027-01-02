package schemaext

import (
	"context"
	"strings"

	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
)

// ObjectState is the named feature state captured by a source. Coverage remains
// independent of the object collection: an empty collection alone proves no
// absence, and an unrepresentable object may have only a coverage record.
type ObjectState struct {
	Objects  Objects
	Coverage Coverage
}

// ParentState records a common object's lifecycle in a feature comparison.
// Its identity uses the target's identifier semantics. Feature comparers do not
// create or remove that object; the common change captures its attached state.
type ParentState struct {
	Subject objectidentity.ID
	Desired bool
	Current bool
}

// ObjectComparisonRequest contains one target's complete batch for the kinds
// assigned to a comparison service. Parents includes common table lifecycles,
// including tables whose child namespace is empty. Requests holds the
// [ChangeRequest] values whose subjects have one of those kinds, ordered by
// subject and then action. DeclaredRelations names the tables, views and
// materialized views the desired schema declares, each identity's kind saying
// which, so an owner whose objects hold their names as relations can refuse a
// declaration that collides with one it observes, and an owner whose objects
// reference a relation can tell a declared one from an undeclared one. A
// table there has the identity its parent has. Inputs are snapshots.
//
// DatabasePath is the absolute path of the database the current state
// describes, such as /local, and empty when the target has none or the caller
// does not know it. A path a declaration or a read writes absolute -- YDB
// stores the path of a secret a data source names that way -- is read against
// it; with an empty DatabasePath an owner cannot tell an absolute path of this
// database from one of another and must not treat the two as equal.
//
// Exclusions and DeclaredColumns are the context [ComparisonRequest] gives an
// owner: the subjects the run's configuration leaves out, and the columns the
// desired schema declares. Required is what the desired values of every owner
// need, ordered by identity and each named once; see [Requirer]. An owner does
// not plan the removal of an object Required names.
//
// DeclaredObjects names the desired objects of the models a service reads
// beside its own, the kinds its declaration lists as declared kinds, such as
// the topics another service owns for a service that compares transfers that
// read them. Each is named once, in identity order, its kind naming its model.
// The runtime fills it for each service from the request's whole desired
// state, before it selects the service's own kinds, so it holds what that
// state holds after the run's scope; a value a caller sets is replaced. A
// service that lists no declared kind receives none.
type ObjectComparisonRequest struct {
	Target            string
	Identifiers       identifier.Semantics
	Capabilities      capability.Capabilities
	Kinds             []Kind
	Desired           ObjectState
	Current           ObjectState
	Parents           []ParentState
	Requests          []ChangeRequest
	DeclaredRelations []objectidentity.ID
	// DeclaredRoles names the roles the desired schema manages, under the
	// request's identifier rules. These are unqualified KindRole identities,
	// not every role the server holds or a privilege names. An empty list
	// manages none. The runtime orders them by identity and gives each service
	// an independent copy, so an owner can decide which state it may remove.
	DeclaredRoles   []objectidentity.ID
	DatabasePath    string
	Exclusions      []Exclusion
	DeclaredColumns []DeclaredColumn
	// References identifies types, expressions and operator classes that
	// may need an installed extension and the server's install prerequisites.
	References      DeclarationReferences
	Required        []objectidentity.ID
	DeclaredObjects []objectidentity.ID
	// DeclaredFacets are desired facets, each record its owner and values. A
	// caller names the desired facets of the whole comparison here. The
	// runtime gives each service the records of the facet models its
	// declaration lists as declared facet kinds, each record holding only
	// those kinds with a value, in owner order: the changefeeds of each
	// declared table for a service that compares transfers that read them. A
	// service that lists no declared facet kind receives none.
	DeclaredFacets []FacetRecord
	// CurrentFacets is the current facet state of the whole comparison: each
	// record its owner and values, and the coverage of the facet models. A
	// caller names it here for a target with a service that reads a current
	// context; the runtime gives such a service the facets of its declared
	// facet kinds in CurrentContext.
	CurrentFacets FacetState
	// CurrentContext is the current state of the models a service reads
	// beside its own, which the runtime fills for each service whose
	// declaration reads it: the current objects of its declared kinds, the
	// current facets of its declared facet kinds, each record holding only
	// those kinds with a value, in owner order, and the current coverage of
	// all those kinds. A transfer comparison then knows that the read holds a
	// topic or a changefeed it could not describe. A value a caller sets is
	// replaced, and another service receives the zero value.
	CurrentContext FeatureState
	// DesiredOrigin and CurrentOrigin say where each side was read from: a
	// schema document an author wrote, or a database. A value a document
	// leaves out is the server's default, which the comparison of that side
	// cannot know, where a read reports every value the database holds. The
	// zero value, [OriginUnknown], states nothing, and an owner then decides
	// as it does without the field. The provider wire carries neither, so a
	// comparison a provider serves receives the zero value.
	DesiredOrigin, CurrentOrigin Origin
}

// Origin is where one side of a comparison was read from.
type Origin uint8

const (
	// OriginUnknown states no origin.
	OriginUnknown Origin = iota
	// OriginDocument is a schema document: what an author declared, each
	// value it leaves out left to the server.
	OriginDocument
	// OriginRead is a database's catalog, as a read reports it.
	OriginRead
)

// Exclusion is one subject the run's configuration leaves out of a
// comparison, such as an extension an ignore list names: a kind of the common
// not-described vocabulary and a name exactly as the configuration spells it.
// An owner plans nothing for an excluded subject in either direction and
// reports nothing undecided about it, because the configuration already
// decided. It compares the name exactly, without trimming or folding, so an
// empty name excludes nothing.
type Exclusion struct {
	Kind coverage.Kind
	Name string
}

// DeclaredColumn is one column the desired schema declares, for an owner whose
// objects a common column may depend on, such as an extension that supplies
// the column's type. Table is the column's table under the request's
// identifier rules, and Type the column's type as the declaration spells it.
type DeclaredColumn struct {
	Table objectidentity.ID
	Name  string
	Type  string
}

// UndecidedChange is a requested state the available evidence cannot safely
// compare. It is a diagnostic, not an executable change or a successful no-op.
type UndecidedChange struct {
	// Kind identifies the model whose state is unknown, including when Subject
	// names its common parent namespace rather than an individual feature object.
	Kind Kind `json:"kind"`
	// Subject is zero when the diagnostic concerns the entire model namespace.
	// This does not invent an object or an owning table for standalone models.
	Subject objectidentity.ID `json:"subject"`
	Reason  string            `json:"reason"`
	// Partial reports an object both sides hold whose other parts were compared
	// and match, such as a named collection with the declared keys whose values
	// the server does not show. A check that two states agree can pass on one,
	// where it says what it did not compare.
	Partial bool `json:"partial,omitempty"`
	// Label names the model for a reader, such as "PostgreSQL extension": the
	// label its owner states for it. The engine fills it from the owner's
	// off-target answer, and it is empty where the owner states none.
	Label string `json:"label,omitempty"`
}

// UnmanagedObject is an object the current side holds that the desired state
// does not manage, such as one of a model the schema declares nothing of. Its
// owner plans nothing for it, and a report names it with [UnmanagedObject.Note].
// It is a diagnostic, not a change.
type UnmanagedObject struct {
	// Subject is the object's identity.
	Subject objectidentity.ID `json:"subject"`
	// Label names the object's model for a reader, such as "SQL Server
	// filegroup".
	Label string `json:"label,omitempty"`
	// Reason says why the desired state does not manage the object.
	Reason string `json:"reason"`
}

// Note is the line a report writes for the object: its model, its name as
// [objectidentity.ID.Path] writes it, and the reason.
func (u UnmanagedObject) Note() string {
	return strings.TrimSpace(u.Label+" "+u.Subject.Path()) + ": " + u.Reason
}

// ObjectComparisonResult carries independently named changes and the effective
// desired state used for captures. A comparer may preserve inspected children
// omitted by an incomplete source. It must retain all explicit declarations and
// all remaining knowledge limits. Parent creation/removal owns its child state;
// Changes contains no duplicate child operation for those parent transitions.
// A successful reply sets Complete, including a completed no-op or diagnostics.
// Resolved lists the written requests the comparer recognized, each once, with
// the desired object each names; a comparer leaves out a spelling it does not
// recognize rather than refusing it. Counts says how many objects the
// comparer compared under each change kind it counts; see [ObjectCount].
type ObjectComparisonResult struct {
	Complete  bool
	Desired   ObjectState
	Changes   []ChangeRecord
	Undecided []UndecidedChange
	// Unmanaged are objects of the current side the comparer plans nothing
	// for because the desired state does not manage them. A subject is never
	// both unmanaged and changed.
	Unmanaged []UnmanagedObject
	Resolved  []ResolvedRequest
	Counts    []ObjectCount
}

// ObjectCount counts the objects a comparison compared whose changes have one
// kind, so a report can say how many of them each side holds and not only how
// many differ. Kind is the change kind, the one the changes of those objects
// carry. Matched counts the objects both sides hold that the comparer takes to
// be the same object, whether they differ or not, and however a plan applies
// the difference: the comparer reports one change for the object, even where
// the plan drops it and creates it again. Added counts the changes of the kind
// that create an object the database lacks, and Removed the ones that drop an
// object the desired state does not declare. A change is one of the three and
// never two.
//
// The desired state holds Matched plus Added objects of the kind, and the
// database Matched plus Removed. An object the comparer leaves out is counted
// nowhere: one the run excludes, one it keeps without comparing, one it
// reports as undecided, and one below a parent that only one side holds, whose
// state the parent's own change owns. So two sides with no difference count
// the same.
//
// An entry claims every object of its kind in the batch. A comparer that does
// not count a kind leaves it out, and a reader then knows nothing about the
// kind rather than that it holds none. A kind the batch holds nothing of may
// be left out or counted with zeros.
type ObjectCount struct {
	Kind    Kind
	Matched int
	Added   int
	Removed int
}

// ObjectComparisonService compares named feature objects as a contextual batch.
// It returns no partial result after an error or cancellation, performs no
// database mutation, and must not mutate the supplied snapshots.
type ObjectComparisonService interface {
	CompareObjects(context.Context, ObjectComparisonRequest) (ObjectComparisonResult, error)
}

// ComparisonRuntime supplies selected comparison and conversion services with
// the local codecs needed to capture their schema and change representations.
type ComparisonRuntime interface {
	TargetResolver
	ConversionRuntime
	ComparisonService
}

// SnapshotObjectState validates source definitions and concrete representations
// before a semantic service runs. An empty collection adds no coverage claims.
func (r Registry) SnapshotObjectState(ctx context.Context, representation Representation, state ObjectState) (ObjectState, error) {
	if _, err := r.EncodeCoverage(ctx, representation, state.Coverage); err != nil {
		return ObjectState{}, err
	}
	objects, err := state.Objects.All()
	if err != nil {
		return ObjectState{}, err
	}
	values := make([]Value, len(objects))
	for i, object := range objects {
		values[i] = object.Value
	}
	values, err = r.SnapshotValues(ctx, representation, values)
	if err != nil {
		return ObjectState{}, err
	}
	for i := range objects {
		objects[i].Value = values[i]
	}
	cloned, err := NewObjects(objects...)
	if err != nil {
		return ObjectState{}, err
	}
	return ObjectState{Objects: cloned, Coverage: state.Coverage}, nil
}
