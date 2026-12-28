package schemaext

import (
	"context"

	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
)

// FeatureState captures named objects and settings attached to common objects.
// Coverage records the source's authority for both surfaces. Adding a provider
// to the runtime never enrolls its models in an already captured source.
type FeatureState struct {
	Objects  Objects
	Facets   []FacetRecord
	Coverage Coverage
}

// ComparisonRequest is the common feature comparison boundary. Providers keep
// distinct object and facet semantics while the caller supplies one captured
// state and receives one complete accounting of changes and limitations.
// DeclaredRelations names the tables, views and materialized views the desired
// schema declares; see [ObjectComparisonRequest].
type ComparisonRequest struct {
	Target       string
	Identifiers  identifier.Semantics
	Capabilities capability.Capabilities
	Desired      FeatureState
	Current      FeatureState
	Owners       []ParentState
	// Requests are changes the caller asks for that a comparison cannot find,
	// one per subject and action. Each goes to the owner of its subject's
	// named-object kind; see [ChangeRequest].
	Requests          []ChangeRequest
	DeclaredRelations []objectidentity.ID
	// DeclaredRoles names the roles the desired schema manages. An empty list
	// manages none. See [ObjectComparisonRequest.DeclaredRoles].
	DeclaredRoles []objectidentity.ID
	// DatabasePath is the absolute path of the database the current state
	// describes, such as /local, and empty when the target has none or the
	// caller does not know it. An owner whose objects name other objects by
	// path reads an absolute one against it. See [ObjectComparisonRequest].
	DatabasePath string
	// DesiredLimits and CurrentLimits are what each side's description says
	// it does not describe, in the common not-described vocabulary: a
	// document's coverage header, a Go notdescribed declaration, or what a
	// read recorded it could not look at. Before an owner compares, the
	// runtime folds the records the owner maps onto its models into their
	// coverage; see [LimitMapping]. Records nothing maps change nothing here.
	DesiredLimits, CurrentLimits coverage.Set
	// Exclusions are the subjects the run's configuration leaves out of the
	// comparison; see [Exclusion]. The runtime refuses a kind it does not
	// read.
	Exclusions []Exclusion
	// DeclaredColumns are the columns the desired schema declares, for an
	// owner whose objects a common column may depend on; see [DeclaredColumn].
	DeclaredColumns []DeclaredColumn
	// References identifies types, expressions and operator classes that
	// may need an installed extension and the server's install prerequisites.
	References DeclarationReferences
	// DesiredConstraints and CurrentConstraints supply common constraint
	// definitions to attached-setting comparisons; see ConstraintContext.
	DesiredConstraints []ConstraintContext
	CurrentConstraints []ConstraintContext
	// DesiredOrigin and CurrentOrigin say where each side was read from. The
	// runtime gives both to every object comparison; see
	// [ObjectComparisonRequest.DesiredOrigin].
	DesiredOrigin, CurrentOrigin Origin
}

// ComparisonResult joins the selected object and facet owners' replies. No
// changes are usable without Complete. An operational error exposes no result.
// Skipped lists the objects the runtime left out because the target does not
// serve their model and their owner answers [OffTargetSkip]; they are not
// changes. Unmanaged lists the objects the object owners plan nothing for
// because the desired state does not manage them. Counts holds one entry per change kind that every object or facet
// owner which compares it counted, sorted by kind; see [ObjectCount].
type ComparisonResult struct {
	Complete     bool
	Desired      FeatureState
	Changes      []ChangeRecord
	FacetChanges []FacetChange
	Undecided    []UndecidedChange
	Unmanaged    []UnmanagedObject
	Skipped      []SkippedObject
	Counts       []ObjectCount
}

// ComparisonService compares both feature surfaces as one contextual operation.
// It retains each model's semantics and source coverage without translating
// attached settings into synthetic named objects.
type ComparisonService interface {
	CompareFeatures(context.Context, ComparisonRequest) (ComparisonResult, error)
}

// ExtensionRequirement names one prerequisite for an available version.
// Default reports which version an unversioned CREATE selects.
type ExtensionRequirement struct {
	Name     string `json:"name"`
	Version  string `json:"version"`
	Required string `json:"required"`
	Default  bool   `json:"default"`
}

// DeclarationReferences carries references that need resolution by their
// feature owner. An operator class or a default function may be installed by
// an extension that the schema leaves implicit.
type DeclarationReferences struct {
	Types                 []string
	Expressions           []string
	OperatorClasses       []string
	ExtensionRequirements []ExtensionRequirement
}

// ExtensionDependency lets a feature owner identify a removed extension
// that supplies members a retained declaration uses. It also reports the
// prerequisites of the installation so the policy can keep those too.
type ExtensionDependency interface {
	ExtensionDependency(DeclarationReferences) (used bool, prerequisites []string)
}
