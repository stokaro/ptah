package chschema

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
)

// WorkloadEntityKind identifies one ClickHouse workload entity: a resource
// (`CREATE RESOURCE`) or a workload (`CREATE WORKLOAD`). Both belong to the
// whole server rather than to a database, and they share one namespace:
// measured on 24.11.5, 25.8.33 and 26.11.9, `CREATE RESOURCE w (QUERY)` beside
// a workload named w answers `Workload entity 'w' already exists`, and the
// reverse does too. So one model holds both, and a name identifies one entity
// whichever it is.
const WorkloadEntityKind schemaext.Kind = "ptah.run/clickhouse/workload-entity"

// WorkloadEntityNotDescribed is the not-described coverage kind of workload
// entities: `ptah:not-described workload_entity` in a document's header. A
// read records it when the account could not inspect the server's entities,
// so a document exported from that read says it leaves them out. No document
// claims to describe workload entities, so the record limits no claim. The
// spelling is the selector type that names the kind.
const WorkloadEntityNotDescribed coverage.Kind = "workload_entity"

// DiskAccess is the operation a disk resource schedules.
type DiskAccess string

const (
	// DiskRead schedules the reads of a disk: `READ DISK d`.
	DiskRead DiskAccess = "read"
	// DiskWrite schedules the writes of a disk: `WRITE DISK d`.
	DiskWrite DiskAccess = "write"
)

// ResourceClause is one clause of a resource's definition: the reads or the
// writes of one disk, or of every disk when Disk is empty (`READ ANY DISK`).
type ResourceClause struct {
	Access DiskAccess `json:"access"`
	Disk   string     `json:"disk,omitempty"`
}

// Resource declares a resource that schedules disk I/O. Clauses is a set:
// order carries no meaning, and the server keeps a clause once.
//
// The model holds disk resources only. CPU (`MASTER THREAD`, `WORKER
// THREAD`), query slot (`QUERY`) and memory (`MEMORY RESERVATION`) resources
// are other forms with another cost unit, which a definition here cannot
// state; [ParseWorkloadEntity] refuses them by name.
type Resource struct {
	Clauses []ResourceClause `json:"clauses"`
}

// WorkloadSetting is one `name = value [FOR resource]` entry of a workload's
// SETTINGS clause. Value is the literal as SQL writes it: a number, such as
// `9` or `0.5`, or a single-quoted string, such as `'1Mi'`. An empty Resource
// applies the setting to every resource.
type WorkloadSetting struct {
	Name     string `json:"name"`
	Value    string `json:"value"`
	Resource string `json:"resource,omitempty"`
}

// Workload declares a workload: the workload it belongs to, empty for a root,
// and its settings. Settings is a set keyed by name and resource.
type Workload struct {
	Parent   string            `json:"parent,omitempty"`
	Settings []WorkloadSetting `json:"settings,omitempty"`
}

// WorkloadEntity is a resource or a workload, exactly one of the two. Its
// name is its object identity (see [WorkloadEntityRef]), never a field here.
type WorkloadEntity struct {
	Resource *Resource `json:"resource,omitempty"`
	Workload *Workload `json:"workload,omitempty"`
}

// DesiredWorkloadEntity declares one workload entity.
type DesiredWorkloadEntity struct {
	WorkloadEntity
}

// ObservedWorkloadEntity is one workload entity as system.resources or
// system.workloads reports it. An entity the read cannot describe, such as a
// CPU resource, carries no value and a coverage limit instead.
type ObservedWorkloadEntity struct {
	WorkloadEntity
}

// Kind returns the workload entity model identity.
func (*DesiredWorkloadEntity) Kind() schemaext.Kind { return WorkloadEntityKind }

// ServerObjectLabel names the entity's form, resource or workload; see
// [schemaext.ServerObject].
func (v *DesiredWorkloadEntity) ServerObjectLabel() string { return strings.ToLower(v.Noun()) }

// ServerObjectKind describes the workload entities; see
// [schemaext.ServerObject].
func (*DesiredWorkloadEntity) ServerObjectKind() schemaext.ServerObjectKind {
	return schemaext.ServerObjectKind{Model: WorkloadEntityKind, NotDescribed: WorkloadEntityNotDescribed, Statements: []string{"RESOURCE", "WORKLOAD"}}
}

// Kind returns the workload entity model identity.
func (*ObservedWorkloadEntity) Kind() schemaext.Kind { return WorkloadEntityKind }

// Clone returns an independent declaration. A nil receiver remains typed nil.
func (v *DesiredWorkloadEntity) Clone() schemaext.Value { return v.Copy() }

// Copy is [DesiredWorkloadEntity.Clone] without the interface. A nil
// receiver returns nil.
func (v *DesiredWorkloadEntity) Copy() *DesiredWorkloadEntity {
	if v == nil {
		return nil
	}
	return &DesiredWorkloadEntity{WorkloadEntity: v.WorkloadEntity.Copy()}
}

// Clone returns an independent observation. A nil receiver remains typed nil.
func (v *ObservedWorkloadEntity) Clone() schemaext.Value { return v.Copy() }

// Copy is [ObservedWorkloadEntity.Clone] without the interface. A nil
// receiver returns nil.
func (v *ObservedWorkloadEntity) Copy() *ObservedWorkloadEntity {
	if v == nil {
		return nil
	}
	return &ObservedWorkloadEntity{WorkloadEntity: v.WorkloadEntity.Copy()}
}

// Equal compares two declarations as [WorkloadEntity.Same] does.
func (v *DesiredWorkloadEntity) Equal(other schemaext.Value) bool {
	right, ok := other.(*DesiredWorkloadEntity)
	if !ok || v == nil || right == nil {
		return ok && v == nil && right == nil
	}
	return v.Same(right.WorkloadEntity)
}

// Equal compares two observations as [WorkloadEntity.Same] does.
func (v *ObservedWorkloadEntity) Equal(other schemaext.Value) bool {
	right, ok := other.(*ObservedWorkloadEntity)
	if !ok || v == nil || right == nil {
		return ok && v == nil && right == nil
	}
	return v.Same(right.WorkloadEntity)
}

// Desired captures an observed entity as the declaration that creates it. A
// nil receiver remains nil.
func (v *ObservedWorkloadEntity) Desired() *DesiredWorkloadEntity {
	if v == nil {
		return nil
	}
	return &DesiredWorkloadEntity{WorkloadEntity: v.WorkloadEntity.Copy()}
}

// Observed projects a declaration as the entity the server holds once it is
// created. A nil or invalid declaration is refused.
func (v *DesiredWorkloadEntity) Observed() (*ObservedWorkloadEntity, error) {
	if err := ValidateDesiredWorkloadEntity(v); err != nil {
		return nil, err
	}
	return &ObservedWorkloadEntity{WorkloadEntity: v.WorkloadEntity.Copy()}, nil
}

// Copy returns an entity that shares no list with e.
func (e WorkloadEntity) Copy() WorkloadEntity {
	var cloned WorkloadEntity
	if e.Resource != nil {
		cloned.Resource = &Resource{Clauses: slices.Clone(e.Resource.Clauses)}
	}
	if e.Workload != nil {
		cloned.Workload = &Workload{Parent: e.Workload.Parent, Settings: slices.Clone(e.Workload.Settings)}
	}
	return cloned
}

// Same reports whether two entities define the same scheduling: the same
// form, the same clauses as a set, or the same parent and settings as a set.
// A setting value compares as the number or the string it spells, so `1.50`
// and `1.5` are one value, as the server writes both back as `1.5`, while
// `'1Mi'` and `1048576` stay different spellings.
func (e WorkloadEntity) Same(other WorkloadEntity) bool {
	switch {
	case e.Resource != nil && other.Resource != nil:
		return slices.Equal(sortedClauses(e.Resource.Clauses), sortedClauses(other.Resource.Clauses))
	case e.Workload != nil && other.Workload != nil:
		left, right := sortedSettings(e.Workload.Settings), sortedSettings(other.Workload.Settings)
		return e.Workload.Parent == other.Workload.Parent && slices.EqualFunc(left, right, func(a, b WorkloadSetting) bool {
			return a.Name == b.Name && a.Resource == b.Resource && SameSettingValue(a.Value, b.Value)
		})
	default:
		return e.Resource == nil && other.Resource == nil && e.Workload == nil && other.Workload == nil
	}
}

// References returns the names of the entities e requires to exist: a
// workload's parent and the resources its settings name, each once, in byte
// order. A resource requires nothing.
func (e WorkloadEntity) References() []string {
	if e.Workload == nil {
		return nil
	}
	var names []string
	if e.Workload.Parent != "" {
		names = append(names, e.Workload.Parent)
	}
	for _, setting := range e.Workload.Settings {
		if setting.Resource != "" {
			names = append(names, setting.Resource)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// Noun is the server's word for the entity's form: RESOURCE or WORKLOAD.
func (e WorkloadEntity) Noun() string {
	if e.Resource != nil {
		return "RESOURCE"
	}
	return "WORKLOAD"
}

// canonical orders the clauses and the settings, so equal entities encode to
// the same bytes.
func (e WorkloadEntity) canonical() WorkloadEntity {
	cloned := e.Copy()
	if cloned.Resource != nil {
		cloned.Resource.Clauses = sortedClauses(cloned.Resource.Clauses)
	}
	if cloned.Workload != nil {
		cloned.Workload.Settings = sortedSettings(cloned.Workload.Settings)
		if len(cloned.Workload.Settings) == 0 {
			cloned.Workload.Settings = nil
		}
	}
	return cloned
}

// SameSettingValue compares two setting literals: two numbers by value, two
// strings by their content, and a number never equals a string.
func SameSettingValue(left, right string) bool {
	leftText, leftString := settingString(left)
	rightText, rightString := settingString(right)
	if leftString || rightString {
		return leftString && rightString && leftText == rightText
	}
	leftNumber, leftErr := strconv.ParseFloat(left, 64)
	rightNumber, rightErr := strconv.ParseFloat(right, 64)
	if leftErr != nil || rightErr != nil {
		return left == right
	}
	return leftNumber == rightNumber
}

// settingString returns the content of a single-quoted literal and true, or
// the text and false for anything else.
func settingString(literal string) (string, bool) {
	if len(literal) < 2 || literal[0] != '\'' || literal[len(literal)-1] != '\'' {
		return literal, false
	}
	value, err := unquoteString(literal)
	if err != nil {
		return literal, false
	}
	return value, true
}

// WorkloadEntityRef builds the identity of the workload entity name. The name
// is used as it is: ClickHouse compares entity names exactly.
func WorkloadEntityRef(name string) objectidentity.ID {
	semantics := identifier.ForDialect(platform.ClickHouse)
	return objectidentity.ID{
		Kind: objectidentity.Kind(WorkloadEntityKind),
		Name: objectidentity.Part{Source: name, Normalized: semantics.TableIdentityKey(name)},
	}
}

// ValidateWorkloadEntityRef requires an identity of this kind with a name and
// nothing else: an entity belongs to the server, not to a database or a table.
func ValidateWorkloadEntityRef(ref objectidentity.ID) error {
	if ref.Kind != objectidentity.Kind(WorkloadEntityKind) || !ref.Database.Empty() || !ref.Namespace.IsZero() ||
		!ref.Catalog.Empty() || !ref.Schema.Empty() || !ref.Parent.Empty() || !ref.Signature.IsZero() {
		return fmt.Errorf("%w: a ClickHouse workload entity reference has kind %q and a name alone", schemaext.ErrInvalidValue, WorkloadEntityKind)
	}
	if ref.Name.Source == "" || ref.Name.Normalized == "" {
		return fmt.Errorf("%w: a ClickHouse workload entity requires a name", schemaext.ErrInvalidValue)
	}
	return validText("workload entity name", ref.Name.Source)
}

// DesiredWorkloadEntityObject captures one declared entity under ref.
func DesiredWorkloadEntityObject(ref objectidentity.ID, entity DesiredWorkloadEntity) (schemaext.Object, error) {
	if err := ValidateWorkloadEntityRef(ref); err != nil {
		return schemaext.Object{}, err
	}
	if err := ValidateDesiredWorkloadEntity(&entity); err != nil {
		return schemaext.Object{}, err
	}
	if err := validateSelfReference(ref.Name.Source, entity.WorkloadEntity); err != nil {
		return schemaext.Object{}, workloadError(schemaext.Desired, err)
	}
	return schemaext.Object{Ref: ref, Value: entity.Copy()}, nil
}

// ObservedWorkloadEntityObject captures one entity a read reported under ref.
func ObservedWorkloadEntityObject(ref objectidentity.ID, entity ObservedWorkloadEntity) (schemaext.Object, error) {
	if err := ValidateWorkloadEntityRef(ref); err != nil {
		return schemaext.Object{}, err
	}
	if err := ValidateObservedWorkloadEntity(&entity); err != nil {
		return schemaext.Object{}, err
	}
	return schemaext.Object{Ref: ref, Value: entity.Copy()}, nil
}

// ValidateDesiredWorkloadEntity checks representation invariants: exactly one
// form, a resource with at least one clause and no clause twice, and a
// workload whose settings are well formed and name each setting once per
// resource.
func ValidateDesiredWorkloadEntity(v *DesiredWorkloadEntity) error {
	if v == nil {
		return workloadError(schemaext.Desired, fmt.Errorf("%w: nil workload entity declaration", schemaext.ErrInvalidValue))
	}
	if err := validateWorkloadEntity(v.WorkloadEntity); err != nil {
		return workloadError(schemaext.Desired, err)
	}
	return nil
}

// ValidateObservedWorkloadEntity checks the invariants
// [ValidateDesiredWorkloadEntity] checks.
func ValidateObservedWorkloadEntity(v *ObservedWorkloadEntity) error {
	if v == nil {
		return workloadError(schemaext.Observed, fmt.Errorf("%w: nil workload entity observation", schemaext.ErrInvalidValue))
	}
	if err := validateWorkloadEntity(v.WorkloadEntity); err != nil {
		return workloadError(schemaext.Observed, err)
	}
	return nil
}

func validateWorkloadEntity(e WorkloadEntity) error {
	switch {
	case e.Resource == nil && e.Workload == nil:
		return fmt.Errorf("%w: a ClickHouse workload entity is a resource or a workload", schemaext.ErrInvalidValue)
	case e.Resource != nil && e.Workload != nil:
		return fmt.Errorf("%w: a ClickHouse workload entity is a resource or a workload, not both", schemaext.ErrInvalidValue)
	case e.Resource != nil:
		return validateResource(*e.Resource)
	default:
		return validateWorkload(*e.Workload)
	}
}

func validateResource(r Resource) error {
	if len(r.Clauses) == 0 {
		return fmt.Errorf("%w: a ClickHouse resource names at least one READ or WRITE clause", schemaext.ErrInvalidValue)
	}
	seen := make(map[ResourceClause]bool, len(r.Clauses))
	for _, clause := range r.Clauses {
		if clause.Access != DiskRead && clause.Access != DiskWrite {
			return fmt.Errorf("%w: unknown ClickHouse resource access %q", schemaext.ErrInvalidValue, clause.Access)
		}
		if err := validText("resource disk", clause.Disk); err != nil {
			return err
		}
		if seen[clause] {
			return fmt.Errorf("%w: a ClickHouse resource states %s twice", schemaext.ErrInvalidValue, clause)
		}
		seen[clause] = true
	}
	return nil
}

func validateWorkload(w Workload) error {
	if err := validText("workload parent", w.Parent); err != nil {
		return err
	}
	type key struct{ name, resource string }
	seen := make(map[key]bool, len(w.Settings))
	for _, setting := range w.Settings {
		if !isSettingName(setting.Name) {
			return fmt.Errorf("%w: ClickHouse workload setting name %q is not a plain identifier", schemaext.ErrInvalidValue, setting.Name)
		}
		if !isSettingLiteral(setting.Value) {
			return fmt.Errorf("%w: ClickHouse workload setting %s has value %q, which is neither a number nor a single-quoted string",
				schemaext.ErrInvalidValue, setting.Name, setting.Value)
		}
		if err := validText("workload setting resource", setting.Resource); err != nil {
			return err
		}
		k := key{setting.Name, setting.Resource}
		if seen[k] {
			return fmt.Errorf("%w: a ClickHouse workload sets %s twice%s", schemaext.ErrInvalidValue, setting.Name, forResource(setting.Resource))
		}
		seen[k] = true
	}
	return nil
}

// validateSelfReference refuses an entity that names itself: the server
// refuses it as a cycle, and a plan could never order it.
func validateSelfReference(name string, e WorkloadEntity) error {
	if slices.Contains(e.References(), name) {
		return fmt.Errorf("%w: ClickHouse workload %q names itself", schemaext.ErrInvalidValue, name)
	}
	return nil
}

func forResource(resource string) string {
	if resource == "" {
		return ""
	}
	return " for resource " + strconv.Quote(resource)
}

// String writes the clause as the server does, such as `READ DISK s3` or
// `WRITE ANY DISK`, with the disk name as it is.
func (c ResourceClause) String() string {
	operation := strings.ToUpper(string(c.Access))
	if c.Disk == "" {
		return operation + " ANY DISK"
	}
	return operation + " DISK " + c.Disk
}

func isSettingName(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		if r != '_' && !isASCIILetter(r) && (i == 0 || !isASCIIDigit(r)) {
			return false
		}
	}
	return true
}

func isSettingLiteral(literal string) bool {
	if _, ok := settingString(literal); ok {
		return validText("workload setting value", literal) == nil
	}
	_, err := strconv.ParseFloat(literal, 64)
	return err == nil && !strings.ContainsAny(literal, " \t\n_")
}

func isASCIILetter(r rune) bool { return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' }

func isASCIIDigit(r rune) bool { return r >= '0' && r <= '9' }

func sortedClauses(clauses []ResourceClause) []ResourceClause {
	sorted := slices.Clone(clauses)
	slices.SortFunc(sorted, func(a, b ResourceClause) int {
		return cmp.Or(cmp.Compare(a.Access, b.Access), cmp.Compare(a.Disk, b.Disk))
	})
	return sorted
}

func sortedSettings(settings []WorkloadSetting) []WorkloadSetting {
	sorted := slices.Clone(settings)
	slices.SortFunc(sorted, func(a, b WorkloadSetting) int {
		return cmp.Or(cmp.Compare(a.Resource, b.Resource), cmp.Compare(a.Name, b.Name))
	})
	return sorted
}

// workloadError names the model and representation a refusal is about, as
// the typed error the codec boundary recognizes.
func workloadError(representation schemaext.Representation, err error) error {
	return &schemaext.InvalidModelError{Kind: WorkloadEntityKind, Representation: representation, Message: err.Error()}
}

// unquoteString reads a ClickHouse single-quoted literal: a backslash escapes
// the next character, with the usual letters for control characters, and a
// doubled quote stands for one.
func unquoteString(literal string) (string, error) {
	body := literal[1 : len(literal)-1]
	var b strings.Builder
	for i := 0; i < len(body); i++ {
		c := body[i]
		switch {
		case c == '\\' && i+1 < len(body):
			i++
			b.WriteByte(unescape(body[i]))
		case c == '\'' && i+1 < len(body) && body[i+1] == '\'':
			i++
			b.WriteByte('\'')
		case c == '\\' || c == '\'':
			return "", fmt.Errorf("%w: unterminated string literal %s", schemaext.ErrInvalidValue, literal)
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), nil
}

func unescape(c byte) byte {
	switch c {
	case 'n':
		return '\n'
	case 't':
		return '\t'
	case 'r':
		return '\r'
	case '0':
		return 0
	default:
		return c
	}
}
