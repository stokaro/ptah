package providerhost

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"ptah.run/core/annotation"
	"ptah.run/core/coverage"
	"ptah.run/core/schemaext"
	"ptah.run/internal/providerdescription"
	"ptah.run/internal/providersource"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// goSource is the provider's claim on Go annotation syntax: the directives it
// owns, indexed by name, and the coverage a Go source states for them. The
// annotation frontend lexes each comment and checks the attributes against the
// claim before the host sends anything to the provider.
type goSource struct {
	claims map[string]providersource.GoClaim
	// base is the coverage of a Go source that declares nothing, which the
	// provider states once for the process. A source with declarations adds its
	// subject records to it.
	mu   sync.Mutex
	base schemaext.Coverage
	read bool
}

// goDirectiveClaims validates the Go directives of every engine, so that a
// provider whose syntax the host cannot read fails to start.
func goDirectiveClaims(description *protocol.Description) (*goSource, error) {
	claims, err := providersource.GoClaims(description.GetEngines())
	if err != nil {
		return nil, fmt.Errorf("%w: %w", provider.ErrProtocol, err)
	}
	return &goSource{claims: claims}, nil
}

// readsGoSource reports whether engine takes part in a Go source: it claims a
// directive, or an index type it reads in place of the frontend's common
// index. An engine that takes part states its coverage of every file, receives
// the header entries it claims, and writes its values.
func readsGoSource(engine *protocol.Engine) bool {
	return len(engine.GetGoSourceDirectives()) != 0 || len(engine.GetIndexKinds()) != 0
}

// annotationExtensions returns the provider's Go annotation extension, or none
// when no engine claims a directive. A provider's models reach the annotation
// frontend only through the directives it claims.
func (h *Host) annotationExtensions() []annotation.Extension {
	if h.goSource == nil {
		return nil
	}
	extension, ok := providerdescription.Annotations(h.description, h.goSource.claims)
	if !ok {
		return nil
	}
	extension.File = func() annotation.FileDecoder { return &goFileDecoder{host: h} }
	if slices.ContainsFunc(h.description.GetEngines(), func(engine *protocol.Engine) bool {
		return h.targets[engine.GetId()].encodes() && readsGoSource(engine)
	}) {
		extension.Encoder, extension.Encodes = goEncoder{host: h}, slices.Clone(extension.Kinds)
	}
	extension.Coverage = h.goCoverage
	return []annotation.Extension{extension}
}

// goBaseCoverage returns what a Go source with no declaration of the provider's
// says about its models. The annotation frontend asks for it for every file,
// and the answer does not depend on the file, so the provider is asked once.
func (h *Host) goBaseCoverage() (schemaext.Coverage, error) {
	h.goSource.mu.Lock()
	defer h.goSource.mu.Unlock()
	if h.goSource.read {
		return h.goSource.base, nil
	}
	var combined schemaext.Coverage
	for _, engine := range h.description.GetEngines() {
		if !readsGoSource(engine) {
			continue
		}
		decoded, err := h.decodeGoSource(engine, nil, nil, nil)
		if err != nil {
			return schemaext.Coverage{}, err
		}
		claim, err := h.sourceCoverage(engine.GetId(), protocol.SourceDocument_GO_ANNOTATIONS, decoded.GetCoverage())
		if err != nil {
			return schemaext.Coverage{}, err
		}
		if combined, err = combined.Combine(claim); err != nil {
			return schemaext.Coverage{}, err
		}
	}
	h.goSource.base, h.goSource.read = combined, true
	return combined, nil
}

// decodeGoSource sends one engine's Go declarations to the provider as one
// document. The annotation frontend passes no context to an owner, so the
// request is not tied to the command's cancellation; it ends when the provider
// process does.
func (h *Host) decodeGoSource(engine *protocol.Engine, tables annotation.Tables, declarations []annotation.Declaration, limits []coverage.Object) (*protocol.DecodedSourceDocument, error) {
	ctx := context.Background()
	request, err := providersource.GoAnnotations(ctx, engine, tables, declarations)
	if err != nil {
		return nil, err
	}
	for _, limit := range limits {
		request.Documents[0].Limits = append(request.Documents[0].Limits, &protocol.SchemaCoverageLimit{Kind: string(limit.Kind), Name: limit.Name,
			Reason: string(limit.Reason), Provenance: string(limit.Provenance)})
	}
	decoded, err := h.client.DecodeSource(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("decode Go directives of engine %q: %w", engine.GetId(), err)
	}
	if len(decoded.GetDocuments()) != 1 {
		return nil, fmt.Errorf("provider returned %d Go documents for one", len(decoded.GetDocuments()))
	}
	return decoded.GetDocuments()[0], nil
}

// goFileDecoder collects the provider's declarations of one Go file and decodes
// them together once the file's tables are known, so a table-scope directive
// can be written before the table directive of its struct.
type goFileDecoder struct {
	host         *Host
	declarations []annotation.Declaration
	subjects     []schemaext.SubjectCoverage
}

func (d *goFileDecoder) Decode(declaration annotation.Declaration) ([]annotation.Contribution, error) {
	d.declarations = append(d.declarations, declaration)
	return nil, nil
}

func (d *goFileDecoder) Finish(tables annotation.Tables) ([]annotation.Contribution, error) {
	var engines []*protocol.Engine
	byEngine := make(map[string][]annotation.Declaration)
	for _, declaration := range d.declarations {
		engine := d.host.goDeclarationEngine(declaration)
		if _, seen := byEngine[engine.GetId()]; !seen {
			engines = append(engines, engine)
		}
		byEngine[engine.GetId()] = append(byEngine[engine.GetId()], declaration)
	}
	var contributions []annotation.Contribution
	for _, engine := range engines {
		declarations := byEngine[engine.GetId()]
		document, err := d.host.decodeGoSource(engine, tables, declarations, nil)
		if err != nil {
			return nil, refuseDocument(declarations, err)
		}
		fileCoverage, err := d.host.sourceCoverage(engine.GetId(), protocol.SourceDocument_GO_ANNOTATIONS, document.GetCoverage())
		if err != nil {
			return nil, refuseDocument(declarations, err)
		}
		d.subjects = append(d.subjects, fileCoverage.SubjectRecords()...)
		for i, fragment := range document.GetFragments() {
			for _, value := range fragment.GetValues() {
				contribution, err := d.host.goContribution(engine.GetId(), tables, declarations[i], value)
				if err != nil {
					return nil, &annotation.DeclarationError{Declaration: declarations[i], Err: err}
				}
				contributions = append(contributions, contribution)
			}
		}
	}
	return contributions, nil
}

// goDeclarationEngine is the engine that reads a declaration: the one whose
// index-kind claim names the type of an index directive the provider reads
// whole, and otherwise the one that claims its directive.
func (h *Host) goDeclarationEngine(declaration annotation.Declaration) *protocol.Engine {
	if declaration.Directive == "ptah:schema:index" {
		if engine := providerdescription.IndexKindEngine(h.description.GetEngines(), declaration.Attributes["type"]); engine != nil {
			return engine
		}
	}
	return h.goSource.claims[declaration.Directive].Engine
}

// refuseDocument places a refusal of a whole document at the first declaration
// the document carries, which is the one a provider that names none is read as
// refusing. It says so where the document carried several.
func refuseDocument(declarations []annotation.Declaration, err error) error {
	if len(declarations) > 1 {
		err = fmt.Errorf("%w (reported at the first of %d Go directives sent together)", err, len(declarations))
	}
	return &annotation.DeclarationError{Declaration: declarations[0], Err: err}
}

// Cover adds the subjects the provider stated for this file's declarations to
// the coverage a Go source holds, so a table that wrote a directive and a table
// that did not are told apart.
func (d *goFileDecoder) Cover(claim schemaext.Coverage) (schemaext.Coverage, error) {
	if len(d.subjects) == 0 {
		return claim, nil
	}
	return schemaext.NewCoverage(claim.Representation(), claim.KindRecords(), slices.Concat(claim.SubjectRecords(), d.subjects))
}

func (h *Host) goContribution(engine string, tables annotation.Tables, declaration annotation.Declaration, source *protocol.SourceModelValue) (annotation.Contribution, error) {
	decoded, err := h.decodedValue(engine, source)
	if err != nil {
		return annotation.Contribution{}, err
	}
	result := annotation.Contribution{Label: string(decoded.kind), Source: declaration, Targets: []string{engine}}
	switch source.GetPlacement() {
	case protocol.SourceModelValue_NATIVE_OBJECT:
		result.Object = &schemaext.Object{Ref: decoded.subject, Value: decoded.value, Targets: []string{engine}}
	case protocol.SourceModelValue_FACET:
		if result.Table, result.Subject, err = h.goFacetSubject(engine, tables, declaration, decoded, source.GetValue().GetValue().GetOwner()); err != nil {
			return annotation.Contribution{}, err
		}
		result.Facet = decoded.value
	default:
		return annotation.Contribution{}, fmt.Errorf("unknown decoded Go placement")
	}
	return result, nil
}

// goFacetSubject says where a decoded facet attaches. A facet of a column or
// an index directive must belong to the column or index the directive
// describes: the host sent that subject, and a provider that answers for
// another part would set it on an object the author never named. A facet of a
// table or document directive attaches to the table its owner names, except
// that a table directive may also answer for a column of its own table: see
// [goTableColumn].
func (h *Host) goFacetSubject(engine string, tables annotation.Tables, declaration annotation.Declaration,
	decoded decodedSourceValue, owner *protocol.Reference) (table string, subject annotation.Subject, err error) {
	if providersource.GoIndexKind(h.goDeclarationEngine(declaration), declaration) != nil {
		return goIndexTable(tables, declaration, owner)
	}
	claim := h.goSource.claims[declaration.Directive].Directive
	scope := claim.GetScope()
	if scope == protocol.GoSourceDirective_COLUMN || scope == protocol.GoSourceDirective_INDEX {
		index, expected, err := providersource.GoSubject(engine, tables, claim, declaration)
		if err != nil {
			return "", annotation.Subject{}, err
		}
		if !providersource.SameSubject(owner, expected) {
			return "", annotation.Subject{}, fmt.Errorf("decoded Go facet is owned by %s %q, not the %s %q the directive describes",
				owner.GetKind(), owner.GetName(), expected.GetKind(), expected.GetName())
		}
		return tables[index].QualifiedName(), declaration.Subject, nil
	}
	if scope == protocol.GoSourceDirective_TABLE && owner.GetKind() == "column" {
		return goTableColumn(engine, tables, claim, declaration, owner)
	}
	if err := decoded.requireTable("Go"); err != nil {
		return "", annotation.Subject{}, err
	}
	index, err := goTable(tables, owner)
	if err != nil {
		return "", annotation.Subject{}, err
	}
	return tables[index].QualifiedName(), annotation.Subject{}, nil
}

// goIndexTable places a value decoded from an index declaration the provider
// reads whole: a facet of the table the index is on, which the provider names
// by the table's schema and name.
func goIndexTable(tables annotation.Tables, declaration annotation.Declaration, owner *protocol.Reference) (table string, subject annotation.Subject, err error) {
	index, err := tables.Owning(declaration.Struct, declaration.Attributes["table"], "the index directive")
	if err != nil {
		return "", annotation.Subject{}, err
	}
	home := tables[index]
	if !providersource.SameSubject(owner, &protocol.Reference{Kind: "table", Schema: home.Schema, Name: home.Name}) {
		return "", annotation.Subject{}, fmt.Errorf("decoded Go facet is owned by %s %q, not the table %q of the index %q", owner.GetKind(), owner.GetName(),
			home.QualifiedName(), declaration.Subject.Name)
	}
	return home.QualifiedName(), annotation.Subject{}, nil
}

// goTableColumn places a value that a table-scope directive declares for a
// column, such as the column families a table directive lists the columns of.
// The column must belong to the table of the directive's struct: the owner
// names it by the table's schema, the table as the only path component and the
// column's name, and the field the name denotes is a field of that struct. The
// frontend attaches the value to that field once the file is read and refuses
// a name the struct declares no field for. A column of another table, and a
// reference with a database, catalog or overload, are refused rather than
// placed by guess.
func goTableColumn(engine string, tables annotation.Tables, claim *protocol.GoSourceDirective, declaration annotation.Declaration,
	owner *protocol.Reference) (table string, subject annotation.Subject, err error) {
	index, _, err := providersource.GoSubject(engine, tables, claim, declaration)
	if err != nil {
		return "", annotation.Subject{}, err
	}
	home := tables[index]
	if owner.GetName() == "" || owner.GetDatabase() != "" || owner.GetCatalog() != "" || len(owner.GetOverload()) != 0 ||
		owner.GetSchema() != home.Schema || !slices.Equal(owner.GetPath(), []string{home.Name}) {
		return "", annotation.Subject{}, fmt.Errorf("decoded Go facet is owned by column %q of %q, which is not a column of the table %q the directive declares",
			owner.GetName(), owner.GetPath(), home.QualifiedName())
	}
	return home.QualifiedName(), annotation.Subject{Kind: annotation.SubjectColumn, Struct: declaration.Struct, Name: owner.GetName()}, nil
}

func goTable(tables annotation.Tables, subject *protocol.Reference) (int, error) {
	if subject.GetKind() != "table" {
		return 0, unsupported("Go facet attachment to non-table objects")
	}
	found := -1
	for i, table := range tables {
		if table.Name == subject.GetName() && table.Schema == subject.GetSchema() {
			if found >= 0 {
				return 0, fmt.Errorf("decoded Go facet has ambiguous table attachment")
			}
			found = i
		}
	}
	if found < 0 {
		return 0, fmt.Errorf("decoded Go facet names no table of the file")
	}
	return found, nil
}
