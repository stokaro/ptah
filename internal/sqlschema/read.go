package sqlschema

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	schemacoverage "ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlext"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/parser"
	"ptah.run/internal/schemaprep"
	"ptah.run/internal/tableref"
)

// Read loads a SQL desired schema into the canonical model.
//
// It is the whole of what a SQL schema source does: parse, convert, and
// finalize. Callers spelling those three steps themselves is what makes the
// conversion look like a general-purpose AST-to-model service with a package of
// its own. It is not one -- nothing else converts statements into the model,
// and nothing should have to know that finalizing is part of reading
// (stokaro/ptah#2725).
//
// The statements are returned beside the model because a source fact can
// outlive the conversion. The model records no IF NOT EXISTS for a table, so
// only the statement can say whether a redeclaration in a schema directory is
// guarded, and the declaration order a directory reports is the statements'
// rather than the model's. A caller that needs neither ignores the second
// result.
//
// Read selects no owner, so it reads the shared grammar alone; [ReadWith]
// takes the owners whose syntax a document carries.
func Read(data []byte, dialect string) (schemamodel.Database, *ast.StatementList, error) {
	return ReadOnto(data, dialect, nil)
}

// ReadOnto is [Read] for one file of a schema directory, read against
// document, what the directory's earlier files declared.
//
// A directory is one script run in file order, so a later file may add a
// column to a table an earlier file created, or change one of its columns or
// constraints. The result holds only what this file adds, the added column
// included, and the caller merges it with the document's model. A change to
// an object that model declares is made to it, in place, so the model must be
// the caller's own accumulated one rather than a copy; see [NewDocument]. The
// same document is passed for every file, because it carries what the model
// cannot. A nil document reads the file alone, as [Read] does.
func ReadOnto(
	data []byte, dialect string, document *Document,
) (schemamodel.Database, *ast.StatementList, error) {
	return ReadWith(context.Background(), data, dialect, document, Options{Owners: sqlext.None()})
}

// Options is what a read takes from its caller beside the document.
type Options struct {
	// Owners are the owners whose syntax the document may carry, and whose
	// claims a document of the dialect makes about their models. The zero
	// value is refused; [sqlext.None] reads the shared grammar alone.
	Owners sqlext.Set
	// Vocabulary is the coverage kinds the document's `ptah:not-described`
	// header may name beside the common ones, usually the vocabulary of the
	// runtime the caller compares with, such as a YDB changefeed.
	Vocabulary schemacoverage.Vocabulary
	// Relations says which table a standalone feature object is attached to,
	// usually the runtime the caller compares with. A DROP TABLE removes the
	// objects attached to the table, as the server drops them with it, such as
	// a SQL Server extended property. Without it, a DROP TABLE in a document
	// whose model holds a standalone object is refused, since the read cannot
	// tell whether the object goes with the table. Relation discovery is
	// registered per target, so a document that names no target detaches
	// nothing and is never refused for it.
	Relations featureselect.RelationRuntime
	// StoredNames receives each name the document writes longer than the
	// limit of a server that cuts it, with the name that server keeps, which
	// is the name the read records. Nil discards them; the read is the same.
	StoredNames func(StoredName)
	// Redeclared receives each constraint the document drops and then adds
	// again under its name with another definition, such as a supplemental
	// file that replaces the foreign key an ORM's export declares. Nil
	// leaves them unreported; the constraint is read as the later statement
	// declares it either way.
	Redeclared func(Redeclaration)
	// CheckCrossFileDeclarations refuses a second unguarded CREATE of a
	// table, view or index still held by an earlier file in the document.
	CheckCrossFileDeclarations bool
	// DeferReferences lets the caller append all files to the document's
	// base before calling [Document.ResolveReferences]. A standalone file
	// always resolves its own references.
	DeferReferences bool
	// Source names the document, such as a file path, for a refusal of one of
	// its `ptah:allow-not-valid` directives to point at; see
	// [NotValidAllowances].
	Source string
	// NameFolding is how the target compares database and table names, as a
	// connection read it. The zero value is a document read before any server
	// answered; see [parser.WithNameFolding].
	NameFolding catalog.NameFolding
	// TypeNames is what the document's column types mean on an engine whose
	// renderer maps portable type names. The zero value reads them as
	// portable names.
	TypeNames TypeNames
}

// ReadWith is [ReadOnto] with the owners and the coverage vocabulary the
// caller selects. ctx bounds the owners' reading of their syntax.
//
// A dialect whose documents an owner's grammar reads, as YQL is for YDB, is
// read through that grammar as a load of one file, and returns no statements:
// the grammar answers declarations, not syntax. A file of a larger load of such
// a dialect is read with the rest of the load by [ReadLoad], so document must
// be nil for one.
func ReadWith(
	ctx context.Context, data []byte, dialect string, document *Document, opts Options,
) (schemamodel.Database, *ast.StatementList, error) {
	if !opts.Owners.Selected() {
		return schemamodel.Database{}, nil, sqlext.ErrUnselected
	}
	data = bytes.TrimPrefix(data, []byte("\ufeff"))
	if err := refuseFeatureCoverageHeader(data); err != nil {
		return schemamodel.Database{}, nil, err
	}
	if err := refuseUnreadableQuotedNames(data, dialect, opts.Source); err != nil {
		return schemamodel.Database{}, nil, err
	}
	allowances, err := readNotValidAllowances(data, dialect, opts.Source)
	if err != nil {
		return schemamodel.Database{}, nil, err
	}
	if ReadsAsLoad(dialect, opts.Owners) {
		if document != nil {
			return schemamodel.Database{}, nil, fmt.Errorf(
				"a %s document of a larger load is read with the rest of the load, not on its own", dialect)
		}
		loaded, err := ReadLoad(ctx, sqlext.GrammarRequest{Target: dialect, Files: []sqlext.SourceFile{{Text: string(data)}}}, opts)
		if refused, ok := errors.AsType[*sqlext.FileError](err); ok {
			return schemamodel.Database{}, nil, refused.Err
		}
		if err != nil {
			return schemamodel.Database{}, nil, err
		}
		if err := takeNotValidAllowances(ctx, &loaded.Database, allowances); err != nil {
			return schemamodel.Database{}, nil, err
		}
		return loaded.Database, nil, nil
	}
	database, statements, err := convert(ctx, data, dialect, document, opts)
	if err != nil {
		return schemamodel.Database{}, nil, err
	}
	if err := describe(&database, data, dialect, opts); err != nil {
		return schemamodel.Database{}, nil, err
	}
	schemamodel.Finalize(&database)
	qualifyReferencesInTheirTablesSchema(&database, dialect)
	// Every verb that reads a declared schema, whether or not it renders or
	// compares it, refuses two CHECKs of one name in one table. Two tables are
	// left to the callers that know the server's dialect, since a mysql URL
	// may reach MariaDB.
	if err := schemaprep.ValidateCheckNamesWithinTables(&database, dialect); err != nil {
		return schemamodel.Database{}, nil, err
	}
	if err := takeNotValidAllowances(ctx, &database, allowances); err != nil {
		return schemamodel.Database{}, nil, err
	}
	if err := declareInserts(ctx, &database, document, string(data), dialect); err != nil {
		return schemamodel.Database{}, nil, err
	}
	return database, statements, nil
}

// qualifyReferencesInTheirTablesSchema writes the schema of the referencing
// table into each table constraint's foreign key reference written without
// one, on a target that reads such a reference there rather than in the
// session's default schema ([descriptor.Schemas.BareReferenceInSessionSchema]).
// MySQL reads REFERENCES t of a table app.y as app.t whichever database USE
// selected, so the document reads as the one that writes every reference with
// its database. On SQL Server and the PostgreSQL family the reference stays as
// written, for the target to read in the session's default schema.
func qualifyReferencesInTheirTablesSchema(database *schemamodel.Database, dialect string) {
	if described, _ := platform.Lookup(dialect); described.Schemas.BareReferenceInSessionSchema {
		return
	}
	for i := range database.Constraints {
		constraint := &database.Constraints[i]
		owner, ownerOK := tableref.Parse(constraint.Table)
		reference, referenceOK := tableref.Parse(constraint.ForeignTable)
		if !ownerOK || !referenceOK || !owner.Qualified || reference.Qualified {
			continue
		}
		constraint.ForeignTable = schemamodel.QualifyTableName(owner.Schema, reference.Name)
	}
}

// takeNotValidAllowances hands the document's directives to the collector ctx
// carries, for its loader to apply once its sources are merged, or applies them
// to the document itself when there is no collector.
func takeNotValidAllowances(ctx context.Context, database *schemamodel.Database, allowances []notValidAllowance) error {
	if collector := notValidAllowancesFrom(ctx); collector != nil {
		collector.add(allowances)
		return nil
	}
	return applyNotValidAllowances(database, allowances)
}

// refuseFeatureCoverageHeader refuses a document whose header carries an HCL
// feature coverage account: SQL sources have their own declaration
// vocabulary, and ignoring a captured HCL account would replace its explicit
// claims with that vocabulary.
func refuseFeatureCoverageHeader(data []byte) error {
	for body := range schemacoverage.HeaderComments(string(data)) {
		if strings.HasPrefix(body, schemaext.CoverageHeaderMarker) {
			return fmt.Errorf("%w: SQL schema sources cannot decode a feature coverage header; read the HCL source instead", ptaherr.ErrUnsupportedFeature)
		}
	}
	return nil
}

// convert parses data in the shared grammar, with the owners' syntax, and
// converts its statements onto document, a fresh one for a file read alone.
func convert(
	ctx context.Context, data []byte, dialect string, document *Document, opts Options,
) (schemamodel.Database, *ast.StatementList, error) {
	owners, relations := opts.Owners, opts.Relations
	if document == nil {
		document = NewDocument(nil)
	}
	options := []parser.Option{
		parser.WithDialect(dialect), parser.WithSQL(owners), parser.WithNameFolding(opts.NameFolding), parser.WithOneDatabase(),
	}
	if document.base != nil {
		options = append(options, parser.WithDeclared(document.base.FeatureObjects))
	}
	source := string(data)
	parsed := parser.NewParser(source, options...)
	if document.base != nil {
		declareEarlierRelations(parsed, document.base)
	}
	statements, err := parsed.ParseContext(ctx)
	if err != nil {
		return schemamodel.Database{}, nil, err
	}
	renames, err := readRenames(source, dialect, opts.Source, parsed, statements)
	if err != nil {
		return schemamodel.Database{}, nil, err
	}
	if err := refuseTemporaryObjects(statements, parsed, dialect); err != nil {
		return schemamodel.Database{}, nil, locatedRefusal(parsed, err)
	}
	if err := refuseSelectInto(parsed, dialect); err != nil {
		return schemamodel.Database{}, nil, locatedRefusal(parsed, err)
	}
	if err := takeEngineTypeNames(statements, parsed, dialect, opts.TypeNames); err != nil {
		return schemamodel.Database{}, nil, locatedRefusal(parsed, err)
	}
	document.checkCrossFile = opts.CheckCrossFileDeclarations && document.base != nil
	document.deferReferences = opts.DeferReferences && document.base != nil
	redeclared, err := document.followStoredNames(statements, dialect, opts.NameFolding, opts.StoredNames)
	if err != nil {
		return schemamodel.Database{}, nil, err
	}
	document.redeclared = opts.Redeclared
	document.renames = renames
	database, err := convertStatements(ctx, statements, parsed, dialect, document, owners, relations)
	document.redeclared, document.renames = nil, nil
	if err != nil {
		return schemamodel.Database{}, nil, locatedRefusal(parsed, err)
	}
	if redeclared != nil {
		return schemamodel.Database{}, nil, redeclared
	}
	return database, statements, nil
}

// positionedRefusal is a refusal of what a statement declares, raised once the
// parse is over, with where that statement begins. The model carries no
// positions, so the statement is the most precise place it can name; [convert]
// turns it into a line and column.
type positionedRefusal struct {
	start int
	err   error
}

func (r *positionedRefusal) Error() string { return r.err.Error() }

// locatedRefusal gives err the line and column of the statement a
// [positionedRefusal] names, and returns any other error as it is.
func locatedRefusal(parsed *parser.Parser, err error) error {
	if refused, ok := errors.AsType[*positionedRefusal](err); ok {
		return parsed.Locate(ptaherr.At(refused.start, refused.err))
	}
	return err
}

func (r *positionedRefusal) Unwrap() error { return r.err }

// atStatement gives err the start of stmt, unless err already names a position
// or the parse recorded none for stmt.
func (d *Document) atStatement(stmt ast.Node, err error) error {
	if _, positioned := errors.AsType[*ptaherr.ParseError](err); positioned || d == nil || d.notes == nil {
		return err
	}
	start, found := d.notes.StatementStart(stmt)
	if !found {
		return err
	}
	return &positionedRefusal{start: start, err: err}
}

// convertStatements converts statements onto document. notes is what their
// parse found that no node carries, and nil for statements an owner's grammar
// parsed.
func convertStatements(
	ctx context.Context, statements *ast.StatementList, notes parseNotes, dialect string, document *Document,
	owners sqlext.Set, relations featureselect.RelationRuntime,
) (schemamodel.Database, error) {
	document.notes, document.relations, document.statements = notes, relations, owners.Statements(ownerTarget(dialect))
	defer func() { document.notes, document.relations, document.statements = nil, nil, sqlext.StatementFacts{} }()
	document.comments = make(map[objectidentity.Key]string)
	defer func() { document.comments = nil }()
	database, err := toDatabase(ctx, statements, dialect, document)
	if err != nil {
		return schemamodel.Database{}, err
	}
	if err := document.settleAttachedPartitions(&database); err != nil {
		return schemamodel.Database{}, err
	}
	if !document.deferReferences {
		if err := resolveReferencedColumns(declaringDatabases(&database, document.base), dialect); err != nil {
			return schemamodel.Database{}, err
		}
	}
	document.foldColumnSequences(&database, dialect)
	if err := document.resolveSequenceGrants(&database, dialect); err != nil {
		return schemamodel.Database{}, err
	}
	if err := document.applyOwnedComments(ctx, &database, dialect, owners); err != nil {
		return schemamodel.Database{}, err
	}
	return database, nil
}

// describe adds to database what data's `ptah:not-described` header says it
// leaves undescribed, and the claims a document of the dialect makes: the
// dialect's own SQL and the owners of the dialect, each handed the header
// entries it reads as limits on its claim.
func describe(database *schemamodel.Database, data []byte, dialect string, opts Options) error {
	target := ownerTarget(dialect)
	var owned []schemacoverage.Object
	extension := func(object schemacoverage.Object) (bool, error) {
		if opts.Owners.ReadsHeader(target, object.Kind) {
			owned = append(owned, object)
			return true, nil
		}
		return false, nil
	}
	header, err := schemacoverage.DecodeHeader(string(data), opts.Vocabulary, extension)
	if err != nil {
		return err
	}
	database.NotDescribed = database.NotDescribed.Merge(header)
	// What a document of the dialect states about an owner's models is the
	// owner's claim, such as a ClickHouse materialized view's refresh
	// schedule, which its CREATE statement states, the YDB objects a YQL
	// document declares except those its header leaves unmanaged, the
	// virtual tables a SQLite document declares unless its header declines
	// them, or the block size of a MySQL index. The owners' claims combine,
	// since one document can carry the models of several owners.
	claim, claimed, err := opts.Owners.Coverage(target, sqlext.CoverageRequest{Limits: owned, Declared: database.FeatureObjects})
	if err != nil || !claimed {
		return err
	}
	database.FeatureCoverage = claim
	return nil
}

// Each file has a fresh parser. Search path lookup and ALTER TABLE ... OWNER
// TO still need the relations declared by the rest of the document.
func declareEarlierRelations(parsed *parser.Parser, base *schemamodel.Database) {
	for _, table := range base.Tables {
		parsed.DeclareRelation(table.Schema, table.Name, descriptor.OwnerKindTable)
	}
	for _, sequence := range base.Sequences {
		parsed.DeclareRelation(sequence.Schema, sequence.Name, descriptor.OwnerKindSequence)
	}
	declare := func(qualified, kind string) {
		if ref, ok := tableref.Parse(qualified); ok {
			parsed.DeclareRelation(ref.Schema, ref.Name, kind)
		}
	}
	for _, view := range base.Views {
		declare(view.Name, descriptor.OwnerKindView)
	}
	for _, view := range base.MaterializedViews {
		declare(view.Name, descriptor.OwnerKindMaterializedView)
	}
}
