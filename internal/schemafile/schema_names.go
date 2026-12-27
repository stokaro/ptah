package schemafile

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"github.com/zclconf/go-cty/cty"

	"ptah.run/internal/atlashcl"
)

// ShareSchemaNames returns a copy of sources in which each source holds the
// names it may use of the `schema` blocks the others declare. A table of one
// file may name a schema block of another file:
//
//	# schema.hcl
//	schema "tenant" { name = "acme" }
//	# users.hcl
//	table "users" { schema = schema.tenant }
//
// Each file is parsed on its own, and a file whose parse does not know the
// block reads the label as the name of the schema. The desired state then holds
// tenant.users, and an apply drops acme.users with its rows. This function is
// the one place that reads the names across sources, for every route that takes
// several: [LoadSources] calls it, and a command that loads the sources one at a
// time calls it before the first [LoadSource]. A source that holds names
// already keeps them.
//
// Sources read with the same variables are one document, as the files of one
// directory are: a label they give two names is refused. A source with its own
// variables, or one that is its own document, may give a label another name, and
// uses its own. Of a label it does not declare it takes the name the others
// give, and a reference to a label they give two names is refused.
func ShareSchemaNames(ctx context.Context, sources []Source, opts Options) ([]Source, error) {
	named := make([]Source, len(sources))
	copy(named, sources)
	documents, err := readSchemaDocuments(ctx, named, opts)
	if err != nil {
		return nil, err
	}
	for i, document := range documents {
		names := document.names.Clone()
		for j, other := range documents {
			if i != j {
				names.Borrow(other.names)
			}
		}
		for _, source := range document.sources {
			named[source].schemaNames = &names
		}
	}
	return named, nil
}

// schemaDocument is the sources of a run that are read as one document.
type schemaDocument struct {
	// sources are their positions in the run.
	sources []int
	files   []string
	names   atlashcl.SchemaNames
}

// readSchemaDocuments groups the sources that hold no names yet into documents
// and reads the names each document declares.
func readSchemaDocuments(ctx context.Context, sources []Source, opts Options) ([]schemaDocument, error) {
	var documents []schemaDocument
	files := 0
	for i, source := range sources {
		if source.schemaNames != nil {
			continue
		}
		at := documentOf(source, documents, sources)
		if at == len(documents) {
			documents = append(documents, schemaDocument{})
		}
		read := source.hclFiles()
		files += len(read)
		documents[at].sources = append(documents[at].sources, i)
		documents[at].files = append(documents[at].files, read...)
	}
	if files < 2 {
		// The parse of one file reads its own names.
		return documents, nil
	}
	for i := range documents {
		scoped := sources[documents[i].sources[0]].apply(opts)
		names, err := readSchemaNames(ctx, documents[i].files, scoped)
		if err != nil {
			return nil, err
		}
		documents[i].names = names
	}
	return documents, nil
}

// documentOf is the position in documents of the document source belongs to,
// or the next free one.
func documentOf(source Source, documents []schemaDocument, sources []Source) int {
	for i, document := range documents {
		first := sources[document.sources[0]]
		if !source.OwnDocument && !first.OwnDocument && source.VarsScoped == first.VarsScoped &&
			(!source.VarsScoped || maps.Equal(source.VarValues, first.VarValues)) &&
			maps.EqualFunc(source.ProjectVars, first.ProjectVars, cty.Value.RawEquals) {
			return i
		}
	}
	return len(documents)
}

// readSchemaNames reads the names the `schema` blocks of files declare.
func readSchemaNames(ctx context.Context, files []string, opts Options) (atlashcl.SchemaNames, error) {
	var names atlashcl.SchemaNames
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			// The load reads the file again and reports why it cannot.
			continue
		}
		read, err := atlashcl.ReadSchemaNames(ctx, data, file, atlashcl.Options{
			Vars: opts.Vars, VarValues: opts.VarValues, ProjectVars: opts.ProjectVars,
		})
		if err != nil {
			// So does a file whose variables or schema blocks do not read: its
			// own parse evaluates them first and refuses the file.
			continue
		}
		if err := names.Merge(read); err != nil {
			return atlashcl.SchemaNames{}, err
		}
	}
	return names, nil
}

// hclFiles is the HCL files the load reads from the source: the file it names,
// or the files of the directory it names. A source the load refuses gives none,
// and the load says why.
func (s Source) hclFiles() []string {
	path, err := s.localPath()
	if err != nil {
		return nil
	}
	resolved, isDir, err := statSchemaPath(path)
	if err != nil {
		return nil
	}
	if !isDir {
		if strings.EqualFold(filepath.Ext(resolved), dirHCLExtension) {
			return []string{resolved}
		}
		return nil
	}
	names, format, err := schemaDirFiles(resolved)
	if err != nil || format != schemaDirFormatHCL {
		return nil
	}
	files := make([]string, 0, len(names))
	for _, file := range names {
		files = append(files, file.path)
	}
	return files
}
