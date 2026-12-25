package schemafile

import (
	"context"
	"os"
	pathpkg "path"
	"path/filepath"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/schemaprep"
)

// runSchema is the schema the HCL documents of a load are read without, and the
// name they give it where that differs; see [Options.UnqualifiedRunSchema].
//
// On an engine whose schemas are databases, or with one namespace, a document's
// only schema is the one database the run reaches whatever it is named, as the
// pinned Atlas community binary reads it. A run narrowed by --schema, or a
// composite part that names its schema, keeps the document's names, and so does
// a run whose selectors name the written schema ([SelectsRenamedSchema]).
func (o Options) runSchema() (schema, written string) {
	if !o.UnqualifiedRunSchema || o.SchemaScope == "" {
		return "", ""
	}
	described, _ := platform.Lookup(o.Dialect)
	if described.Schemas.Selection == descriptor.SchemaSelectionSearchPath ||
		o.KeepSchemaNames || len(o.RequestedSchemas) > 0 {
		return o.SchemaScope, ""
	}
	if names := o.SchemaNames.Distinct(); len(names) == 1 && names[0] != o.SchemaScope {
		return o.SchemaScope, names[0]
	}
	return o.SchemaScope, ""
}

// SelectsRenamedSchema reports whether a load of one of sources under opts
// reads the schema its HCL documents declare as SchemaScope under another name,
// see [Options.UnqualifiedRunSchema], while one of selectors names an object by
// the written name, as `--exclude public.audit` does on SQLite. Read under the
// run's name, that selector matches nothing, and the object it was written to
// leave out is planned.
func SelectsRenamedSchema(sources []Source, opts Options, selectors []string) bool {
	opts.UnqualifiedRunSchema = true
	// Source by source, as the parts of a composite schema are loaded.
	return slices.ContainsFunc(sources, func(source Source) bool {
		one := opts
		one.SchemaNames = DeclaredSchemaNames([]Source{source}, opts)
		_, written := one.runSchema()
		return written != "" && slices.ContainsFunc(selectors, func(selector string) bool {
			return namesSchema(selector, written, opts.SchemaScope)
		})
	})
}

// namesSchema reports whether one of the comma-separated patterns of selector
// reaches the schema written and not the schema scope with its leading segment,
// as `public.audit` and `public[type=schema]` do. A pattern of one segment
// names an object, and `*.audit` reaches either schema.
func namesSchema(selector, written, scope string) bool {
	reaches := func(glob, schema string) bool {
		matched, err := pathpkg.Match(strings.ToLower(glob), strings.ToLower(schema))
		return err == nil && matched
	}
	for pattern := range strings.SplitSeq(selector, ",") {
		leading, _, qualified := strings.Cut(strings.TrimSpace(pattern), ".")
		leading, typed, _ := strings.Cut(leading, "[type=")
		if (qualified || typed == "schema]") && reaches(leading, written) && !reaches(leading, scope) {
			return true
		}
	}
	return false
}

// QualifiesInOtherFormat reports whether, among sources that hold HCL
// documents beside others, one of another format writes a schema on a name, or
// cannot be read on its own, which loading the sources reports.
func QualifiesInOtherFormat(ctx context.Context, sources []Source, opts Options) bool {
	others := slices.DeleteFunc(slices.Clone(sources), func(source Source) bool {
		return len(hclDocuments(source.URL)) > 0
	})
	// Without HCL documents there is no name to read differently.
	if len(others) == 0 || len(others) == len(sources) {
		return false
	}
	// A load that only answers this question refuses no schema and writes no
	// diagnostic; the load of the sources does both.
	opts.UnqualifiedRunSchema, opts.collect = false, nil
	opts.SchemaScope, opts.RequestedSchemas = "", nil
	opts.ReportIgnored, opts.Notices = nil, nil
	db, err := LoadSources(ctx, others, opts)
	return err != nil || schemaprep.Qualifies(db)
}

// DeclaredSchemaNames reads the names the `schema` blocks of the HCL documents
// among sources give their labels, so that a reference in one document reaches
// a block another declares: `schema.tenant` in one file, and `schema "tenant"
// { name = var.tenant }` in the next. A directory source adds its HCL files.
//
// It reads each document with that source's variables, and reports only what it
// can read: a source that cannot be read adds nothing, and loading it reports
// why.
func DeclaredSchemaNames(sources []Source, opts Options) atlashcl.SchemaNames {
	names := make(atlashcl.SchemaNames)
	for _, source := range sources {
		applied := source.apply(opts)
		for _, path := range hclDocuments(source.URL) {
			data, err := os.ReadFile(path)
			if err != nil {
				continue
			}
			declared := atlashcl.DeclaredSchemaNames(data, path, atlashcl.Options{
				Vars:      applied.Vars,
				VarValues: applied.VarValues,
				HCL:       applied.HCL,
			})
			for label, candidates := range declared {
				for _, name := range candidates {
					names.Add(label, name)
				}
			}
		}
	}
	return names
}

// hclDocuments is the HCL files a local source names: the file itself, or those
// of a schema directory.
func hclDocuments(rawURL string) []string {
	path, err := LocalFilePath(rawURL)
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
	listing, err := listSchemaDir(resolved)
	if err != nil {
		return nil
	}
	documents := make([]string, 0, len(listing.hcl))
	for _, name := range listing.hcl {
		documents = append(documents, filepath.Join(resolved, name))
	}
	return documents
}
