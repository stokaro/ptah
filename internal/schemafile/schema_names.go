package schemafile

import (
	"os"
	"path/filepath"
	"strings"

	"ptah.run/internal/atlashcl"
)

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
