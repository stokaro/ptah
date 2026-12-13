// Package sourcereaders holds the readers of an external schema program's
// output that ptah.run/sourceformats returns, with the one choice that public
// package does not offer: what the column types of a SQL document mean on an
// engine whose renderer maps portable type names. The Atlas-compatible command
// tree reads them in the engine's own types, as it reads a SQL schema file,
// and passes [sqlschema.EngineTypeNames]; ptah.run/sourceformats and the
// native commands keep the portable names.
package sourcereaders

import (
	"context"
	"io"

	"ptah.run/core/coverage"
	"ptah.run/core/hclext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemasource"
	"ptah.run/core/sqlext"
	"ptah.run/core/yamlext"
	"ptah.run/core/yamlschema"
	"ptah.run/internal/atlashcl"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/sqlschema"
)

// Relations says which table a standalone feature object is attached to; an
// engine runtime is one. A SQL document's DROP TABLE removes the objects
// attached to the table, as the server drops them with it.
type Relations interface {
	schemaext.RelationRuntime
	RelationKinds(target string, representation schemaext.Representation) ([]schemaext.Kind, error)
}

// Config is what the readers read with.
type Config struct {
	// YAML selects the feature owners a YAML document may declare.
	YAML yamlext.Set
	// SQL selects the owners whose syntax a SQL document may carry. The zero
	// set is refused; sqlext.None reads the reader's own syntax only.
	SQL sqlext.Set
	// HCL selects the owners whose blocks an HCL document may carry, under
	// the same rule.
	HCL hclext.Set
	// Vocabulary is the coverage kinds an SQL or HCL document's header may
	// name.
	Vocabulary coverage.Vocabulary
	// Relations attaches a SQL document's standalone objects to their tables.
	// With nil relations, a DROP TABLE in a SQL document whose model holds a
	// standalone feature object is refused.
	Relations Relations
	// Notices receives a warning line per name a SQL document writes longer
	// than the identifier limit of a server that cuts it, and per constraint
	// it declares twice, naming Source as what was read. A nil Notices
	// writes to the run's diagnostics stream, and nothing outside a run.
	Notices io.Writer
	Source  string
	// TypeNames is what the column types of a SQL document mean
	// ([sqlschema.Options.TypeNames]). The zero value reads portable names.
	TypeNames sqlschema.TypeNames
}

// New returns the readers config describes.
func New(config Config) schemasource.Formats {
	return readers{config: config}
}

type readers struct {
	config Config
}

// ReadYAML reads a YAML document with the selected owners.
func (r readers) ReadYAML(ctx context.Context, data []byte) (*schemamodel.Database, error) {
	return yamlschema.Parse(ctx, r.config.YAML, data)
}

// ReadSQL reads SQL DDL with an optional dialect hint.
func (r readers) ReadSQL(ctx context.Context, data []byte, dialect string) (*schemamodel.Database, error) {
	// The command deadline includes interpretation by selected owners.
	opts := sqlschema.Options{
		Owners: r.config.SQL, Vocabulary: r.config.Vocabulary, Relations: r.config.Relations,
		Source: r.config.Source, TypeNames: r.config.TypeNames,
	}
	// The writer the caller named, or else the run's diagnostics stream, so
	// a program's output read inside a run is reported like a schema file.
	notices := r.config.Notices
	if notices == nil {
		notices = rundiag.Stream(ctx)
	}
	if notices != nil {
		opts.StoredNames = func(name sqlschema.StoredName) {
			_ = rundiag.Warn(ctx, notices, rundiag.TruncatedNames, sqlschema.StoredNameRecord(r.config.Source, name))
		}
		opts.Redeclared = func(redeclared sqlschema.Redeclaration) {
			_ = rundiag.Warn(ctx, notices, rundiag.RedeclaredConstraints, sqlschema.RedeclarationRecord(r.config.Source, redeclared))
		}
	}
	db, _, err := sqlschema.ReadWith(ctx, data, dialect, nil, opts)
	if err != nil {
		return nil, err
	}
	return &db, nil
}

// ReadHCL reads an Atlas HCL document, naming it filename in a refusal.
func (r readers) ReadHCL(ctx context.Context, data []byte, filename, dialect string) (*schemamodel.Database, error) {
	return atlashcl.ParseWithOptions(ctx, data, filename, atlashcl.Options{CoverageVocabulary: r.config.Vocabulary, HCL: r.config.HCL, Dialect: dialect})
}
