package atlasschema

import "ptah.run/internal/schemacompare"

// Source resolution and comparison use the same policy and selection values.
type DiffPolicy = schemacompare.DiffPolicy
type Inclusion = schemacompare.Inclusion
type LiveSelection = schemacompare.LiveSelection
type DiffSetting = schemacompare.DiffSetting
type DiffSettings = schemacompare.DiffSettings
type DialectDiffPolicy = schemacompare.DialectDiffPolicy
type OneDatabaseBesideDocumentError = schemacompare.OneDatabaseBesideDocumentError
type ServerScopeMismatchError = schemacompare.ServerScopeMismatchError
