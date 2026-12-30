// Package schemastate reads schema states from open databases. Source URL
// resolution and remote artifact loading belong to the caller.
package schemastate

// Kind classifies one desired-state source URL. The values read naturally in
// error messages ("%q is a %s").
type Kind string

const (
	// KindLocalFile is a local schema file (.hcl, .yaml, .yml, or .sql) given
	// as a plain path or file:// URL.
	KindLocalFile Kind = "local schema file"
	// KindDatabase is a directly connectable database URL whose live schema is
	// introspected as the desired state.
	KindDatabase Kind = "database URL"
	// KindMigrationDir is a local migration directory (marked by atlas.sum)
	// that is replayed on a dev database to produce the desired state.
	KindMigrationDir Kind = "migration directory"
	// KindEnv is an env://<attribute> reference into the evaluated atlas.hcl
	// environment. ClassifySet expands it, so resolved sets never carry it.
	KindEnv Kind = "env reference"
	// KindRemoteSchema is an atlas.hcl `data "remote_schema"` block whose
	// artifact lives in an ordinary OCI registry. The schema is pulled and read
	// as the desired state, which is what lets one be distributed without a
	// hosted service (stokaro/ptah#1210).
	KindRemoteSchema Kind = "remote schema artifact"
	// KindExternalSchema is an atlas.hcl data.external_schema program whose
	// standard output is the desired state. It only ever appears through env
	// expansion of a selected env whose desired-state source is a declared
	// external schema data source.
	KindExternalSchema Kind = "external schema program"
	// KindCompositeSchema is an atlas.hcl `data "composite_schema"` block: an
	// ordered list of parts, each a desired state of its own, merged into one.
	// Like the external-schema kind it only appears through env expansion of
	// a selected env whose desired-state source names the block.
	KindCompositeSchema Kind = "composite schema"
)
