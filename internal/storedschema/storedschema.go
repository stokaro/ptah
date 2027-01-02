// Package storedschema keeps the schema that each version of a migration
// directory produces, in a file that `ptah migrations push --store-schemas`
// publishes with the directory. A drift check compares a database with the
// stored schema of its applied history and replays nothing.
//
// A stored schema stands for a replay, so every condition of a replay is in the
// file: the migrations by their SQL ([migrator.AppliedHistory.Fingerprint]), the
// capabilities and the name rules of the server, and the schemas the read
// covered. The build of Ptah is a condition too. Another build can read more of
// a database than the one that stored the schema, and an attribute that only
// one side holds is not compared. Where a condition does not hold, [File.Find]
// says which, and the check needs a shadow database.
package storedschema

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/klauspost/compress/zstd"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/buildinfo"
	"ptah.run/internal/offlinenames"
	"ptah.run/internal/schemaselection"
	"ptah.run/migration/migrator"
	"ptah.run/migration/shadow"
)

const (
	// FileName is the name of the file in a migration artifact. No migration
	// directory can hold a file of its own under it.
	FileName = "ptah-schemas.json.zst"
	// MediaType identifies the layer of the file.
	MediaType = "application/vnd.stokaro.ptah.migration.schemas.v1+json.zst"

	formatVersion = 1

	// windowBytes is how far back the compression finds a repetition. The
	// schemas of neighboring versions differ little, and each is a few
	// megabytes at most.
	windowBytes = 32 << 20
	// maxBytes bounds what a file may expand to.
	maxBytes = 4 << 30
)

// origin is the first record of a file: where its schemas were read.
type origin struct {
	Format int                `json:"format"`
	Build  string             `json:"build"`
	Scope  Scope              `json:"scope"`
	Server catalog.ServerInfo `json:"server"`
}

// key is the record before each schema.
type key struct {
	// Version is the label of the last applied migration, for a reader of the
	// file. Fingerprint identifies the history.
	Version     string `json:"version,omitempty"`
	Fingerprint string `json:"fingerprint"`
}

// Scope is what a read of a database covers.
type Scope struct {
	// Schemas are the schemas the caller named, sorted.
	Schemas []string `json:"schemas,omitempty"`
	// Realm reports a read of every schema, for a URL that selects none.
	Realm bool `json:"realm,omitempty"`
	// Selected is the one schema the URL selects, where a schema is not a
	// database.
	Selected string `json:"selected,omitempty"`
}

// ScopeOf is the scope of a read through info that names the schemas requested.
func ScopeOf(info catalog.ServerInfo, requested []string) Scope {
	if names := schemaselection.UniqueNames(requested); len(names) > 0 {
		slices.Sort(names)
		return Scope{Schemas: names}
	}
	if schemaselection.Realm(info.Dialect, info.URL, info.Schema) {
		return Scope{Realm: true}
	}
	if described, _ := platform.Lookup(info.Dialect); described.SchemaIsDatabase {
		return Scope{}
	}
	return Scope{Selected: info.Schema}
}

func (s Scope) equal(other Scope) bool {
	return slices.Equal(s.Schemas, other.Schemas) && s.Realm == other.Realm && s.Selected == other.Selected
}

func (s Scope) String() string {
	switch {
	case s.Realm:
		return "every schema"
	case len(s.Schemas) > 0:
		return "the schemas " + strings.Join(s.Schemas, ", ")
	case s.Selected != "":
		return "the schema " + s.Selected
	}
	return "the schema of the connection"
}

// describe names a provider and its executable, which tells two builds of one
// version apart.
func describe(provider catalog.ProviderIdentity) string {
	if provider.IsZero() {
		return "no provider"
	}
	return fmt.Sprintf("provider %s %s (sha256 %.12s)", provider.ID, provider.Version, provider.ArtifactSHA256)
}

func build() string {
	info := buildinfo.Resolve()
	return info.Version + " (" + info.Commit + ")"
}

// Writer writes one file.
type Writer struct {
	registry   schemaext.Registry
	requested  []string
	content    bytes.Buffer
	compressed *zstd.Encoder
	records    *json.Encoder
	written    map[string]bool
}

// NewWriter returns a writer of the schemas a replay reads with the schemas
// requested named. registry holds the codecs of the feature data.
func NewWriter(registry schemaext.Registry, requested []string) (*Writer, error) {
	w := &Writer{registry: registry, requested: requested, written: make(map[string]bool)}
	compressed, err := zstd.NewWriter(&w.content, zstd.WithWindowSize(windowBytes), zstd.WithEncoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	w.compressed, w.records = compressed, json.NewEncoder(compressed)
	return w, nil
}

// Add stores what history produced. A history that is there already is left
// out. It refuses a server whose name rules only its catalog knows, such as SQL
// Server under a collation: nothing in a file can tell whether another server
// reads two names as one.
func (w *Writer) Add(ctx context.Context, history migrator.AppliedHistory, produced shadow.ReplayedSchema) error {
	if len(w.written) == 0 {
		if offlinenames.Unanswered(identifier.ForDialect(produced.Server.Dialect)) {
			return fmt.Errorf("schemas cannot be stored for %s: its catalog decides which names are equal, "+
				"so a drift check has to ask a shadow database", produced.Server.Dialect)
		}
		server := produced.Server
		server.URL, server.RedactedURL = "", ""
		if err := w.records.Encode(origin{
			Format: formatVersion, Build: build(), Scope: ScopeOf(produced.Server, w.requested), Server: server,
		}); err != nil {
			return err
		}
	}
	fingerprint, err := history.Fingerprint()
	if err != nil || w.written[fingerprint] {
		return err
	}
	encoded, err := encodeDatabase(ctx, w.registry, produced.Schema)
	if err != nil {
		return err
	}
	record := key{Fingerprint: fingerprint}
	if keys := history.VersionKeys(); len(keys) > 0 {
		record.Version = keys[len(keys)-1]
	}
	w.written[fingerprint] = true
	return errors.Join(w.records.Encode(record), w.records.Encode(encoded))
}

// Finish returns the content of the file.
func (w *Writer) Finish() ([]byte, error) {
	if err := w.compressed.Close(); err != nil {
		return nil, err
	}
	return w.content.Bytes(), nil
}

// Stored is the stored schema of one applied history.
type Stored struct {
	// Fingerprint identifies the history.
	Fingerprint string
	Schema      shadow.ReplayedSchema
}

// MismatchError says why a file holds no schema that stands for a replay.
type MismatchError struct{ Reason string }

func (e *MismatchError) Error() string { return e.Reason }

// Find returns the schema that content stores for history, or a
// [*MismatchError]. target is the database the schema is compared with, and
// requested are the schemas the comparison names.
func Find(
	ctx context.Context, content []byte, registry schemaext.Registry,
	history migrator.AppliedHistory, target catalog.ServerInfo, requested []string,
) (*Stored, error) {
	fingerprint, err := history.Fingerprint()
	if err != nil {
		return nil, err
	}
	decompressed, err := zstd.NewReader(bytes.NewReader(content), zstd.WithDecoderMaxWindow(windowBytes), zstd.WithDecoderConcurrency(1))
	if err != nil {
		return nil, fmt.Errorf("read the stored schemas: %w", err)
	}
	defer decompressed.Close()
	records := json.NewDecoder(io.LimitReader(decompressed, maxBytes))
	var from origin
	if err := records.Decode(&from); err != nil {
		return nil, fmt.Errorf("read the stored schemas: %w", err)
	}
	if err := from.standsFor(target, ScopeOf(target, requested)); err != nil {
		return nil, err
	}
	for {
		var found key
		var encoded json.RawMessage
		if err := records.Decode(&found); errors.Is(err, io.EOF) {
			return nil, &MismatchError{Reason: "the migration directory stores no schema for the migrations this database applied"}
		} else if err != nil {
			return nil, fmt.Errorf("read the stored schemas: %w", err)
		}
		if err := records.Decode(&encoded); err != nil {
			return nil, fmt.Errorf("read the stored schemas: %w", err)
		}
		if found.Fingerprint != fingerprint {
			continue
		}
		schema, err := decodeDatabase(ctx, registry, encoded)
		if err != nil {
			return nil, fmt.Errorf("read the stored schema of version %s: %w", found.Version, err)
		}
		return &Stored{Fingerprint: fingerprint, Schema: shadow.ReplayedSchema{Server: from.Server, Schema: schema}}, nil
	}
}

// standsFor refuses an origin whose schemas are not what a replay on a shadow
// database of target would give this build.
func (o origin) standsFor(target catalog.ServerInfo, scope Scope) error {
	switch {
	case o.Format != formatVersion:
		return &MismatchError{Reason: fmt.Sprintf("its stored schemas have format %d, and this build reads format %d", o.Format, formatVersion)}
	case o.Build != build():
		return &MismatchError{Reason: fmt.Sprintf("its stored schemas were written by Ptah %s, and this is Ptah %s", o.Build, build())}
	case !o.Scope.equal(scope):
		return &MismatchError{Reason: fmt.Sprintf("its stored schemas cover %s, and this check compares %s", o.Scope, scope)}
	}
	// The schema holds what the provider read, which another version or another
	// build of it can read otherwise.
	if read, checks := o.Server.Provider, target.Provider; read != checks {
		return &MismatchError{Reason: fmt.Sprintf("its stored schemas were read through %s, and this check uses %s", describe(read), describe(checks))}
	}
	if err := shadow.SameServerRules(target, o.Server); err != nil {
		return &MismatchError{Reason: fmt.Sprintf("its stored schemas are from another server: %v", err)}
	}
	return nil
}
