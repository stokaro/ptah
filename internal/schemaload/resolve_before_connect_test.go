package schemaload_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemasource"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/schemaload"
)

// TestResolveBeforeConnect_LeavesWhatNeedsADialect pins the boundary of what is
// resolved before a target exists.
//
// An artifact carries the model already, so nothing about resolving it depends
// on the database. Everything else is read against the target's dialect, and a
// source resolved early would be read against no dialect at all.
func TestResolveBeforeConnect_LeavesWhatNeedsADialect(t *testing.T) {
	tests := []struct {
		name string
		opts schemaload.Options
	}{
		{name: "no source at all", opts: schemaload.Options{}},
		{name: "a Go root", opts: schemaload.Options{Owners: builtintest.Runtime(), RootDirs: []string{"./entities"}}},
		{name: "a schema file", opts: schemaload.Options{Owners: builtintest.Runtime(), SchemaFiles: []string{"schema.sql"}}},
		{
			name: "a command",
			opts: schemaload.Options{Owners: builtintest.Runtime(), Commands: []schemasource.Command{{Args: []string{"cat", "schema.sql"}}}},
		},
		{
			// Two sources merge into one composite schema, and merging is read
			// against the dialect like any other source.
			name: "an artifact beside a file",
			opts: schemaload.Options{Owners: builtintest.Runtime(), SchemaFiles: []string{"oci://example.test/schema:v1", "extra.sql"}},
		},
		{
			name: "an artifact beside a Go root",
			opts: schemaload.Options{
				Owners:      builtintest.Runtime(),
				RootDirs:    []string{"./entities"},
				SchemaFiles: []string{"oci://example.test/schema:v1"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result, isArtifact, err := schemaload.ResolveBeforeConnect(context.Background(), tt.opts)

			c.Assert(err, qt.IsNil)
			c.Assert(isArtifact, qt.IsFalse)
			c.Assert(result, qt.IsNil)
		})
	}
}

// TestResolveBeforeConnect_ResolvesOneArtifactInAnyStore pins the artifact
// recognition: a single reference is resolved before a target exists whether
// it names a registry or a bucket. Each store here is a stopped address, so a
// reference recognized as an artifact reports its pull, and one read as a
// path would be left for after the connection with no error at all.
func TestResolveBeforeConnect_ResolvesOneArtifactInAnyStore(t *testing.T) {
	tests := []struct {
		name      string
		reference string
		wantErr   string
	}{
		{
			name:      "a registry",
			reference: "oci://127.0.0.1:1/acme/schema:v1",
			wantErr:   `resolve schema artifact: .*127\.0\.0\.1:1.*`,
		},
		{
			name:      "an S3 bucket",
			reference: "s3://bucket/acme/schema:v1?region=us-east-1&endpoint=http%3A%2F%2F127.0.0.1%3A1&use_path_style=true",
			wantErr:   `resolve schema artifact: .*127\.0\.0\.1:1.*`,
		},
		{
			name:      "a Google Cloud Storage bucket",
			reference: "gs://bucket/acme/schema:v1",
			wantErr:   `resolve schema artifact: .*127\.0\.0\.1:1.*`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			c.Setenv("STORAGE_EMULATOR_HOST", "127.0.0.1:1")
			c.Setenv("AWS_ACCESS_KEY_ID", "ptah")
			c.Setenv("AWS_SECRET_ACCESS_KEY", "ptah-secret")
			c.Setenv("AWS_EC2_METADATA_DISABLED", "true")

			result, isArtifact, err := schemaload.ResolveBeforeConnect(context.Background(), schemaload.Options{
				Owners:      builtintest.Runtime(),
				SchemaFiles: []string{tt.reference},
				PlainHTTP:   true,
			})

			c.Assert(err, qt.ErrorMatches, tt.wantErr)
			c.Assert(isArtifact, qt.IsTrue)
			c.Assert(result, qt.IsNil)
		})
	}
}
