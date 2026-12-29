package embedspec_test

import (
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/embedcatchup"
	"ptah.run/internal/embedgen"
	"ptah.run/internal/embedprovider"
	"ptah.run/internal/embedspec"
)

// complete is a specification file with every field an operator would write.
const complete = `
version: 1
name: articles v2
description: the second generation over the article corpus
source:
  schema: public
  table: articles
  filter: '"published"'
  key_fields: [id]
  input_fields: [title, body]
  version_strategy: updated_at
  version_field: updated_at
  mutable: true
preprocessing:
  separator: "\n"
  prefix: "search_document: "
  null_policy: empty
  empty_policy: skip
  unicode_normalization: nfc
  collapse_whitespace: true
  max_input_bytes: 8000
  truncate: bytes
model:
  provider: openai-compatible
  endpoint_class: local
  endpoint: http://localhost:11434/v1
  identifier: nomic-embed-text
  revision: "1.5"
  requested_dimension: 768
  reported_dimension: 768
  normalization: none
  pooling: mean
  credential: env:PTAH_EMBED_TOKEN
target:
  schema: public
  table: articles
  column: embedding_v2
  representation: vector
  metric: cosine
  index_method: hnsw
  index_options:
    m: "16"
consistency:
  mode: outbox
policy:
  require_exact_approval: true
  require_consistency_mode: true
  max_plan_age: 30m
  min_source_rows: 48000
`

// TestParse_ReadsACompleteSpecification is the control.
func TestParse_ReadsACompleteSpecification(t *testing.T) {
	c := qt.New(t)

	loaded, err := embedspec.Parse([]byte(complete), "spec.yaml")

	c.Assert(err, qt.IsNil)
	c.Assert(loaded.Spec.Source.Table, qt.Equals, "articles")
	c.Assert(loaded.Spec.Source.InputFields, qt.DeepEquals, []string{"title", "body"})
	c.Assert(loaded.Spec.Preprocessing.NullPolicy, qt.Equals, embedgen.NullAsEmpty)
	c.Assert(loaded.Spec.Preprocessing.UnicodeNormalization, qt.Equals, embedgen.UnicodeNFC)
	c.Assert(loaded.Spec.Model.ReportedDimension, qt.Equals, 768)
	c.Assert(loaded.Spec.Target.Metric, qt.Equals, embedgen.MetricCosine)
	c.Assert(loaded.Spec.Target.IndexOptions, qt.DeepEquals, map[string]string{"m": "16"})
	c.Assert(loaded.Mode, qt.Equals, embedcatchup.ModeOutbox)
	c.Assert(loaded.Source.Mutable, qt.IsTrue)
	c.Assert(loaded.Policy.MaxPlanAge, qt.Equals, 30*time.Minute)
	c.Assert(loaded.Policy.MinSourceRows, qt.Equals, 48000)
	c.Assert(loaded.Credential, qt.Equals, "env:PTAH_EMBED_TOKEN")
	c.Assert(loaded.Spec.Identity().Digest, qt.Not(qt.Equals), "")
}

// TestParse_RefusesAFieldItDoesNotKnow is why unknown fields are an error.
//
// `input_field` for `input_fields` produces a valid specification for a
// different generation, and the operator's evidence that it worked is that it
// ran.
func TestParse_RefusesAFieldItDoesNotKnow(t *testing.T) {
	c := qt.New(t)
	document := `
version: 1
source:
  table: articles
  key_fields: [id]
  input_field: [title]
  mutable: false
`

	_, err := embedspec.Parse([]byte(document), "spec.yaml")

	c.Assert(err, qt.ErrorMatches, `(?s)parse spec.yaml: .*field input_field not found.*`)
}

// TestParse_RefusesAnUnstatedMutability is the field with no safe default.
//
// A live table planned as a frozen one skips every change made while the
// backfill runs, and the plan says nothing about it because nothing asked.
func TestParse_RefusesAnUnstatedMutability(t *testing.T) {
	c := qt.New(t)
	document := `
version: 1
source:
  table: articles
  key_fields: [id]
  input_fields: [title]
`

	_, err := embedspec.Parse([]byte(document), "spec.yaml")

	c.Assert(err, qt.ErrorMatches,
		`spec.yaml does not say whether the source is mutable; a live table planned as a frozen `+
			`one skips every change made while the backfill runs`)
}

// TestParse_RefusesAnEnumeratedValueThisBuildDoesNotAct walks the policies.
//
// A value passed through would become part of a content address over a word
// nothing reads, and the first sign would be vectors that do not match what the
// file describes.
func TestParse_RefusesAnEnumeratedValueThisBuildDoesNotAct(t *testing.T) {
	tests := []struct {
		name     string
		document string
		want     string
	}{
		{
			name:     "updated_at without a version field",
			document: strings.Replace(complete, "  version_field: updated_at\n", "", 1),
			want:     `.*source.version_field.*`,
		}, {
			name:     "monotonic without a version field",
			document: strings.Replace(complete, "  version_strategy: updated_at\n  version_field: updated_at", "  version_strategy: monotonic", 1),
			want:     `.*source.version_field.*`,
		}, {
			name:     "outbox sequence cannot order writes",
			document: strings.Replace(complete, "  version_strategy: updated_at\n  version_field: updated_at", "  version_strategy: outbox_sequence", 1),
			want:     `.*source.version_strategy.*outbox_sequence.*`,
		}, {
			name: "a null policy", document: withField("null_policy: interpolate"),
			want: `spec.yaml: preprocessing.null_policy "interpolate" is not one this build acts ` +
				`on; it has empty, skip, refuse`,
		},
		{
			name: "a distance metric", document: withField("metric: manhattan"),
			want: `spec.yaml: target.metric "manhattan" is not one this build acts on; it has ` +
				`cosine, l2, inner_product`,
		},
		{
			name: "a consistency mode", document: withField("mode: debezium"),
			want: `spec.yaml: unknown consistency mode "debezium"; this build has ` +
				`\[immutable outbox\]`,
		},
		{
			name:     "a credential that is a value rather than a reference",
			document: withField("credential: not-a-reference"),
			want: `spec.yaml: model.credential: unsupported credential reference scheme: the value is not ` +
				`env:NAME or file:/path; it is not repeated here, because it can be the credential itself`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := embedspec.Parse([]byte(test.document), "spec.yaml")

			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// A key pasted into the field is refused, and the error, which can reach a job
// log, holds no part of it.
func TestParse_RefusesACredentialWithoutRepeatingIt(t *testing.T) {
	tests := []struct {
		name  string
		value string
		parts []string
		want  string
	}{
		{name: "a key", value: "Zq7KpXk9Lm", parts: []string{"Zq7K", "k9Lm"}, want: `.*the value is not env:NAME or file:/path.*`},
		{name: "reserved characters", value: "Zq7K%x/p@ss k9Lm", parts: []string{"Zq7K", "p@ss", "k9Lm"}, want: `.*the value is not env:NAME or file:/path.*`},
		{name: "a colon", value: "Zq7K:k9Lm", parts: []string{"Zq7K", "k9Lm"}, want: `.*the value is not env:NAME or file:/path.*`},
		{name: "a scheme alone", value: "file:", want: `.*file: names nothing; write env:NAME or file:/path`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			document := replaceOnce(complete, "credential: env:PTAH_EMBED_TOKEN", "credential: '"+test.value+"'")

			_, err := embedspec.Parse([]byte(document), "spec.yaml")

			c.Assert(err, qt.ErrorIs, embedprovider.ErrCredentialScheme)
			c.Assert(err, qt.ErrorMatches, `spec\.yaml: model\.credential: `+test.want)
			for _, part := range test.parts {
				c.Assert(err.Error(), qt.Not(qt.Contains), part)
			}
		})
	}
}

// TestParse_RefusesAFormatVersionItDoesNotRead keeps a file written for a later
// build from being read as one written for this one.
func TestParse_RefusesAFormatVersionItDoesNotRead(t *testing.T) {
	c := qt.New(t)

	_, err := embedspec.Parse([]byte("version: 99\n"), "spec.yaml")

	c.Assert(err, qt.ErrorMatches, `spec.yaml declares format version 99 and this build reads 1`)
}

// TestParse_TheIdentityFollowsTheFile is what makes the whole format load-bearing.
//
// Two files that differ in something the identity is taken over are two
// generations, and two that differ only in a display name are one.
func TestParse_TheIdentityFollowsTheFile(t *testing.T) {
	tests := []struct {
		name string
		edit func(string) string
		same bool
	}{
		{
			name: "a different separator",
			edit: func(s string) string { return replaceOnce(s, `separator: "\n"`, `separator: " "`) },
			same: false,
		},
		{
			name: "a different input field order",
			edit: func(s string) string {
				return replaceOnce(s, "input_fields: [title, body]", "input_fields: [body, title]")
			},
			same: false,
		},
		{
			name: "a different name",
			edit: func(s string) string { return replaceOnce(s, "name: articles v2", "name: whatever") },
			same: true,
		},
		{
			name: "different index options",
			edit: func(s string) string { return replaceOnce(s, `m: "16"`, `m: "64"`) },
			same: true,
		},
	}
	base := mustParse(t)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			edited, err := embedspec.Parse([]byte(test.edit(complete)), "spec.yaml")

			c.Assert(err, qt.IsNil)
			c.Assert(edited.Spec.Identity().Digest == base.Spec.Identity().Digest, qt.Equals, test.same)
		})
	}
}

// mustParse reads the control specification, which every row above is an edit
// of.
//
// It lives here rather than in the test body because a test asserts and does not
// branch, which is the rule scripts/check-test-style.sh enforces.
func mustParse(t *testing.T) embedspec.Loaded {
	t.Helper()
	loaded, err := embedspec.Parse([]byte(complete), "spec.yaml")
	if err != nil {
		t.Fatalf("the control specification does not parse: %v", err)
	}
	return loaded
}

// withField returns the complete document with one line replaced.
//
// #nosec G101 -- the map's values are field names paired with the valid line
// each row replaces, and "credential: env:PTAH_EMBED_TOKEN" is a REFERENCE to
// where a token lives. That is the whole point of the row it belongs to.
func withField(line string) string {
	replacements := map[string]string{
		"null_policy: interpolate":    "null_policy: empty",
		"metric: manhattan":           "metric: cosine",
		"mode: debezium":              "mode: outbox",
		"credential: not-a-reference": "credential: env:PTAH_EMBED_TOKEN",
	}
	return replaceOnce(complete, "  "+replacements[line], "  "+line)
}

// replaceOnce swaps the first occurrence of a fragment.
func replaceOnce(document, from, to string) string {
	index := indexOf(document, from)
	if index < 0 {
		return document
	}
	return document[:index] + to + document[index+len(from):]
}

// indexOf finds a fragment.
func indexOf(document, fragment string) int {
	for position := 0; position+len(fragment) <= len(document); position++ {
		if document[position:position+len(fragment)] == fragment {
			return position
		}
	}
	return -1
}

// A schema is text an author typed, so the space around it is removed where
// the document is read: the generation keeps a schema's bytes, and "public "
// would name another schema than public. The identity is the one the same
// document without the space has. A table keeps its bytes, as a table the
// catalog holds does.
func TestParse_TrimsTheSchemasItNames(t *testing.T) {
	c := qt.New(t)
	spaced := strings.ReplaceAll(complete, "  schema: public\n", "  schema: \" public \"\n")
	c.Assert(spaced, qt.Not(qt.Equals), complete)
	want, err := embedspec.Parse([]byte(complete), "spec.yaml")
	c.Assert(err, qt.IsNil)

	got, err := embedspec.Parse([]byte(spaced), "spec.yaml")

	c.Assert(err, qt.IsNil)
	c.Assert(got.Spec.Source.Schema, qt.Equals, "public")
	c.Assert(got.Spec.Target.Schema, qt.Equals, "public")
	c.Assert(got.Spec.Identity().Digest, qt.Equals, want.Spec.Identity().Digest)
}

func TestParse_KeepsTheTableItNames(t *testing.T) {
	c := qt.New(t)
	spaced := strings.ReplaceAll(complete, "  table: articles\n", "  table: \"articles \"\n")
	c.Assert(spaced, qt.Not(qt.Equals), complete)

	got, err := embedspec.Parse([]byte(spaced), "spec.yaml")

	c.Assert(err, qt.IsNil)
	c.Assert(got.Spec.Source.Table, qt.Equals, "articles ")
	c.Assert(got.Spec.Target.Table, qt.Equals, "articles ")
}

func TestParseRejectsAmbiguousInput(t *testing.T) {
	for _, test := range []struct {
		name, input, reason string
	}{
		{"extra document", complete + "---\n{}\n---\nversion: 1\n", "more than one document"},
		{"negative age", strings.Replace(complete, "30m", "-1ms", 1), "max_plan_age"},
		{"negative size", strings.Replace(complete, "48000", "-5", 1), "min_source_rows"},
		{"query", string(withEndpoint("https://example.test/v1?key=not-for-output")), "model.endpoint"},
		{"fragment", string(withEndpoint("https://example.test/v1#not-for-output")), "model.endpoint"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, err := embedspec.Parse([]byte(test.input), "spec.yaml")
			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, test.reason)
			c.Assert(err.Error(), qt.Not(qt.Contains), "not-for-output")
		})
	}
}
