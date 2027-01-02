package inference

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/embedaudit"
	"ptah.run/internal/embedbackend"
	"ptah.run/internal/embedconnect"
	"ptah.run/internal/embeddigest"
	"ptah.run/internal/embedrelease"
	"ptah.run/internal/embedspec"
)

// commonOptions are what the specification-led database verbs share.
type commonOptions struct {
	// spec is where the specification comes from. It is a pointer so that every
	// copy of these options shares one resolution; see [specSource].
	spec *specSource
	// dbURL is the database the generation lives in.
	dbURL string
}

// specSource is where a verb's specification comes from, and the one copy of it
// this invocation runs against.
//
// Resolved once rather than at each use. A verb opens the database several
// times -- a cutover verifies, reads the pointer, then advances the phase --
// and reading a local file three times is three reads of the same bytes.
// Reading a MUTABLE OCI reference three times is three chances to be handed a
// different specification, and a cutover carried out against two of them is one
// that no record describes.
//
// Resolved lazily rather than in a PreRunE, because cobra runs PreRunE before
// its own flag-group validation and before the verb has checked its arguments.
// A run naming two destinations for one record, or naming no run at all, would
// have reached a registry before being refused for a reason that has nothing to
// do with one.
type specSource struct {
	// path is the specification file, and reference an OCI reference to a
	// published release carrying one instead. Exactly one is given.
	path      string
	reference string
	// plainHTTP permits an unencrypted connection to that registry.
	plainHTTP bool
	// notices is where the resolution of a mutable reference is reported. It is
	// taken at resolution time rather than at flag registration, because a test
	// installs its own streams on the root command afterwards.
	notices func() io.Writer
	// loaded is what the first resolution produced, nil until then.
	loaded *embedspec.Loaded
}

// session is a resolved specification and the backend of the database it
// runs against.
type session struct {
	loaded  embedspec.Loaded
	backend embedbackend.Backend
	store   embedbackend.Store
	// source and target are the physical relations the specification's
	// spellings resolve to on this server, which is what every durable
	// identity is derived from: the source digest the outbox is named after,
	// the source-scoped lock, and the target pointer.
	//
	// They are resolved once, here, because every verb comes through open()
	// and because an unqualified PostgreSQL spelling means whatever the
	// session's search_path says it means. A spelling that names no relation
	// keeps the authored value, so the verb that needs the relation reports
	// its absence rather than this resolution doing it (stokaro/ptah#2806).
	source embedbackend.Relation
	target embedbackend.Relation
}

// close releases the connection.
func (s *session) close() {
	if s.backend != nil {
		_ = s.backend.Close()
	}
}

// open resolves the specification and connects.
//
// The two are separated in the error messages because they fail for different
// reasons and send an operator to different places: a specification that will
// not parse is a file to edit, and a database that will not open is a URL or a
// server.
//
// The argument checks come first, before either. Resolving a --release reaches
// a registry, and a run that was going to be refused for naming no database
// should not spend a network round trip finding that out.
func open(ctx context.Context, options commonOptions) (*session, error) {
	if err := validateDatabaseURL(ctx, options.dbURL); err != nil {
		return nil, err
	}
	loaded, err := options.spec.resolve(ctx)
	if err != nil {
		return nil, err
	}
	backend, err := embedconnect.Open(ctx, options.dbURL)
	if err != nil {
		return nil, err
	}
	source, err := backend.ResolveRelation(ctx, loaded.Spec.Source.Schema, loaded.Spec.Source.Table)
	if err != nil {
		_ = backend.Close()
		return nil, err
	}
	target, err := backend.ResolveRelation(ctx, loaded.Spec.Target.Schema, loaded.Spec.Target.Table)
	if err != nil {
		_ = backend.Close()
		return nil, err
	}
	audited := embedaudit.Wrap(backend, operator, options.spec.reportGap)
	return &session{
		loaded: loaded, backend: audited, store: audited.Store(),
		source: source, target: target,
	}, nil
}

// operator is the name this command line leaves in a lease and in the audit
// trail where its caller gives none.
const operator = "ptah-cli"

// reportGap tells the operator that an audit event is missing. It goes to the
// notice stream, because the step itself is done and its report is the answer.
func (s *specSource) reportGap(sentence string) {
	if s.notices != nil {
		reportAuditGap(s.notices(), sentence)
	}
}

// reportAuditGap writes the sentence about a missing audit event. Nothing is
// left to do when the stream does not take it.
func reportAuditGap(notices io.Writer, sentence string) {
	_, _ = fmt.Fprintln(notices, "warning: "+sentence)
}

// validateDatabaseURL checks the part of a database connection that does not
// require opening it. Kept separate from the connection so specification-led
// verbs preserve their error order: arguments and engine first, specification
// second, network third.
func validateDatabaseURL(ctx context.Context, dbURL string) error {
	if strings.TrimSpace(dbURL) == "" {
		return fmt.Errorf("--db-url is required")
	}
	return embedconnect.RefuseAnotherEngine(ctx, dbURL)
}

// resolve reads the specification from wherever the operator put it: a file
// they are editing, or a release somebody else published.
//
// The two are one function because everything downstream takes a resolved
// specification and must not learn which. A verb that behaved differently on a
// promoted release would make the promotion untestable by the environment that
// published it.
func (s *specSource) resolve(ctx context.Context) (embedspec.Loaded, error) {
	if s == nil {
		return embedspec.Loaded{}, fmt.Errorf("--spec or --release is required")
	}
	if s.loaded != nil {
		return *s.loaded, nil
	}
	loaded, err := s.read(ctx)
	if err != nil {
		return embedspec.Loaded{}, err
	}
	s.loaded = &loaded
	return loaded, nil
}

// read is the resolution itself, without the memory of having done it.
func (s *specSource) read(ctx context.Context) (embedspec.Loaded, error) {
	path := strings.TrimSpace(s.path)
	reference := strings.TrimSpace(s.reference)
	switch {
	case path == "" && reference == "":
		return embedspec.Loaded{}, fmt.Errorf("--spec or --release is required")
	case path != "":
		return embedspec.Load(path)
	}

	fetched, err := embedrelease.Fetch(ctx, reference,
		embedrelease.FetchOptions{PlainHTTP: s.plainHTTP})
	if err != nil {
		return embedspec.Loaded{}, err
	}
	loaded, err := embedspec.ParsePublished(
		fetched.Specification, reference, fetched.Release.SpecDigest)
	if err != nil {
		return embedspec.Loaded{}, err
	}
	if err := agreesWithItsRecord(reference, fetched, loaded); err != nil {
		return embedspec.Loaded{}, err
	}
	return loaded, s.reportResolution(fetched)
}

// agreesWithItsRecord checks the release against the specification it carries.
//
// Two checks, and the digest one is not enough on its own. It establishes that
// the bytes are the document the record named; this establishes that the
// document produces the generation the record CLAIMS. A release whose record
// says generation A while its correctly digested specification resolves to B
// would otherwise run B while the resolution notice, the OCI subject and every
// verification attached to it went on identifying A.
func agreesWithItsRecord(
	reference string, fetched embedrelease.Fetched, loaded embedspec.Loaded,
) error {
	identity := loaded.Spec.Identity().Digest
	if fetched.Release.Generation == identity {
		return nil
	}
	return fmt.Errorf(
		"%s records generation %s and the specification it carries produces %s, "+
			"so the release does not describe what it holds",
		reference, embeddigest.Short(fetched.Release.Generation), embeddigest.Short(identity))
}

// reportResolution says which artifact a mutable reference turned out to name.
//
// It goes to the notice stream rather than into the answer because the answer
// is machine-read: `describe --format json` is diffed between two commits to
// decide whether a corpus has to be recomputed, and a document that also
// carried where it was fetched from would differ on every promotion for a
// reason that changes no vector.
//
// Reported at all because a promotion whose record kept only the tag says two
// environments agreed without establishing that they did. A tag moves.
func (s *specSource) reportResolution(fetched embedrelease.Fetched) error {
	if s.notices == nil {
		return nil
	}
	_, err := fmt.Fprintf(s.notices(),
		"release %s resolved to %s, generation %s\n",
		fetched.Reference, fetched.Digest, fetched.Release.Generation)
	return err
}

// writeLines prints a block of text.
func writeLines(out io.Writer, lines ...string) error {
	for _, line := range lines {
		if _, err := fmt.Fprintln(out, line); err != nil {
			return err
		}
	}
	return nil
}

// bullet renders one item of a list a person reads.
func bullet(text string) string {
	return "  - " + text
}

// section renders a heading.
func section(title string) string {
	return "\n" + title
}

// requireExclusiveOnCommandLine declares a mutually exclusive flag group whose
// members carry PTAH_* values, composing onto whatever PreRunE cmd already has.
//
// It is not cmd.MarkFlagsMutuallyExclusive, for the reason
// [cmdflags.ExclusiveOnCommandLine] states: cobra's group validation reads
// pflag's Changed bit, which an applied environment value sets exactly as an
// argv occurrence does. Nor is it an assignment to cmd.PreRunE, because
// "cutover" declares three of these groups and the last assignment would be
// the only one that ran.
func requireExclusiveOnCommandLine(cmd *cobra.Command, names ...string) {
	previous := cmd.PreRunE
	cmd.PreRunE = func(cmd *cobra.Command, args []string) error {
		if previous != nil {
			if err := previous(cmd, args); err != nil {
				return err
			}
		}
		return cmdflags.ExclusiveOnCommandLine(cmd.Flags(), names...)
	}
}

// A negative window must not silently disable a safeguard.
func validateWindow(name string, window time.Duration) error {
	if window < 0 {
		return fmt.Errorf("--%s must not be negative", name)
	}
	return nil
}
