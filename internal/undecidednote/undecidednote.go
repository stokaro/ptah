// Package undecidednote reports the declared objects a comparison withheld as
// undecided, on every surface that compares a desired schema with a database.
//
// A comparison withholds a declared object when the current side says it did
// not look at that kind -- a read the server refused, a selection that left the
// kind out, a target that cannot report it -- and the statement Ptah would
// render for the object cannot safely run against an unknown state. No
// statement is planned for such an object, so a surface that says nothing about
// it reports a plan that quietly does less than the author asked for. Every
// surface that compares prints the same warning through [Report], so a
// withheld object is explained in one set of words wherever it is met. A
// surface that summarizes says [Summary], and a surface that grades drift
// counts the objects through [Findings].
package undecidednote

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/internal/rundiag"
	"ptah.run/internal/unmodelednote"
	"ptah.run/migration/safety"
	"ptah.run/migration/schemadiff"
)

// FindingCategory is the category [Findings] reports undecided objects under.
const FindingCategory = "undecided"

// findingSeverity is the severity [Findings] reports them at.
const findingSeverity = safety.Warning

// FindingCategories returns the category [Findings] reports, in the shape
// [safety.FindingCategories] lists the schema's.
func FindingCategories() []safety.FindingCategory {
	return []safety.FindingCategory{{Category: FindingCategory, Severities: []safety.Severity{findingSeverity}, Bare: true}}
}

// Findings grades the undecided objects the way drift grades a difference: one
// finding, counting them, at [safety.Warning]. It is empty when nothing was
// withheld.
//
// The severity describes missing evidence. It does not classify any withheld
// operation as safe. A drift threshold of "all" fails on a limit; a threshold
// of "destructive" continues to count only established destructive changes.
func Findings(undecided schemadiff.Diagnostics) []safety.Finding {
	if undecided.Empty() {
		return nil
	}
	return []safety.Finding{{Category: FindingCategory, Count: undecided.Count(), Severity: findingSeverity}}
}

// Summary says how many declared objects could not be decided, as a clause a
// sentence can carry: "1 declared object could not be decided".
func Summary(undecided schemadiff.Diagnostics) string {
	count := undecided.Count()
	if len(undecided.Features) > 0 {
		if count == 1 {
			return "1 comparison limit remains unresolved"
		}
		return fmt.Sprintf("%d comparison limits remain unresolved", count)
	}
	noun := "objects"
	if count == 1 {
		noun = "object"
	}
	return fmt.Sprintf("%d declared %s could not be decided", count, noun)
}

// Report names every object the comparison declined to plan a creation for
// because the CURRENT side's coverage record says it does not describe that
// kind and the creation Ptah would emit cannot safely converge from an unknown
// current state. That includes an unguarded creation, and a guarded PostgreSQL
// extension whose existing installation may be in another schema. It names
// every feature object the comparison could not compare as well, and each part of
// one that neither side states ([schemadiff.Diagnostics.Unstated]), which a plan
// without a change for it would pass off as equal.
//
// The objects are raised for the run ctx carries as
// [rundiag.UndecidedObjects] and the parts as [rundiag.UncomparedParts], and the
// warning of each is written at once (see [rundiag.Settle]), before the plan, the
// confirmation or the error that follows it: one object is its own line, and
// several are one line naming each, grouped by why it was not decided. Without a
// run each object is its own line. The parts of one kind that are not compared for
// one reason are one line in either case.
//
// currentDescription and desiredDescription name the two command-specific
// inputs in prose, so `schema diff` can say `--from`, `migrate diff` can name
// the replayed migration directory, and a verb whose current side is always a
// database can say so without producing a misleading diagnostic. diagnostics
// may be nil, which drops the report.
func Report(
	ctx context.Context,
	diagnostics io.Writer,
	undecided schemadiff.Diagnostics,
	currentDescription,
	desiredDescription string,
) {
	if diagnostics == nil {
		return
	}
	for _, object := range undecided.Common {
		display := fmt.Sprintf("%s %q", object.Kind, object.Name)
		cause := Cause(object, currentDescription)
		raise(ctx, rundiag.UndecidedObjects, diagnostics, display, cause, fmt.Sprintf(
			"%s is declared by %s but no change was planned for it:"+
				" %s, so this comparison cannot tell it apart from one that already exists,"+
				" and the creation Ptah renders for it cannot safely converge from an unknown current state",
			display, desiredDescription, cause))
	}
	for _, limits := range []struct {
		features schemadiff.Diagnostics
		verdict  string
	}{{schemadiff.Diagnostics{Features: undecided.Unknown().Features}, "could not be compared"}, {undecided.Partial(), "was compared in part"}} {
		for _, entry := range Entries(limits.features, currentDescription) {
			display := entry.Kind + " " + entry.Name
			raise(ctx, rundiag.UndecidedObjects, diagnostics, display, entry.Reason, fmt.Sprintf("%s %s between %s and %s: %s",
				display, limits.verdict, currentDescription, desiredDescription, entry.Reason))
		}
	}
	rundiag.Settle(ctx, rundiag.UndecidedObjects)
	for _, alike := range unstatedByReason(undecided) {
		names := make([]string, len(alike))
		for i, part := range alike {
			names[i] = strconv.Quote(part.Name)
		}
		raise(ctx, rundiag.UncomparedParts, diagnostics, strings.Join(names, ", "), alike[0].Reason, fmt.Sprintf("%s between %s and %s: %s: %s",
			unmodelednote.Summary(alike), currentDescription, desiredDescription, strings.Join(names, ", "), alike[0].Reason))
	}
	rundiag.Settle(ctx, rundiag.UncomparedParts)
}

// unstatedByReason returns the parts neither side states, those of one kind and
// one reason together, in the order each group was first met.
func unstatedByReason(undecided schemadiff.Diagnostics) [][]catalog.UnmodeledObject {
	var groups [][]catalog.UnmodeledObject
	for _, part := range unmodelednote.Parts(undecided.Unstated) {
		index := slices.IndexFunc(groups, func(alike []catalog.UnmodeledObject) bool {
			return alike[0].Kind == part.Kind && alike[0].Reason == part.Reason
		})
		if index < 0 {
			groups = append(groups, []catalog.UnmodeledObject{part})
			continue
		}
		groups[index] = append(groups[index], part)
	}
	return groups
}

// Limits is undecided without the parts neither side states, for a command whose
// own report lists them as not compared ([unmodelednote.NotCompared]).
func Limits(undecided schemadiff.Diagnostics) schemadiff.Diagnostics {
	return schemadiff.Diagnostics{Common: undecided.Common, Features: undecided.Features}
}

// Err is the error of a run that needs the two sides to agree and has said on
// diagnostics what it could not compare. It is nil where every limit is on a part
// of an object whose other parts match. A run with nowhere to say it gets the
// error of any limit.
func Err(diagnostics io.Writer, undecided schemadiff.Diagnostics) error {
	if diagnostics == nil {
		return undecided.Err()
	}
	return undecided.Unknown().Err()
}

// raise raises one object of category, keyed by its whole line, so a second
// comparison in the run that withholds it for the same reason does not
// report it again.
func raise(ctx context.Context, category *rundiag.Category, diagnostics io.Writer, object, cause, line string) {
	_ = rundiag.Warn(ctx, diagnostics, category, rundiag.Record{
		Key: line, Line: line, Attrs: []slog.Attr{slog.String("object", object), slog.String("cause", cause)},
	})
}

// Entry is a display-only row. Machine reports retain [schemadiff.Diagnostics]
// with its structured subjects; these strings must never be used as keys.
type Entry struct {
	Kind   string
	Name   string
	Reason string
}

// Entries formats and sorts knowledge limits for text and HTML reports.
// Quoted components keep a literal dot distinct from a qualification boundary.
func Entries(undecided schemadiff.Diagnostics, currentDescription string) []Entry {
	entries := make([]Entry, 0, undecided.Count())
	for _, object := range undecided.Common {
		entries = append(entries, Entry{Kind: string(object.Kind), Name: object.Name, Reason: Cause(object, currentDescription)})
	}
	for _, diagnostic := range undecided.Features {
		// The owner's label where it states one, and the identity as
		// [objectidentity.ID.String] writes it, quoted where a component
		// holds a dot.
		ref := diagnostic.Subject
		name := ref.Path()
		if ref == (objectidentity.ID{}) {
			name = "namespace"
		}
		entries = append(entries, Entry{Kind: cmp.Or(diagnostic.Label, string(diagnostic.Kind)), Name: name, Reason: diagnostic.Reason})
	}
	slices.SortFunc(entries, func(a, b Entry) int {
		if compared := strings.Compare(a.Kind, b.Kind); compared != 0 {
			return compared
		}
		if compared := strings.Compare(a.Name, b.Name); compared != 0 {
			return compared
		}
		return strings.Compare(a.Reason, b.Reason)
	})
	return entries
}

// Cause says why the current side could not decide the object, in the most
// specific words the coverage record supports. currentDescription names the
// current side, as it does for [Report].
//
// A record that carries a reason gets the sentence that reason is for: a
// refused catalog, a selection, a target that has no such objects and a
// compatibility policy are four different problems with four different answers,
// and a user who is told only that something was held back cannot tell which of
// them they are looking at (stokaro/ptah#1346).
//
// A record that carries no reason -- what a hand-authored `ptah:not-described`
// line is -- gets the directive quoted back instead, because that line is all
// the description said and it is what the user will search the document for.
func Cause(object coverage.Object, currentDescription string) string {
	if clause := object.Explain(); clause != "" {
		return fmt.Sprintf("%s does not describe %s objects because %s",
			currentDescription, object.Kind, clause)
	}
	return fmt.Sprintf("%s records `%s %s`",
		currentDescription, coverage.DirectiveMarker, object.Kind)
}
