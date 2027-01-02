// Package unmodelednote reports the objects a read found of a kind Ptah does not
// model, such as a MySQL event, on every surface that reads a database.
//
// No schema source can declare such an object and no comparison reads one, so a
// report of no differences, or a document of what the database holds, says
// nothing about it. Without a word from the surface, that silence reads as a
// statement that the object is absent or matches. A surface whose document has a
// place for the objects, such as `schema drift`, prints [Entries] there and says
// [Summary]; one whose output has no place for them says [Report] on its
// diagnostics stream.
//
// The two differ on a kind the read could not list. A report that claims to have
// compared has to say what it could not look at. A surface that makes no such
// claim has nothing to correct, and an account without the privilege to list a
// kind would hear the same warning on every run of it, so [Report] names only what
// the read saw.
package unmodelednote

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgpublication"
	"ptah.run/internal/rundiag"
)

// NotCompared returns the objects of current that a comparison against desired
// does not compare: the ones the read recorded of a kind Ptah does not model,
// and the publications the read found while desired declares none. Ptah
// manages publications only from the first one the desired schema declares
// ([pgpublication.Managed]), so until then the comparison leaves every one
// alone, and a report that said nothing of them would read as one that
// covered them. It adds the parts of the objects both sides have that desired does
// not state; see [Unstated]. A nil current has none, and a nil desired adds no
// publication and no part.
func NotCompared(desired *schemamodel.Database, current *catalog.Database) []catalog.UnmodeledObject {
	if current == nil {
		return nil
	}
	objects := append(slices.Clip(current.UnmodeledObjects), Unstated(desired, current)...)
	if desired == nil || pgpublication.Managed(desired.FeatureObjects) {
		return objects
	}
	for _, name := range pgpublication.Names(current.FeatureObjects) {
		objects = append(slices.Clip(objects), catalog.UnmodeledObject{Kind: "publication", Name: name,
			Reason: "the desired schema declares no publication, and Ptah compares publications only once it declares one"})
	}
	return objects
}

// Unstated returns the parts of the objects both sides have that desired does not
// state, such as a value of a ClickHouse named collection a statement names a
// variable for. The comparison of the two pairs the objects and says nothing of
// such a part, which reads as if the two agreed on it. See
// [schemaext.PartlyStated].
func Unstated(desired *schemamodel.Database, current *catalog.Database) []catalog.UnmodeledObject {
	if desired == nil || current == nil {
		return nil
	}
	var parts []catalog.UnmodeledObject
	for _, ref := range desired.FeatureObjects.Refs() {
		declared, _, declaredErr := desired.FeatureObjects.Get(ref)
		held, found, heldErr := current.FeatureObjects.Get(ref)
		stated, ok := declared.Value.(schemaext.PartlyStated)
		if declaredErr != nil || heldErr != nil || !found || !ok {
			continue
		}
		for _, part := range stated.Unstated(held.Value) {
			parts = append(parts, catalog.UnmodeledObject{Kind: part.Label, Name: ref.Name.Source + "." + part.Name, Reason: part.Reason})
		}
	}
	return parts
}

// Summary says what a comparison left out, as a clause a sentence can carry: "1
// event was not compared", "2 events were not compared", or "events were not
// compared" where a read could not list them. It is empty for no object.
func Summary(objects []catalog.UnmodeledObject) string {
	var kinds []string
	named := make(map[string]int)
	whole := make(map[string]bool)
	for _, object := range objects {
		if named[object.Kind] == 0 && !whole[object.Kind] {
			kinds = append(kinds, object.Kind)
		}
		if object.Name == "" {
			whole[object.Kind] = true
			continue
		}
		named[object.Kind]++
	}
	if len(kinds) == 0 {
		return ""
	}
	parts := make([]string, 0, len(kinds))
	verb := "were"
	for _, kind := range kinds {
		switch {
		case whole[kind]:
			parts = append(parts, kind+"s")
		case named[kind] == 1:
			parts = append(parts, "1 "+kind)
			if len(kinds) == 1 {
				verb = "was"
			}
		default:
			parts = append(parts, fmt.Sprintf("%d %ss", named[kind], kind))
		}
	}
	return strings.Join(parts, " and ") + " " + verb + " not compared"
}

// Entry is one display-only row of a report: what was left out and why.
type Entry struct {
	Subject string
	Reason  string
}

// Entries formats objects for a text or an HTML report, in the order given.
func Entries(objects []catalog.UnmodeledObject) []Entry {
	entries := make([]Entry, 0, len(objects))
	for _, object := range objects {
		entries = append(entries, Entry{Subject: subject(object), Reason: object.Reason})
	}
	return entries
}

// subject names an object in a sentence, qualified where the read covered a
// whole server.
func subject(object catalog.UnmodeledObject) string {
	switch {
	case object.Name == "" && object.Schema == "":
		return object.Kind + "s"
	case object.Name == "":
		return fmt.Sprintf("%ss in %q", object.Kind, object.Schema)
	case object.Schema == "":
		return fmt.Sprintf("%s %q", object.Kind, object.Name)
	default:
		return fmt.Sprintf("%s %q", object.Kind, object.Schema+"."+object.Name)
	}
}

// Report raises each object schema names as [rundiag.UnmodeledObjects] for the run
// ctx carries, on a surface whose output has no place for them. A record with no
// name, which says the read could not list a kind, raises nothing. description
// names the database in prose: "the database", or "--from" on a command with two
// sides. A nil diagnostics stream or a nil schema drops the report.
func Report(ctx context.Context, diagnostics io.Writer, description string, schema *catalog.Database) {
	if diagnostics == nil || schema == nil {
		return
	}
	for _, object := range schema.UnmodeledObjects {
		if object.Name == "" {
			continue
		}
		named := subject(object) + " in " + description
		line := fmt.Sprintf("%s is left out: %s", named, object.Reason)
		_ = rundiag.Warn(ctx, diagnostics, rundiag.UnmodeledObjects, rundiag.Record{
			Key: line, Line: line, Attrs: []slog.Attr{slog.String("object", named), slog.String("cause", object.Reason)},
		})
	}
}
