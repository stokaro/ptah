package readscope

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"ptah.run/core/ptaherr"
)

// Partial is an object a read found that states something Ptah does not model,
// such as a trigger WITH EXECUTE AS or a system-versioned table. The read has
// the rest of the object, so SQL written from it creates another object, and a
// comparison takes the two for one.
type Partial struct {
	// Object is the object, named as the read names it.
	Object Object
	// Subject names the object in a message: `trigger "dbo.tr" on table "dbo.t"`.
	Subject string
	// States says what of it Ptah does not model, as a clause behind Subject:
	// "is created WITH EXECUTE AS OWNER, and Ptah does not model the principal a
	// trigger runs as".
	States string
	// Selectors are the exclude selectors that leave the object out of a run, in
	// the form the engine's runs take them: the object's own, and that of every
	// object that has to leave with it, such as the history table of a
	// system-versioned table.
	Selectors []string
}

// Unwritable is the error for p in a run that writes SQL or a plan from it. It
// says how the run leaves the object out where ctx knows a way
// ([LeaveOutWith]), and wraps [ptaherr.ErrUnsupportedFeature].
func (p Partial) Unwritable(ctx context.Context) error {
	return fmt.Errorf("%w: %s%s", ptaherr.ErrUnsupportedFeature, p.Subject+" "+p.States, p.remedy(ctx))
}

// remedy is the advice ctx has for leaving p out, behind a semicolon, and empty
// where it has none.
func (p Partial) remedy(ctx context.Context) string {
	how, _ := ctx.Value(leaveOutKey{}).(func([]string) string)
	if how == nil || len(p.Selectors) == 0 {
		return ""
	}
	return "; " + how(p.Selectors)
}

type leaveOutKey struct{}

// LeaveOutWith returns ctx saying how the user of the run leaves an object out
// of it: how turns the selectors that name the object into the advice. A run
// that has no way says nothing, and its refusals then give no advice, since one
// that names a flag the command does not have sends the user in a circle.
func LeaveOutWith(ctx context.Context, how func(selectors []string) string) context.Context {
	return context.WithValue(ctx, leaveOutKey{}, how)
}

// LeaveOutWithFlag is [LeaveOutWith] for a command that has the flag --exclude.
func LeaveOutWithFlag(ctx context.Context) context.Context {
	return LeaveOutWith(ctx, func(selectors []string) string {
		written := make([]string, len(selectors))
		for i, selector := range selectors {
			written[i] = "--exclude '" + selector + "'"
		}
		return "leave it out of the run with " + strings.Join(written, " ")
	})
}

// LeaveOutWithSetting is [LeaveOutWith] for a command that has no flag for it
// and reads the exclude list of a project file, which file names.
func LeaveOutWithSetting(ctx context.Context, file string) context.Context {
	return LeaveOutWith(ctx, func(selectors []string) string {
		written := make([]string, len(selectors))
		for i, selector := range selectors {
			written[i] = `"` + selector + `"`
		}
		return "leave it out of the run: add " + JoinNames(written) + " to exclude in " + file
	})
}

// Settle decides what a read does with partials, the objects it found that Ptah
// cannot write back. read.Objects holds every table and view a selector could
// name, so that a trigger leaves the run with its table and an include selector
// has the objects it keeps to choose from.
//
// A partial the run's selectors leave out ([Keeps]) is dropped. In a read ctx
// marks [Report], the ones that are left are returned, and the reader names them
// among the objects Ptah does not model. In any other read the first of them is
// an error ([Partial.Unwritable]).
func Settle(ctx context.Context, read Read, partials []Partial) ([]Partial, error) {
	if len(partials) == 0 {
		return nil, nil
	}
	objects := make([]Object, 0, len(partials)+len(read.Objects))
	for _, partial := range partials {
		objects = append(objects, partial.Object)
	}
	for _, object := range read.Objects {
		if !slices.Contains(objects[:len(partials)], object) {
			objects = append(objects, object)
		}
	}
	read.Objects = objects
	kept := Keeps(ctx, read)
	var noted []Partial
	for position, partial := range partials {
		if kept[position] {
			noted = append(noted, partial)
		}
	}
	if len(noted) == 0 {
		return nil, nil
	}
	if !IsReport(ctx) {
		return nil, noted[0].Unwritable(ctx)
	}
	if record, ok := ctx.Value(notedKey{}).(*Noted); ok {
		record.add(noted)
	}
	return noted, nil
}

type notedKey struct{}

// Noted records the partial objects the reads of a run found and did not
// refuse; see [Noting].
type Noted struct {
	mu       sync.Mutex
	partials []Partial
}

// Noting returns ctx marked [Report], and the record of the partial objects its
// reads find. A run that writes statements from what it reads, and goes on
// beside an object it cannot write back, asks the record which objects those
// are, and refuses a statement for one of them.
func Noting(ctx context.Context) (context.Context, *Noted) {
	record := &Noted{}
	return context.WithValue(Report(ctx), notedKey{}, record), record
}

func (n *Noted) add(partials []Partial) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.partials = append(n.partials, partials...)
}

// Partials are the recorded objects, in the order the reads found them.
func (n *Noted) Partials() []Partial {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.partials)
}
