package lintscan

import "ptah.run/core/lintext"

// branchIDs numbers the branches of one text.
type branchIDs struct{ last int }

func (b *branchIDs) next() int {
	b.last++
	return b.last
}

// leaving says how far a statement moves on past what follows it.
type leaving int

const (
	// stays goes on with the next statement.
	stays leaving = iota
	// leavesLoop goes on after the loop, or with its next round.
	leavesLoop
	// leavesAll runs nothing more of the text.
	leavesAll
)

// frameKind is what a [frame] of a block body is.
type frameKind int

const (
	// frameBlock is a BEGIN block, and the whole body.
	frameBlock frameKind = iota
	// frameChoice is an IF or a CASE, one arm at a time.
	frameChoice
	// frameLoop is the body of a loop.
	frameLoop
	// frameRoutine is a routine a DECLARE section defines, whose body runs only
	// where the block calls it.
	frameRoutine
	// frameHandler is the statement a condition handler runs.
	frameHandler
)

// frame is one part of a block body that holds statements. The parts that are
// open at a statement say in which branches it stands.
type frame struct {
	kind frameKind
	// first is the index of the first statement read after the frame opened.
	first int
	// declaring says the frame is a block or a routine whose DECLARE section
	// is being read.
	declaring bool
	// id is the branch the frame's statements stand in, and 0 where they run
	// whenever the frame around it does.
	id int
	// stops says the block leaves at the first statement that fails, and goes
	// on after it: each statement is then a step of the branch.
	stops bool
	step  int
	// skips says the block goes on behind a statement that fails, so each
	// statement is a branch of its own.
	skips bool
	// rest is the branch of what follows a statement that may have left the
	// frame, with a step for each such statement.
	rest lintext.Branch
}

// branches are the branches the next statement stands in, inside the open
// frames.
func (r *blockReader) branches() []lintext.Branch {
	var branches []lintext.Branch
	for i := range r.frames {
		part := &r.frames[i]
		if part.stops {
			part.step++
		}
		if part.id != 0 {
			branches = append(branches, lintext.Branch{ID: part.id, Step: part.step})
		}
		if part.skips {
			branches = append(branches, lintext.Branch{ID: r.ids.next()})
		}
		if part.rest.ID != 0 {
			branches = append(branches, part.rest)
		}
	}
	return branches
}

// open starts a part of the body whose statements run whenever the part around
// it does.
func (r *blockReader) open(kind frameKind) *frame {
	r.frames = append(r.frames, frame{kind: kind, first: len(r.carried.Statements)})
	return r.top()
}

// openBranch starts a part of the body the server may skip.
func (r *blockReader) openBranch(kind frameKind) *frame {
	part := r.open(kind)
	part.id = r.ids.next()
	return part
}

// top is the innermost open part.
func (r *blockReader) top() *frame { return &r.frames[len(r.frames)-1] }

// arm starts the next arm of the innermost part.
func (r *blockReader) arm() {
	part := r.top()
	part.id, part.stops, part.skips, part.step = r.ids.next(), false, false, 0
}

// closePart ends the innermost part, and the handler whose statement it was.
func (r *blockReader) closePart() {
	if len(r.frames) > 1 {
		r.frames = r.frames[:len(r.frames)-1]
	}
	r.completed()
}

// completed ends the handler whose one statement was just read.
func (r *blockReader) completed() {
	if len(r.frames) > 1 && r.top().kind == frameHandler {
		r.frames = r.frames[:len(r.frames)-1]
	}
}

// leave marks what follows a statement that may leave the text, or the
// innermost loop, as a branch of its own.
func (r *blockReader) leave(how leaving) {
	target := 0
	if how == leavesLoop {
		for i := range r.frames {
			if r.frames[i].kind == frameLoop {
				target = i
			}
		}
	}
	rest := &r.frames[target].rest
	if rest.ID == 0 {
		rest.ID = r.ids.next()
	}
	rest.Step++
}

// jump records a GOTO in front of the next statement.
func (r *blockReader) jump() {
	if !r.jumps {
		r.jumps, r.jumped = true, len(r.carried.Statements)
	}
}

// target marks the statements in front of a label as ones a GOTO may have
// passed over, from the first one that stands behind a GOTO.
func (r *blockReader) target() {
	if !r.jumps {
		return
	}
	branch := lintext.Branch{ID: r.ids.next()}
	over := r.carried.Statements[r.jumped:]
	for i := range over {
		over[i].Branches = append(over[i].Branches, branch)
	}
}

// rescued marks the statements of the innermost block as ones an error may
// undo or cut short, since the block's handlers go on after it. PL/pgSQL rolls
// the whole block back, and PL/SQL keeps what ran before the error.
func (r *blockReader) rescued() {
	branch := lintext.Branch{ID: r.ids.next()}
	held := r.carried.Statements[r.top().first:]
	for i := range held {
		if !r.grammar.rollsBack {
			branch.Step = i + 1
		}
		held[i].Branches = append(held[i].Branches, branch)
	}
}
