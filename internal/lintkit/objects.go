package lintkit

import (
	"slices"

	"ptah.run/core/lintext"
)

// ObjectStatement is one statement of a file or a plan, as [Objects] reads it.
type ObjectStatement struct {
	*lintext.Statement
	// Partial marks a statement whose words are known in part, so a name in it
	// may be another one.
	Partial bool
}

// Kept says why a DROP takes nothing away.
type Kept string

const (
	// NotKept is a DROP that takes something away, and any other statement.
	NotKept Kept = ""
	// CreatedAgain is a DROP of objects that store nothing of their own, each
	// of which a later statement creates again.
	CreatedAgain Kept = "created again"
	// CreatedBefore is a DROP of objects an earlier statement created.
	CreatedBefore Kept = "created before"
)

// Objects says which DROPs of a file or a plan take away nothing that was
// there before it ran. Migration lint, the apply gate and the safety rating
// read it here and nowhere else, so none of them refuses what another passes.
//
// An object that stores nothing of its own is the object it was once a later
// statement creates it again: a view, a synonym, a routine, an aggregate, a
// trigger, a rule, a policy, a publication, an event, an event trigger, a text
// search configuration, a dictionary, and a ClickHouse materialized view that
// writes to a table of another name. Every name of a DROP has to be created
// again. A sequence and a materialized view with rows of its own are not among
// them, since a new one starts empty.
//
// An object of any of these kinds, a sequence, a materialized view, a type, a
// domain, a role or a user that an earlier statement created holds nothing
// from before.
//
// With CASCADE a DROP is never kept: it also takes what depends on the object,
// such as an old column the file gave a type it created, and nothing brings
// that back.
type Objects struct {
	kept map[int]Kept
	// kinds are the kinds of the objects the kept and the cascading DROPs name.
	kinds map[int]string
	// cascading holds the DROPs that only their CASCADE keeps from being kept.
	cascading map[int]bool
	// unclear holds the kept DROPs of ClickHouse views; see
	// [Objects.MayDropStoredRows].
	unclear map[int]bool
}

// ObjectsOf reads the statements of a file or a plan written for dialect, in
// the order they run.
func ObjectsOf(dialect string, statements []ObjectStatement) Objects {
	reader := objectsReader{
		statements: statements,
		created:    make(map[string][]madeObject),
		pending:    make(map[string]*pendingDrops),
		lost:       make(map[int]bool),
		cascades:   make(map[int]bool),
		read: Objects{
			kept: make(map[int]Kept), kinds: make(map[int]string), cascading: make(map[int]bool), unclear: make(map[int]bool),
		},
	}
	for i, statement := range statements {
		if statement.Partial {
			continue
		}
		words := newObjectReader(dialect, statement.Statement)
		if dropped, ok := words.drop(); ok {
			reader.drop(i, dropped)
		} else if created, ok := words.create(); ok {
			reader.create(i, created)
		}
	}
	reader.finish()
	for i := range reader.read.kept {
		reader.read.unclear[i] = dropReadings.Get(dialect).viewsHoldRows && HasWordPrefix(statements[i].Words, "DROP", "VIEW") &&
			reader.read.kept[i] == CreatedAgain
	}
	return reader.read
}

// Kept says whether the statement at index is a DROP that takes nothing away.
func (o Objects) Kept(index int) Kept { return o.kept[index] }

// Cascades reports a DROP that only its CASCADE keeps from being kept.
func (o Objects) Cascades(index int) bool { return o.cascading[index] }

// Kind is the kind of the objects the statement at index drops, as the
// statement writes it, such as MATERIALIZED VIEW. It is set where
// [Objects.Kept] or [Objects.Cascades] is.
func (o Objects) Kind(index int) string { return o.kinds[index] }

// MayDropStoredRows reports a kept DROP VIEW on an engine where the statement
// also drops a materialized view, with the rows it holds. The text does not
// say which of the two the view is.
func (o Objects) MayDropStoredRows(index int) bool { return o.unclear[index] }

// objectsReader builds an [Objects].
type objectsReader struct {
	statements []ObjectStatement
	// created are the objects the statements read so far made, by the last part
	// of their name.
	created map[string][]madeObject
	// pending are the DROPs no later statement has made up for yet, by the last
	// part of their object's name.
	pending map[string]*pendingDrops
	// lost are the statements with an object nothing brings back, and cascades
	// those with CASCADE.
	lost     map[int]bool
	cascades map[int]bool
	read     Objects
}

// madeObject is an object the statement at index created.
type madeObject struct {
	index     int
	object    namedObject
	temporary bool
}

// pendingDrops are dropped objects of one name, and the creates that may bring
// them back.
type pendingDrops struct {
	drops []droppedObject
}

// droppedObject is one object the DROP at index names.
type droppedObject struct {
	index  int
	kind   objectKind
	object namedObject
	// remade counts the later creates that may be of this object.
	remade int
}

func lastPart(object namedObject) string { return object.parts[len(object.parts)-1] }

// drop reads the DROP at index.
func (r *objectsReader) drop(index int, dropped objectDrop) {
	r.cascades[index] = dropped.cascade
	r.read.kept[index], r.read.kinds[index] = CreatedBefore, dropped.kind.name()
	for _, object := range dropped.objects {
		name := lastPart(object)
		if r.takeCreated(index, object) {
			continue
		}
		r.read.kept[index] = CreatedAgain
		if dropped.kind.stores {
			r.lost[index] = true
			continue
		}
		if r.pending[name] == nil {
			r.pending[name] = &pendingDrops{}
		}
		r.pending[name].drops = append(r.pending[name].drops, droppedObject{index: index, kind: dropped.kind, object: object})
	}
}

// takeCreated reports whether an earlier statement surely created object where
// the DROP at index runs, and forgets that object.
func (r *objectsReader) takeCreated(index int, object namedObject) bool {
	name := lastPart(object)
	at := slices.IndexFunc(r.created[name], func(made madeObject) bool {
		return object.drops(made.object) && (!made.temporary || len(object.parts) == 1 || object.temporary) &&
			r.statements[made.index].RunsWith(*r.statements[index].Statement) &&
			(!object.hasArguments || object.arguments == made.object.arguments)
	})
	if at < 0 {
		return false
	}
	r.created[name] = slices.Delete(r.created[name], at, at+1)
	return true
}

// create reads the CREATE at index: it brings back an object dropped before
// it, or makes a new one.
func (r *objectsReader) create(index int, created objectCreate) {
	name := lastPart(created.object)
	restores := false
	if pending := r.pending[name]; pending != nil && !created.kind.stores && !created.temporary {
		for i := range pending.drops {
			dropped := &pending.drops[i]
			if dropped.object.drops(created.object) && r.statements[index].RunsWith(*r.statements[dropped.index].Statement) {
				dropped.remade++
				restores = true
			}
		}
		r.settle(pending)
	}
	if created.surelyNew && !restores {
		r.created[name] = append(r.created[name], madeObject{index: index, object: created.object, temporary: created.temporary})
	}
}

// settle drops from pending the objects that as many creates followed as there
// are drops of the name. Two overloads of a routine share a name, and the
// argument lists of a DROP and a CREATE are not written alike, so one create
// brings back neither of two for certain.
func (r *objectsReader) settle(pending *pendingDrops) {
	pending.drops = slices.DeleteFunc(slices.Clone(pending.drops), func(dropped droppedObject) bool {
		needed := 1
		if dropped.kind.overloads {
			needed = 0
			for _, other := range pending.drops {
				if other.object.kind == dropped.object.kind && sameName(other.object.parts, dropped.object.parts) {
					needed++
				}
			}
		}
		return dropped.remade >= needed
	})
}

// finish takes back what [objectsReader.drop] assumed of a DROP with an object
// nothing brought back.
func (r *objectsReader) finish() {
	for _, pending := range r.pending {
		for _, dropped := range pending.drops {
			r.lost[dropped.index] = true
		}
	}
	for index := range r.lost {
		delete(r.read.kept, index)
	}
	for index, cascades := range r.cascades {
		if _, kept := r.read.kept[index]; kept && cascades {
			delete(r.read.kept, index)
			r.read.cascading[index] = true
		}
	}
}
