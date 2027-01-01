package projectconfig

import (
	"maps"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
)

type atlasBodyStructure struct {
	attributes             []string
	blocks                 map[string]atlasBlockStructure
	allowUnknownAttributes bool
	allowUnknownBlocks     bool
}

type atlasBlockStructure struct {
	body   atlasBodyStructure
	labels int
	// tolerateOtherLabelArity sends a block of this type written with a
	// DIFFERENT number of labels down the unknown-block path instead of
	// refusing it.
	//
	// One block name carries two meanings under `lint`: Atlas spells a custom
	// rule `rule "hcl" "name" { src = [...] }`, which CE ignores and so does
	// Ptah, and Ptah declares one as `rule "CODE" { match = ... }`, which Ptah
	// runs. The label count is what tells them apart, so the arity mismatch
	// here is not a malformed block -- it is the other spelling
	// (stokaro/ptah#1706).
	tolerateOtherLabelArity bool
	// labeled is the structure of the same name written with the label count
	// it states, where that spelling is another block: `diff "clickhouse" {
	// allow_recreate = true }` beside the unlabeled `diff { skip { ... } }`.
	// Nil means the name takes only the label count above.
	labeled *atlasBlockStructure
}

// checkBlockArityAndUniqueness answers the two block-level shape questions:
// does this block carry the labels its structure declares, and has an
// identically-addressed block already been seen.
//
// It reports handled=true when the block was recorded as ignored and the
// caller should move on to the next one.
func (p atlasParser) checkBlockArityAndUniqueness(
	scope string,
	block *hclsyntax.Block,
	blockStructure atlasBlockStructure,
	structure atlasBodyStructure,
	seen map[string]struct{},
) (bool, error) {
	if len(block.Labels) != blockStructure.labels {
		if blockStructure.tolerateOtherLabelArity && structure.allowUnknownBlocks {
			// The other spelling of this block name; record and skip it
			// exactly as an unrecognized block.
			return true, p.recordIgnoredBlock(scope, block)
		}
		// Label arity is left refusing for now. CE applies the block and
		// ignores the extra labels -- measured -- so this is a known
		// remaining divergence, not the rule above.
		return false, unsupportedBlock(block)
	}
	// A LABELED block type is a collection rather than a singleton: `rule
	// "A"` and `rule "B"` are two different rules, not one block written
	// twice. Keying the duplicate check on the labels as well as the type
	// is what lets a project declare more than one of them, and it changes
	// nothing for the unlabeled blocks -- every other entry in these maps
	// declares zero labels, so their key is still the bare type.
	key := block.Type + "\x00" + strings.Join(block.Labels, "\x00")
	if _, duplicate := seen[key]; duplicate {
		if len(block.Labels) > 0 {
			return false, duplicateLabeledBlock(block)
		}
		return false, unsupportedBlock(block)
	}
	seen[key] = struct{}{}
	return false, nil
}

func atlasEnvBodyStructure() atlasBodyStructure {
	return atlasBodyStructure{
		// "exporter" names the output template --export selects (stokaro/ptah#1620).
		attributes:             []string{"dev", "exclude", "exporter", "for_each", "include", "name", "schemas", "src", "url"},
		allowUnknownAttributes: true,
		allowUnknownBlocks:     true,
		blocks: map[string]atlasBlockStructure{
			// `check "migrate_apply" { drift { ... } }` is the pre-apply drift
			// check [atlasParser.parseCheck] reads. A check with another
			// label, or with no drift block, is tolerated there and reported
			// as ignored; a check written with no label or with two takes the
			// unknown-block path here.
			"check": {
				labels:                  1,
				tolerateOtherLabelArity: true,
				body: atlasBodyStructure{
					allowUnknownAttributes: true,
					allowUnknownBlocks:     true,
					blocks: map[string]atlasBlockStructure{
						"drift": {
							body: atlasBodyStructure{
								attributes:             []string{"exclude", "on_error"},
								allowUnknownAttributes: true,
								allowUnknownBlocks:     true,
							},
						},
					},
				},
			},
			"diff": {
				// `diff "clickhouse" { allow_recreate = true }` in an env
				// merges over the top-level block of the same dialect.
				// [atlasParser.parseDialectDiff] reads it in both places, and
				// reads the policy blocks the unlabeled spelling reads.
				labeled: &atlasBlockStructure{
					labels: 1,
					body: atlasBodyStructure{
						attributes:             []string{"allow_recreate", "materialize_index"},
						allowUnknownAttributes: true,
						allowUnknownBlocks:     true,
						blocks:                 atlasDialectDiffPolicyStructures(),
					},
				},
				body: atlasBodyStructure{
					allowUnknownAttributes: true,
					allowUnknownBlocks:     true,
					blocks:                 atlasDiffPolicyStructures(),
				},
			},
			"format": {
				body: atlasBodyStructure{
					allowUnknownAttributes: true,
					allowUnknownBlocks:     true,
					blocks: map[string]atlasBlockStructure{
						// The two nested bodies tolerate unknown names for the same
						// reason every other body here does: the pinned community
						// binary v1.3.0 decodes only the four template names each
						// one lists and ignores the rest. Measured with
						// `schema inspect --env local`, exit codes read directly
						// from unpiped invocations:
						//
						//	format { migrate { new = "{{ .Name }}" } }  -> 0
						//	format { migrate { hash = { k = "v" } } }   -> 0
						//	format { migrate { frobnicate9 { … } } }    -> 0
						//	format { schema  { fmt = "{{ .Name }}" } }  -> 0
						//	format { migrate { apply = { k = "v" } } }  -> 1  (the control:
						//	                                                 a listed name
						//	                                                 IS decoded)
						//
						// Ptah answered 1 on every tolerated row above, refusing a
						// project file the community binary reads.
						"migrate": {
							body: atlasBodyStructure{
								attributes:             []string{"apply", "diff", "down", "drift", "lint", "status"},
								allowUnknownAttributes: true,
								allowUnknownBlocks:     true,
							},
						},
						"schema": {
							body: atlasBodyStructure{
								attributes:             []string{"apply", "clean", "diff", "inspect"},
								allowUnknownAttributes: true,
								allowUnknownBlocks:     true,
							},
						},
					},
				},
			},
			"lint": {
				body: atlasBodyStructure{
					attributes:             []string{"latest", "log", "review"},
					allowUnknownAttributes: true,
					allowUnknownBlocks:     true,
					blocks: map[string]atlasBlockStructure{
						"concurrent_index": {body: atlasTolerantLeafStructure("error")},
						"condrop":          {body: atlasTolerantLeafStructure("error")},
						"data_depend":      {body: atlasTolerantLeafStructure("error")},
						"destructive":      {body: atlasTolerantLeafStructure("error")},
						"git":              {body: atlasTolerantLeafStructure("base", "dir")},
						"incompatible":     {body: atlasTolerantLeafStructure("error")},
						"nestedtx":         {body: atlasTolerantLeafStructure("error")},
						"non_linear":       {body: atlasTolerantLeafStructure("error", "on_edit")},
						// `naming` is honored -- config/projectconfig/atlas.go
						// parses it and the policy drives both the diagnostics
						// and the exit code. It was missing here, so the walk
						// took it for an unknown block, recorded it in
						// IgnoredConstructs, and the command told the operator
						// their enforced policy "is ignored for Atlas
						// compatibility and has no effect" on the very run it
						// had just failed (stokaro/ptah#3117).
						"naming": {body: atlasNamingStructure()},
						// `rule` is Ptah's own: it declares a lint check rather
						// than configuring one of CE's analyzers
						// (stokaro/ptah#1706). It is listed here so the
						// structure walk treats it as a KNOWN block; left
						// unknown, the tolerated-block path evaluates the whole
						// body, and `match` is a predicate over a statement
						// that does not exist yet -- so a perfectly good rule
						// failed with "there is no function named strcontains".
						"rule": {
							labels:                  1,
							tolerateOtherLabelArity: true,
							body: atlasBodyStructure{
								attributes: []string{
									"applies_to_down", "dialects", "match", "message", "severity", "title",
								},
								allowUnknownAttributes: true,
							},
						},
					},
				},
			},
			// `migration` mirrors `schema` below rather than being a tolerant
			// leaf. It was the leaf spelling that made every nested block under
			// it a refusal, because atlasTolerantLeafStructure leaves
			// allowUnknownBlocks false and carries no blocks map at all.
			// Measured with `schema inspect --env local`:
			//
			//	migration { repo { name = "myrepo" } }   binary 0, Ptah 1
			//	migration { repo { frobnicate9 = "x" } } binary 0, Ptah 1
			//	migration { frobnicate9 { k = "v" } }    binary 0, Ptah 1
			//	migration { repo { name = 1 } }          binary 1  -- `repo` IS
			//	                                         decoded, so the block
			//	                                         needs a parser arm and
			//	                                         not just tolerance
			"migration": {
				body: atlasBodyStructure{
					attributes: []string{
						"baseline",
						"dir",
						"exclude",
						"exec_order",
						"format",
						"lock_timeout",
						"lock_name",
						"skip_lock",
						"revisions_schema",
						"to_version",
						"tx_mode",
					},
					allowUnknownAttributes: true,
					allowUnknownBlocks:     true,
					blocks: map[string]atlasBlockStructure{
						"repo": {
							body: atlasTolerantLeafStructure("name"),
						},
					},
				},
			},
			"schema": {
				body: atlasBodyStructure{
					attributes:             []string{"src"},
					allowUnknownAttributes: true,
					allowUnknownBlocks:     true,
					blocks: map[string]atlasBlockStructure{
						"mode": {
							body: atlasTolerantLeafStructure(
								"funcs",
								"objects",
								"permissions",
								"roles",
								"schemas",
								"tables",
								"triggers",
								"types",
								"views",
							),
							// `mode "clickhouse" { policies = false }` sets the
							// engine's own attributes;
							// [atlasParser.parseEngineSchemaMode] reads it.
							labeled: &atlasBlockStructure{labels: 1, body: atlasTolerantLeafStructure(engineModeAttributes()...)},
						},
						"repo": {
							body: atlasTolerantLeafStructure("name"),
						},
					},
				},
			},
		},
	}
}

// atlasNamingStructure is the `lint { naming { ... } }` policy's shape: a
// default convention, and one optional override per kind of name.
//
// The kinds are the ones the parser routes, so a policy naming a kind Ptah does
// not read is still reported rather than quietly accepted.
func atlasNamingStructure() atlasBodyStructure {
	pattern := atlasBlockStructure{body: atlasTolerantLeafStructure("match", "message")}
	return atlasBodyStructure{
		attributes:             []string{"match", "message", "error"},
		allowUnknownAttributes: true,
		blocks: map[string]atlasBlockStructure{
			"schema":      pattern,
			"table":       pattern,
			"column":      pattern,
			"index":       pattern,
			"foreign_key": pattern,
			"check":       pattern,
		},
	}
}

// withRepoStorage adds the env.migration.repo and env.schema.repo names the
// default surface reads, `url` and `backup`, to what the pinned community
// binary decodes there. A run that leaves them unread, as the strict policy
// does, keeps reporting them as ignored in every env.
func withRepoStorage(structure atlasBodyStructure) atlasBodyStructure {
	structure.blocks = maps.Clone(structure.blocks)
	for _, scope := range []string{"migration", "schema"} {
		block := structure.blocks[scope]
		repo := block.body.blocks["repo"]
		repo.body.attributes = append(slices.Clone(repo.body.attributes), "backup", "url")
		block.body.blocks = maps.Clone(block.body.blocks)
		block.body.blocks["repo"] = repo
		structure.blocks[scope] = block
	}
	return structure
}

func atlasTolerantLeafStructure(attributes ...string) atlasBodyStructure {
	return atlasBodyStructure{
		attributes:             attributes,
		allowUnknownAttributes: true,
	}
}

// atlasStructAttributes maps a tolerance-path scope to the names Atlas CE
// decodes into a STRUCT field of its project type at that scope, when the name
// is written as an ATTRIBUTE (`lint = { ... }`) rather than as a block
// (`lint { ... }`).
//
// CE routes both spellings to the same field. The block spelling configures it;
// the attribute spelling reaches CE's object decoder, which refuses EVERY member
// name -- including the ones the block spelling accepts -- so the only values
// the pinned community binary v1.3.0 takes are an empty object and null. The
// attribute spelling therefore carries no configuration at all: there is nothing
// here for Ptah to implement, only a refusal to reproduce.
//
// Measured on the pinned binary with `schema inspect --env local`, exit codes
// read directly from unpiped invocations:
//
//	lint = {}                   -> 0
//	lint = null                 -> 0
//	lint = { k = "v" }          -> 1  converting cty.Value to *cmdapi.Lint:
//	                                  unsupported attribute "k"
//	lint = { latest = 1 }       -> 1  same message, naming "latest" -- a member
//	                                  the BLOCK spelling accepts at exit 0
//	lint = "x" / 1 / true       -> 1  object or tuple value is required
//	lint = []                   -> 1  a tuple of 5 elements is required
//	lint = [1,2,3,4,5]          -> 1  object or tuple value is required
//	lint = [1,"a",true,2,3]     -> 1  mixed list types used in "lint" attribute
//	lint { latest = 1 }         -> 0  the block spelling, unaffected
//
// No tuple value was found that the binary accepts: a homogeneous one converts
// to a list and is refused, and a heterogeneous one is refused by HCL before the
// decoder sees it. Ptah refuses every tuple, which is the safe direction if some
// tuple the three probes above did not reach were to decode.
//
// The membership is measured name by name and is NOT "every known block type" --
// that reading is wrong in nine places. Within one scope the two sets interleave:
// `lint.git` is decoded but `lint.condrop` is not, `diff.skip` is but
// `diff.concurrent_index` is not, `schema.repo` is but `schema.mode` is not.
// Scope matters too: `format`, `migration` and `schema` are decoded under `env`
// and tolerated at the top level. Each name that is NOT listed was probed with
// the same object value and answered exit 0, alongside a `frobnicate9` nonsense
// control that also answered 0 -- which is what keeps those silences meaningful.
//
// The keys are the scope strings the tolerance-path callers already pass:
// atlasTopLevelScope for the project body, "env" for an env body, the bare
// block names for the container parsers, and the dotted path of the containing
// block for a body reached through evaluateIgnoredBody.
//
// The bare keys are deliberate. `diff` and `lint` are the two blocks that may
// sit at the top level as well as inside `env`, and parseDiff/parseLint serve
// both, so "diff" and "lint" cover both spellings -- measured, both refuse:
//
//	diff { skip = { k = "v" } }  (top level)  -> 1  *cmdapi.SkipChanges
//	lint { git  = { k = "v" } }  (top level)  -> 1  set field "git"
//	diff { concurrent_index = { … } }         -> 0  (control, same scope)
//	lint { condrop = { … } }                  -> 0  (control, same scope)
//
// "format" and "env.schema" are NOT the same case, which is why only one of
// them carries the env prefix. A top-level `format` or `schema` block is not
// decoded into those structures by the pinned binary and is not collected by
// collectAtlasTopBlock either, so it never reaches these parsers:
//
//	format { schema = { k = "v" } }  (top level)  -> 0 on both
//	schema { repo   = { k = "v" } }  (top level)  -> 0 on both
//
// Labelling every nested row "top level and env alike" would therefore
// over-claim by two scopes.
//
// `env.migration` carries `repo` for the same reason `env.schema` does, and it
// was measured the same way. `env.migration` is the scope, not `migration`: a
// TOP-LEVEL `migration` block is not decoded into that structure by the pinned
// binary and is not collected by collectAtlasTopBlock either, so the bare key
// would over-claim exactly as a bare `format` or `schema` key would:
//
//	env { migration { repo = { k = "v" } } }  -> 1  set field "repo": converting
//	                                                cty.Value to *cmdapi.Repo
//	env { migration { repo = {} } }           -> 0
//	env { migration { repo = null } }         -> 0
//	env { migration { frobnicate9 = {…} } }   -> 0  (control, same block)
//	migration { repo = { k = "v" } }  (top level)  -> 0
//
// The two `test` rows are the names CE decodes INSIDE a block both binaries
// drop whole. `test` is not implemented by either side -- the pinned binary
// ignores the block and so does Ptah -- but CE still runs its object decoder on
// `schema` and `migrate` within it, so a malformed value is exit 1 there while
// the block around it has no effect at all:
//
//	test { schema = { q = "v" } }   (top level and env alike)  -> 1
//	test { schema = {} }                                       -> 0
//	test { schema = null }                                     -> 0
//	test { schema = "x" / 17 / [1,2] }                         -> 1
//	test { migrate = { q = "v" } }                             -> 1
//	test { schema "s" { src = ["file://t.hcl"] } }             -> 0  (the block
//	                                                                 spelling)
//	test { frobnicate9 = { q = "v" } }                         -> 0  (control)
//	schema = { q = "v" }  (top level, outside `test`)          -> 0  (control)
//
// Both spellings are listed rather than folded into one bare `test` key,
// because the scope a dropped block reaches this table with is the path it
// actually sits at.
var atlasStructAttributes = map[string][]string{
	atlasTopLevelScope:           {"diff", "lint", "test"},
	"env":                        {"diff", "format", "lint", "migration", "schema", "test"},
	"diff":                       {"skip"},
	"format":                     {"migrate", "schema"},
	"lint":                       {"git"},
	"env.migration":              {"repo"},
	"env.schema":                 {"repo"},
	atlasTopLevelScope + ".test": {"migrate", "schema"},
	"env.test":                   {"migrate", "schema"},
}

// atlasLeafValueKind is the value shape a name in [atlasDecodedLeafAttributes]
// requires.
type atlasLeafValueKind uint8

const (
	atlasLeafBool atlasLeafValueKind = iota
	atlasLeafString
	atlasLeafStringList
	// atlasLeafBlockOnly is the kind for a name CE decodes from BLOCKS only.
	// It differs from [atlasStructAttributes] in the one shape that separates
	// them: an empty object satisfies a struct-valued name and does not satisfy
	// this one, because CE never runs an object decoder for it at all.
	atlasLeafBlockOnly
)

// want is the phrasing [wrongValueType] appends, kept identical to the wording
// the acted-on siblings already produce -- `drop_schema` answers "must be a
// bool", `log` answers "must be a string" and `env.exclude` answers "must be a
// list of strings", so a tolerated name in the same file reads the same way.
func (k atlasLeafValueKind) want() string {
	switch k {
	case atlasLeafString:
		return "a string"
	case atlasLeafStringList:
		return "a list of strings"
	case atlasLeafBlockOnly:
		return "a block"
	default:
		return "a bool"
	}
}

// accepts reports whether value is one the pinned community binary takes
// for this kind. A null value never reaches here: the caller returns first,
// because null is accepted for every kind in the table.
func (k atlasLeafValueKind) accepts(value cty.Value) bool {
	switch k {
	case atlasLeafString:
		return value.Type() == cty.String
	case atlasLeafStringList:
		return atlasStringListValue(value)
	case atlasLeafBlockOnly:
		return false
	default:
		return value.Type() == cty.Bool
	}
}

// atlasStringListValue reports whether value is a collection of strings.
//
// A SET is accepted alongside a tuple and a list because the pinned binary
// accepts one: `include = toset(["a", "b"])` and
// `migration { exclude = toset(["a", "b"]) }` both exit 0 there, and both exit 0
// on Ptah today. Refusing a set here would trade one divergence for another.
// An object is refused even when empty -- `include = {}` is exit 1 on that
// binary -- which is why the type test is written as an allow-list rather than
// as [cty.Value.CanIterateElements], which an object also satisfies.
//
// A null ELEMENT is refused. It has to be tested for separately, because a null
// carries the type it was declared with: the element of a `list(string)`
// variable holding ["public.t1", null] answers cty.String to Type() and so
// walked through the gate below, while the same list written literally as
// `["public.t1", null]` carries cty.DynamicPseudoType and did not. Measured on
// the pinned binary, `schema inspect --env local`, exit codes read directly
// from unpiped invocations, with `variable "tables" { type = list(string),
// default = ["public.t1", null] }`:
//
//	env { include = var.tables }                    -> 1
//	env { migration { exclude = var.tables } }      -> 1
//	env { include = toset(["public.t1", var.s]) }   -> 1
//
// each with `cannot read attribute … as string list: null value is not
// allowed`, where var.s is a null of string type.
//
// All three were exit 0 on Ptah before this test, which is a rule (a) hole: the
// set spelling reaches the same place, so the test is on the element rather
// than on the collection kind.
//
// The null test on the collection itself is unreachable from
// [checkAtlasDecodedLeafAttribute], which returns on a null before asking --
// null IS accepted for every kind in the table. It is here because
// [cty.Value.ElementIterator] panics on a null collection and this function
// must not depend on its caller to stay safe.
func atlasStringListValue(value cty.Value) bool {
	valueType := value.Type()
	if !valueType.IsTupleType() && !valueType.IsListType() && !valueType.IsSetType() {
		return false
	}
	if value.IsNull() {
		return false
	}
	for it := value.ElementIterator(); it.Next(); {
		if _, item := it.Element(); item.IsNull() || item.Type() != cty.String {
			return false
		}
	}
	return true
}

// atlasDecodedLeafAttributes maps a tolerance-path scope to the names Atlas CE
// decodes into a NON-STRUCT field of its project type -- a bool, a string, a
// list of strings, or a field it fills from blocks only. These are names Ptah
// does not act on, so they reach the tolerance path, but whose value the pinned
// community binary v1.3.0 still type-checks before any command runs. Tolerating
// the name is right; tolerating any value for it is a rule (a) violation, and
// that is what this table closes.
//
// It is the non-struct counterpart of [atlasStructAttributes] and is consulted
// from the same place -- [checkAtlasToleratedValue] -- so a name is answered
// once for every scope that reaches it rather than once per parser arm.
//
// Measured on the pinned binary with `schema inspect --env local`, exit codes
// read directly from unpiped invocations:
//
//	diff { skip { drop_column = true } }        -> 0
//	diff { skip { drop_column = null } }        -> 0
//	diff { skip { drop_column = "true" } }      -> 1  value of attr "drop_column"
//	                                                  cannot be read as bool
//	diff { skip { drop_column = 1 } }           -> 1  same message
//	diff { skip { drop_column = [true] } }      -> 1  same message
//	diff { skip { drop_column = { k = "v" } } } -> 1  same message
//	diff { skip { frobnicate9 = { k = "v" } } } -> 0  (control, same block)
//	lint { review = "ALWAYS" }                  -> 0
//	lint { review = null }                      -> 0
//	lint { review = 1 }                         -> 1  value of attr "review"
//	                                                  cannot be read as string
//	lint { frobnicate9 = { k = "v" } }          -> 0  (control, same block)
//
// null is accepted for every kind, which is why the check below returns before
// comparing shapes on a null value. That includes the block-only kind:
// `env = null` at the top level is exit 0 on the pinned binary while `env = {}`
// is exit 1.
//
// The `diff.skip` membership is exactly {add,modify,drop} x {schema, table,
// column, index, foreign_key}. That is measured name by name and is NOT "every
// object kind": add/modify/drop probed against view, func, trigger, proc, type,
// sequence, check, comment, role, policy, extension and domain all answer 0 on
// the pinned binary, alongside the frobnicate9 control that also answers 0 --
// which is what keeps those silences meaningful. `drop_schema` and `drop_table`
// are absent here because Ptah acts on them, so they never reach the tolerance
// path; they are the in-block positive control that the probe fires at all.
//
// The `diff.skip` and `lint` keys are bare rather than env-prefixed because
// parseDiffSkip and parseLintAttr each serve a top-level block and an env
// block, and both spellings were measured to refuse:
//
//	diff { skip { drop_column = { k = "v" } } }  (top level)  -> 1
//	lint { review = 1 }                          (top level)  -> 1
//
// `env.migration` below is env-prefixed for the opposite measured reason, the
// same one that keeps `env.schema` out of [atlasStructAttributes]' bare keys.
var atlasDecodedLeafAttributes = map[string]map[string]atlasLeafValueKind{
	// `env` written as an ATTRIBUTE at the top level. CE fills that field from
	// env BLOCKS and decodes no value spelling for it at all, so null is the
	// only value it takes -- an empty object is refused, which is what keeps
	// this out of [atlasStructAttributes] rather than being one more row there:
	//
	//	env = null            -> 0
	//	env = {}              -> 1  }
	//	env = { q = "v" }     -> 1  }
	//	env = "x"             -> 1  } schemahcl: failed reading spec as
	//	env = 17              -> 1  } *cmdapi.Project
	//	env = true            -> 1  }
	//	env = []              -> 1  }
	//	env = ["a"]           -> 1  }
	//	env = [{}]            -> 1  }
	//	env = [{ name = "x" }] -> 1 }
	//	frobnicate9 = { q = "v" }  (top level)  -> 0  (control, same body)
	//
	// The env BLOCK spelling is unaffected: every fixture above carries a real
	// `env "local"` block and the binary reads it.
	atlasTopLevelScope: {
		"env": atlasLeafBlockOnly,
	},
	// `drop_column` and `drop_index` are NOT here, for the reason the
	// `baseline` note below gives: [atlasParser.parseDiffSkip] decodes both, so
	// a row here would state a rule nothing applies. `drop_table` and
	// `drop_schema` are absent for the same reason.
	//
	// What is left is the Atlas names Ptah's diff policy models no change kind
	// for. They stay type-checked and reported, because a policy Ptah cannot
	// apply has to be visible rather than silently accepted
	// (stokaro/ptah#3111).
	"diff.skip": {
		"add_column":         atlasLeafBool,
		"add_foreign_key":    atlasLeafBool,
		"add_index":          atlasLeafBool,
		"add_schema":         atlasLeafBool,
		"add_table":          atlasLeafBool,
		"drop_foreign_key":   atlasLeafBool,
		"modify_column":      atlasLeafBool,
		"modify_foreign_key": atlasLeafBool,
		"modify_index":       atlasLeafBool,
		"modify_schema":      atlasLeafBool,
		"modify_table":       atlasLeafBool,
	},
	"lint": {
		"review": atlasLeafString,
	},
	// `baseline` is NOT here. `migrate apply` acts on it, so it is decoded in
	// [atlasParser.parseMigration] instead (stokaro/ptah#934 item 5a). A decoded
	// name must not also sit in this table: the tolerance path never reaches it,
	// and a stale row here would state a rule nothing applies.
	//
	// The malformed arm keeps the same exit code and the same message, because
	// [atlasParser.nullableStringAttr] ends in the same [wrongValueType] call
	// this table's string kind makes:
	//
	//	migration { baseline = [1,2] }  (env)  binary 1, Ptah 1  must be a string
	//
	// `exclude` sits in the same block and is a list rather than a string. It is
	// the sibling of `env.exclude`, which Ptah does implement; the `migration`
	// spelling has no Ptah behavior, so it is type-checked and left reported as
	// having no effect:
	//
	//	migration { exclude = null }              (env)        -> 0
	//	migration { exclude = [] }                (env)        -> 0
	//	migration { exclude = ["a", "b"] }        (env)        -> 0
	//	migration { exclude = toset(["a","b"]) }  (env)        -> 0
	//	migration { exclude = {} }                (env)        -> 1  }
	//	migration { exclude = { k = "v" } }       (env)        -> 1  } schemahcl:
	//	migration { exclude = "public.t1" }       (env)        -> 1  } field is of
	//	migration { exclude = 17 }                (env)        -> 1  } type slice
	//	migration { exclude = true }              (env)        -> 1  } but attr
	//	migration { exclude = [1, 2] }            (env)        -> 1  } "exclude"
	//	migration { exclude = ["a", null] }       (env)        -> 1  } is type: …
	//	migration { frobnicate9 = { k = "v" } }   (env)        -> 0  (control)
	//	migration { exclude = { k = "v" } }       (top level)  -> 0  }
	//	schema    { exclude = { k = "v" } }       (env)        -> 0  } scope
	//	lint      { exclude = { k = "v" } }       (env)        -> 0  } controls
	//	repo      { exclude = { k = "v" } }       (env.migration) -> 0  }
	"env.migration": {
		"exclude": atlasLeafStringList,
	},
}

// checkAtlasDecodedLeafAttribute applies the rule on
// [atlasDecodedLeafAttributes] to an already-evaluated value, for the same
// reason [checkAtlasStructAttribute] takes one: the check has to run on the
// tolerance path, per selected env, after `var`, `local` and `data` are in the
// evaluation context.
func checkAtlasDecodedLeafAttribute(
	scope, name string,
	attr *hclsyntax.Attribute,
	value cty.Value,
) error {
	kind, decoded := atlasDecodedLeafAttributes[scope][name]
	if !decoded || value.IsNull() {
		return nil
	}
	if kind.accepts(value) {
		return nil
	}
	return wrongValueType(name, attr, kind.want())
}

// checkAtlasToleratedValue is the single place both value rules are asked, so a
// scope that reaches the tolerance path gets both answers or neither.
//
// It exists because the top-level body does not run through
// [atlasParser.tolerateUnknownAttr] -- it evaluates its own attributes so that
// an evaluation failure is reported before any block is collected -- and asking
// one rule there and both rules everywhere else is how the top-level `env`
// attribute stayed unchecked while its siblings were closed.
func checkAtlasToleratedValue(
	scope, name string,
	attr *hclsyntax.Attribute,
	value cty.Value,
) error {
	if atlasStructAttribute(scope, name) {
		if err := checkAtlasStructAttribute(name, attr, value); err != nil {
			return err
		}
	}
	return checkAtlasDecodedLeafAttribute(scope, name, attr, value)
}

// atlasTopLevelScope is the scope of the project file's own body. It is not ""
// by accident: the tolerance path never passes an empty scope, so the top level
// cannot collide with a block scope.
const atlasTopLevelScope = "<project>"

// atlasStructAttribute reports whether a name is one CE decodes into a struct at
// the given scope.
func atlasStructAttribute(scope, name string) bool {
	return slices.Contains(atlasStructAttributes[scope], name)
}

// checkAtlasStructAttribute applies the rule on [atlasStructAttributes] to an
// already-evaluated value.
//
// It takes the value rather than the attribute because every caller has already
// evaluated the expression: the evaluation failure has to be reported as such,
// and it has to happen on the tolerance path, which runs per SELECTED env after
// `var`, `local` and `data` are in the context. Checking earlier -- in the
// structure validator -- refused `lint = local.x` in the selected env and
// `lint = missing.value` in an env the command never selects, both of which the
// pinned binary accepts at exit 0.
func checkAtlasStructAttribute(name string, attr *hclsyntax.Attribute, value cty.Value) error {
	if emptyAtlasStructValue(value) {
		return nil
	}
	return wrongValueType(name, attr, "a block, or an empty object")
}

// emptyAtlasStructValue reports whether value is one of the two shapes the
// pinned community binary accepts for a struct-valued name written as an
// attribute: null, or an object with no members.
func emptyAtlasStructValue(value cty.Value) bool {
	if value.IsNull() {
		return true
	}
	typ := value.Type()
	return typ.IsObjectType() && len(typ.AttributeTypes()) == 0
}

func (p atlasParser) validateAtlasEnvStructures(envs []atlasEnvBlock) error {
	structure := atlasEnvBodyStructure()
	if !p.ignoreRepoStorage {
		structure = withRepoStorage(structure)
	}
	for _, env := range envs {
		if err := p.validateAtlasBodyStructure("env", env.block.Body, structure); err != nil {
			return err
		}
	}
	return nil
}

// scope is the dotted path of body within atlas.hcl ("env", "env.schema", ...).
// It is what lets the unknown-name tolerance stay clear of the handful of names
// Atlas CE really does decode -- see ceEnforcedConstructs.
func (p atlasParser) validateAtlasBodyStructure(scope string, body *hclsyntax.Body, structure atlasBodyStructure) error {
	// This validator, not the per-block parsers, is what refuses an unknown
	// name anywhere under `env` -- it runs first and recurses, so relaxing the
	// parsers' own switch defaults would have changed nothing here.
	// Nothing here evaluates an expression. This pass runs before the evaluation
	// context carries `var` and `local`, and it runs for EVERY env including the
	// unselected ones, so a value check here would refuse `lint = local.x` in the
	// selected env and `lint = missing.value` in an env the command never uses --
	// both exit 0 on the pinned binary. Value rules belong on the tolerance path,
	// which runs per selected env after the context is built. See
	// [atlasStructAttributeRule].
	if err := p.validateAtlasBodyAttributes(scope, body, structure); err != nil {
		return err
	}

	seen := make(map[string]struct{})
	for _, block := range body.Blocks {
		blockStructure, ok := structure.blocks[block.Type]
		// Only the selected environment interprets test and script sources.
		if p.usesDedicatedBlockParser(scope, block) {
			continue
		}
		if scope == "env.lint" && p.strictLint && block.Type == "non_linear" {
			ok = false
		}
		if !ok && strings.HasPrefix(scope, "env.lint.") && p.deferredLintOption(strings.TrimPrefix(scope, "env.lint."), block) {
			continue
		}
		if !ok {
			if !structure.allowUnknownBlocks {
				// The leaf bodies -- everything built by
				// [atlasTolerantLeafStructure] -- are the only ones that reach
				// this arm, and they refuse every nested block. That is a known
				// remaining divergence in the loud direction, like the label
				// arity below: measured with `schema inspect --env local`, exit
				// codes read directly from unpiped invocations, the pinned
				// community binary v1.3.0 answers 0 for all 21 scope-and-leaf
				// pairs (`skip` and `concurrent_index` under either spelling of
				// `diff`; the seven analyzer bodies and `git` under either
				// spelling of `lint`; `mode` and `repo` under `env.schema`;
				// `repo` under `env.migration`). Refusing keeps a misspelled
				// policy body from being dropped in silence and can never
				// accept a file that binary rejects, so it is not the rule (a)
				// direction. The container bodies around them tolerate an
				// unknown block, which is why this arm is not reached for them.
				//
				// Only the `env` spellings reach this arm at all: this
				// validator walks env bodies. The top-level `diff` and `lint`
				// spellings answer the same rule inside their parsers, where
				// each leaf ends with a refusal of block.Body.Blocks[0], so a
				// change here needs the parser half changed with it.
				return unsupportedBlock(block)
			}
			if err := p.recordIgnoredBlock(scope, block); err != nil {
				return err
			}
			continue
		}
		if labeled := blockStructure.labeled; labeled != nil && len(block.Labels) == labeled.labels {
			blockStructure = *labeled
		}
		handled, err := p.checkBlockArityAndUniqueness(scope, block, blockStructure, structure, seen)
		if err != nil {
			return err
		}
		if handled {
			continue
		}
		if err := p.validateAtlasBodyStructure(scope+"."+block.Type, block.Body, blockStructure.body); err != nil {
			return err
		}
	}
	return nil
}

func (p atlasParser) validateAtlasBodyAttributes(scope string, body *hclsyntax.Body, structure atlasBodyStructure) error {
	for _, name := range sortedAttributeNames(body.Attributes) {
		if slices.Contains(structure.attributes, name) {
			continue
		}
		if !structure.allowUnknownAttributes {
			return unsupportedAttr(name, body.Attributes[name])
		}
		if scope == "env" && atlasEnvSchemaVariable(name) {
			continue
		}
		if err := p.recordIgnoredAttr(scope, name, body.Attributes[name]); err != nil {
			return err
		}
	}
	return nil
}

// atlasDiffPolicyStructures returns the structure of the policy blocks a diff
// block holds, labeled or not: [atlasParser.diffPolicyBlocks] reads the same
// names in both spellings.
var atlasGuardedSkipAttributes = [...]string{
	"add_schema", "modify_schema", "add_table", "modify_table", "add_column", "modify_column", "add_index", "modify_index",
	"add_foreign_key", "modify_foreign_key", "drop_foreign_key",
}

var atlasDiffSkipAttributes = slices.Concat([]string{"drop_schema", "drop_table", "drop_column", "drop_index"}, atlasGuardedSkipAttributes[:])

func atlasDiffPolicyStructures() map[string]atlasBlockStructure {
	policies := map[string]atlasBlockStructure{
		"concurrent_index": {
			body: atlasBodyStructure{
				attributes:             []string{"add", "create", "drop"},
				allowUnknownAttributes: true,
			},
		},
		"skip": {
			body: atlasBodyStructure{
				// The names [atlasParser.parseDiffSkip] decodes. One
				// list, because an env-scoped diff block and a top-level
				// one must recognize the same set: with two, drop_column
				// set inside an env reads as having no effect while the
				// identical top-level block acts on it (stokaro/ptah#3111).
				attributes:             atlasDiffSkipAttributes,
				allowUnknownAttributes: true,
			},
		},
	}
	for name, fields := range statementDiffFields(&DiffConfig{}) {
		policies[name] = atlasBlockStructure{body: atlasTolerantLeafStructure(slices.Sorted(maps.Keys(fields))...)}
	}
	return policies
}

// These blocks have a dedicated parser for their nested expressions.
func (p atlasParser) usesDedicatedBlockParser(scope string, block *hclsyntax.Block) bool {
	switch scope {
	case "env":
		switch block.Type {
		case "hook":
			return len(block.Labels) > 0 && block.Labels[0] == "sql"
		case "data":
			return true
		case "test", "script", "security":
			return !p.ignoreTests
		}
	case "env.check":
		return applyRuleKind(block.Type)
	case "env.lint":
		return !p.strictLint && selectedLintPolicy(block.Type)
	}
	return false
}
