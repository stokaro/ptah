#!/usr/bin/env bash
# Proves check-architecture-boundaries.sh fails on each shape it forbids.
#
# The gate passes on the tree as it stands, and a gate whose only observed
# result is "pass" is indistinguishable from one that examines nothing.
# stokaro/ptah#1344 requires an inverse control for exactly that reason: an
# invariant that has never been seen fail is not accepted as evidence.
#
# Defects are introduced in a throwaway copy of tracked source files. Each
# refusal must name the rule the defect breaks, and is followed by a
# repaired-tree control. A comment that names a forbidden construction must
# remain accepted.
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
work_dir="$(mktemp -d "${TMPDIR:-/tmp}/ptah-boundaries-selftest.XXXXXX")"
trap 'rm -rf "$work_dir"' EXIT INT TERM

tree="$work_dir/tree"
git -C "$repo_root" worktree list >/dev/null 2>&1
mkdir -p "$tree"
# A copy rather than a worktree: the defects below must never reach a branch.
git -C "$repo_root" ls-files -z | tar -C "$repo_root" --null -T - -cf - | tar -C "$tree" -xf -
git -C "$tree" init --quiet
gate_output="$work_dir/gate.out"

# stage makes the copy's index list every file in the copy. The gate reads the
# index as well as the files: git ls-files picks the packages the dialect-name
# rule measures, so a planted package the index does not list is a package that
# rule never reads. --force adds ignored files too, as the repository tracks
# cmd/integration-test although .gitignore names it.
stage() {
	if ! git -C "$tree" add --all --force . >/dev/null; then
		echo "check-architecture-boundaries-selftest: cannot stage the copy" >&2
		exit 1
	fi
}

run_gate() {
	stage
	(cd "$tree" && bash scripts/check-architecture-boundaries.sh) >"$gate_output" 2>&1
}

# require_refusal requires the gate to refuse the tree and to print every line
# given after the description: the rule the defect breaks, and the finding in
# the package the defect was planted in. A refusal for another reason, a defect
# that no longer compiles among them, says nothing about that rule, and another
# package of the same rule reaching the defect says nothing about this one.
require_refusal() {
	local what="$1" message
	shift
	if run_gate; then
		echo "check-architecture-boundaries-selftest: the gate ACCEPTED $what" >&2
		exit 1
	fi
	for message in "$@"; do
		if ! grep -qF -- "$message" "$gate_output"; then
			echo "check-architecture-boundaries-selftest: the gate refused $what without reporting: $message" >&2
			cat "$gate_output" >&2
			exit 1
		fi
	done
	refusals=$((refusals + 1))
}

# accepted holds the git tree id of every tree the gate accepted. The gate reads
# the copy's files and its index. Each gate run stages every file first, so the
# id covers both, and nothing else the gate reads changes during this script.
# So the gate accepts a tree it accepted before. Most controls below
# repair a defect and so restore a tree, and each such control is a lookup
# instead of one more type check of the whole module. A tree with any other
# content, a file a fixture left behind included, runs the gate.
accepted=" "
refusals=0
acceptances=0
reused=0

tree_id() {
	stage
	git -C "$tree" write-tree
}

require_acceptance() {
	local what="$1" id
	if ! id="$(tree_id)" || [[ -z "$id" ]]; then
		echo "check-architecture-boundaries-selftest: no tree id for $what" >&2
		exit 1
	fi
	acceptances=$((acceptances + 1))
	if [[ "$accepted" == *" $id "* ]]; then
		reused=$((reused + 1))
		return
	fi
	if ! run_gate; then
		echo "check-architecture-boundaries-selftest: the gate REFUSED $what" >&2
		cat "$gate_output" >&2
		exit 1
	fi
	accepted+="$id "
}

# require_untracked_acceptance requires the gate to accept the tree while the
# file given, which carries a defect, stays out of the index. The gate counts
# what tracked files declare, so an untracked file changes nothing.
require_untracked_acceptance() {
	local what="$1" file="$2"
	stage
	if ! git -C "$tree" rm --cached --quiet -- "$file"; then
		echo "check-architecture-boundaries-selftest: cannot take $file out of the index" >&2
		exit 1
	fi
	if ! (cd "$tree" && bash scripts/check-architecture-boundaries.sh) >"$gate_output" 2>&1; then
		echo "check-architecture-boundaries-selftest: the gate REFUSED $what" >&2
		cat "$gate_output" >&2
		exit 1
	fi
	acceptances=$((acceptances + 1))
}

require_acceptance "the unmodified tree"

# 1. A new forbidden import on a rule recorded at zero. This is the case the
#    gate must catch outright rather than tolerate against a baseline.
target="$tree/migration/planner/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package planner

import _ "ptah.run/migration/migrator"
GO
require_refusal "planning importing versioned execution" \
	'rule "pipeline-imports-execution" grew' \
	'    migration/planner imports migration/migrator'
rm -f "$target"
require_acceptance "the repaired tree"

# 1a. The same import in a file git does not track, such as a scratch file or
#     one a branch has not added yet, changes nothing (stokaro/ptah#7406). The
#     same file staged is refused, so the acceptance is the index's doing.
target="$tree/migration/planner/boundaries_selftest_untracked.go"
cat >"$target" <<'GO'
package planner

import _ "ptah.run/migration/migrator"
GO
require_untracked_acceptance "planning importing versioned execution from an untracked file" "$target"
require_refusal "the same file once it is staged" \
	'rule "pipeline-imports-execution" grew' \
	'    migration/planner imports migration/migrator'
rm -f "$target"
require_acceptance "the repaired tree"

# 2. A new forbidden import on a rule that already carries debt. A ratchet that
#    only checked the zero rules would pass this.
target="$tree/core/goschema/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package goschema

import _ "ptah.run/internal/sqlschema"
GO
require_refusal "the canonical model taking one more pipeline import" \
	'rule "model-imports-pipeline" grew' \
	'    core/goschema imports internal/sqlschema'
rm -f "$target"
require_acceptance "the repaired tree"

# 3. A source-description construction inside a planner.
target="$tree/internal/planner/dialects/sqlite/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package sqlite

import "ptah.run/core/schemamodel"

func boundariesSelftestDefect() *schemamodel.Database {
	return &schemamodel.Database{}
}
GO
require_refusal "a planner constructing a source schema description" \
	'rule "pipeline-builds-source-description" grew' \
	'    internal/planner/dialects/sqlite constructs core/schemamodel.Database'
rm -f "$target"
require_acceptance "the repaired tree"

# 3a. The same construction through a type alias, and as an element of a slice of
#     pointers. The type checker records neither as the named type itself.
cat >"$target" <<'GO'
package sqlite

import "ptah.run/core/schemamodel"

type boundariesSelftestAlias = schemamodel.Database

func boundariesSelftestDefect() *schemamodel.Database {
	return &boundariesSelftestAlias{}
}
GO
require_refusal "a planner constructing a source schema description through an alias" \
	'rule "pipeline-builds-source-description" grew' \
	'    internal/planner/dialects/sqlite constructs core/schemamodel.Database'
cat >"$target" <<'GO'
package sqlite

import "ptah.run/core/schemamodel"

func boundariesSelftestDefect() []*schemamodel.Database {
	return []*schemamodel.Database{{}}
}
GO
require_refusal "a planner constructing a source schema description in a slice of pointers" \
	'rule "pipeline-builds-source-description" grew' \
	'    internal/planner/dialects/sqlite constructs core/schemamodel.Database'
rm -f "$target"
require_acceptance "the repaired tree"

# 4. An IMPROVEMENT must also fail, until it is recorded. A ceiling nobody
#    lowers is not a ratchet: leaving the old number would let the debt return
#    to it with the gate green the whole way.
baseline="$tree/docs/architecture_boundaries.json"
cp "$baseline" "$work_dir/baseline.orig"
python3 -c "import json,sys; p=sys.argv[1]; d=json.load(open(p)); d['rules']['model-imports-pipeline']+=1; json.dump(d,open(p,'w'),indent=2)" "$baseline"
require_refusal "recorded debt higher than the tree's" \
	'rule "model-imports-pipeline" fell'
cp "$work_dir/baseline.orig" "$baseline"
require_acceptance "the restored baseline"

# 5. The inverse of case 3, and the reason this gate reads types rather than
#    text: the same spelling inside a DOC COMMENT is not a construction, and
#    must not be counted. A search for the type name reports it as one.
target="$tree/internal/planner/dialects/sqlite/boundaries_selftest_comment.go"
cat >"$target" <<'GO'
package sqlite

// boundariesSelftestComment shows a caller how to build a description:
//
//	described := &schemamodel.Database{}
//
// which is prose, not a construction site.
func boundariesSelftestComment() {}
GO
require_acceptance "a doc comment that merely names the type"
rm -f "$target"

# Provider isolation is transitive. A compilable helper must not smuggle a
# concrete feature into the public contract's dependency graph.
mkdir -p "$tree/feature/boundaryfixture" "$tree/internal/boundaryfixture"
cat >"$tree/feature/boundaryfixture/feature.go" <<'GO'
package boundaryfixture
GO
cat >"$tree/internal/boundaryfixture/bridge.go" <<'GO'
package boundaryfixture

import _ "ptah.run/feature/boundaryfixture"
GO
cat >"$tree/engine/boundaries_selftest_defect.go" <<'GO'
package engine

import _ "ptah.run/internal/boundaryfixture"
GO
require_refusal "a provider contract transitively linking a concrete feature" \
	'rule "provider-contracts-import-implementation" grew' \
	'    engine links ptah.run/feature/boundaryfixture'
rm -f "$tree/engine/boundaries_selftest_defect.go"
require_acceptance "the repaired provider contract"

# Captured parents are contracts too. They must remain usable by an external
# provider without importing concrete features through common model helpers.
cat >"$tree/core/schemacapture/boundaries_selftest_defect.go" <<'GO'
package schemacapture

import _ "ptah.run/internal/boundaryfixture"
GO
require_refusal "captured parent contracts transitively linking a concrete feature" \
	'rule "provider-contracts-import-implementation" grew' \
	'    core/schemacapture links ptah.run/feature/boundaryfixture'
rm -f "$tree/core/schemacapture/boundaries_selftest_defect.go"
require_acceptance "the repaired parent contract"

# Contextual feature planning must remain independent from target owners too.
cat >"$tree/core/featureplan/boundaries_selftest_defect.go" <<'GO'
package featureplan

import _ "ptah.run/internal/boundaryfixture"
GO
require_refusal "feature planning contracts transitively linking a concrete feature" \
	'rule "provider-contracts-import-implementation" grew' \
	'    core/featureplan links ptah.run/feature/boundaryfixture'
rm -f "$tree/core/featureplan/boundaries_selftest_defect.go"
require_acceptance "the repaired feature planning contract"

# Validation is a provider contract, independent from concrete owners.
cat >"$tree/core/schemavalidation/boundaries_selftest_defect.go" <<'GO'
package schemavalidation

import _ "ptah.run/internal/boundaryfixture"
GO
require_refusal "schema validation contracts transitively linking a concrete feature" \
	'rule "provider-contracts-import-implementation" grew' \
	'    core/schemavalidation links ptah.run/feature/boundaryfixture'
rm -f "$tree/core/schemavalidation/boundaries_selftest_defect.go"
require_acceptance "the repaired validation contract"

# A consumer must use its caller's renderer, including through helper packages.
mkdir -p "$tree/internal/renderboundaryfixture" "$tree/engine/builtinlookalike"
cat >"$tree/internal/renderboundaryfixture/bridge.go" <<'GO'
package renderboundaryfixture

import _ "ptah.run/engine/builtin"
GO
cat >"$tree/internal/genexprprobe/boundaries_selftest_defect.go" <<'GO'
package genexprprobe

import _ "ptah.run/internal/renderboundaryfixture"
GO
require_refusal "a rendering consumer transitively linking a built-in factory" \
	'rule "renderer-consumers-import-builtins" grew' \
	'    internal/genexprprobe links ptah.run/engine/builtin'

# A similar package name is not the forbidden package or one of its children.
cat >"$tree/engine/builtinlookalike/empty.go" <<'GO'
package builtinlookalike
GO
cat >"$tree/internal/renderboundaryfixture/bridge.go" <<'GO'
package renderboundaryfixture

import _ "ptah.run/engine/builtinlookalike"
GO
require_acceptance "a consumer dependency with a similar package name"
rm -f "$tree/internal/genexprprobe/boundaries_selftest_defect.go"
require_acceptance "the repaired rendering consumer"

# The neutral layer links no concrete owner, through any chain of imports.
# core/astbuilder is clean and outside every provider contract's graph, so this
# rule alone can refuse it.
cat >"$tree/core/astbuilder/boundaries_selftest_defect.go" <<'GO'
package astbuilder

import _ "ptah.run/internal/boundaryfixture"
GO
require_refusal "a neutral package transitively linking a concrete feature" \
	'rule "neutral-packages-link-owners" grew' \
	'    core/astbuilder links feature/boundaryfixture'
rm -f "$tree/core/astbuilder/boundaries_selftest_defect.go"
require_acceptance "the repaired neutral package"

# A source frontend in the neutral layer must not link an owner either.
# core/goschema carried owner debt until stokaro/ptah#4140 took the rule to
# zero, so no package carries any now; the case stays as a refusal in a second
# import graph, apart from core/astbuilder's.
cat >"$tree/core/goschema/boundaries_selftest_defect.go" <<'GO'
package goschema

import _ "ptah.run/internal/boundaryfixture"
GO
require_refusal "a source frontend linking an owner" \
	'rule "neutral-packages-link-owners" grew' \
	'    core/goschema links feature/boundaryfixture'
rm -f "$tree/core/goschema/boundaries_selftest_defect.go"
require_acceptance "the repaired source frontend"

# Go annotation export consumes selected encoders. Concrete owner imports in
# its tests are valid fixtures; production imports must fail the owner rule.
target="$tree/internal/convert/goschematogo/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package goschematogo

import _ "ptah.run/feature/boundaryfixture"
GO
require_refusal "Go annotation export directly linking a concrete feature" \
	'rule "neutral-packages-link-owners" grew' \
	'    internal/convert/goschematogo links feature/boundaryfixture'
rm -f "$target"
require_acceptance "the repaired Go annotation writer"

# Moving the owner import behind an internal helper must not evade the rule.
cat >"$target" <<'GO'
package goschematogo

import _ "ptah.run/internal/boundaryfixture"
GO
require_refusal "Go annotation export transitively linking a concrete feature" \
	'rule "neutral-packages-link-owners" grew' \
	'    internal/convert/goschematogo links feature/boundaryfixture'
rm -f "$target"
require_acceptance "the repaired Go annotation writer's import graph"

# Cleanup checks selected owners through the annotation contract too.
target="$tree/internal/goannotationcleanup/boundaries_selftest_defect.go"
for dependency in feature/boundaryfixture internal/boundaryfixture; do
  cat >"$target" <<GO
package goannotationcleanup

import _ "ptah.run/$dependency"
GO
  require_refusal "Go annotation cleanup linking $dependency" \
    'rule "neutral-packages-link-owners" grew' \
    '    internal/goannotationcleanup links feature/boundaryfixture'
  rm -f "$target"
  require_acceptance "the repaired Go annotation cleanup"
done

# The shared SQL reader links no owner. internal/sqlschema is outside the
# neutral layer and every provider contract, so this rule alone can refuse it.
target="$tree/internal/sqlschema/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package sqlschema

import _ "ptah.run/internal/boundaryfixture"
GO
require_refusal "the SQL schema reader transitively linking a concrete feature" \
	'rule "sql-reader-links-owners" grew' \
	'    internal/sqlschema links feature/boundaryfixture'
rm -f "$target"
require_acceptance "the repaired SQL schema reader"

target="$tree/internal/parser/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package parser

import _ "ptah.run/feature/boundaryfixture"
GO
require_refusal "the shared SQL parser directly linking a concrete feature" \
	'rule "sql-reader-links-owners" grew' \
	'    internal/parser links feature/boundaryfixture'

# A dialect helper outside the owner families is allowed: it interprets an
# object of the common model, as internal/pgname names an unnamed constraint.
cat >"$target" <<'GO'
package parser

import _ "ptah.run/internal/pgname"
GO
require_acceptance "the shared SQL parser importing a dialect helper"
rm -f "$target"

# The recorded debt must fall with the tree: a baseline above the measured
# count is refused until -update lowers it.
cp "$baseline" "$work_dir/baseline.orig"
python3 -c "import json,sys; p=sys.argv[1]; d=json.load(open(p)); d['rules']['sql-reader-links-owners']+=1; json.dump(d,open(p,'w'),indent=2)" "$baseline"
require_refusal "a SQL reader baseline higher than the tree's" \
	'rule "sql-reader-links-owners" fell'
cp "$work_dir/baseline.orig" "$baseline"
require_acceptance "the restored SQL reader baseline"

# Check a direct edge outside both native programs.
target="$tree/internal/agentsurface/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package agentsurface

import _ "ptah.run/internal/cli/atlas"
GO
require_refusal "a shared package importing the compatibility CLI" \
    'rule "shared-imports-atlas-cli" grew' \
    '    internal/agentsurface imports internal/cli/atlas'
rm -f "$target"

# The native programs link no Atlas check table (stokaro/ptah#6393). A direct
# import into a package cmd/ptah links is refused under that package's name.
target="$tree/internal/atlasreport/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package atlasreport

import _ "ptah.run/internal/atlascodes"
GO
require_refusal "a package the native binary links importing the Atlas check table" \
	'rule "native-programs-link-atlas-table" grew' \
	'    internal/atlasreport imports internal/atlascodes, which cmd/ptah links'
rm -f "$target"
require_acceptance "the repaired native report package"

# An indirect import is refused under the package that imports the table:
# internal/planlint is compatibility-only and may import it, until a package
# the native binary links imports internal/planlint.
target="$tree/internal/cli/version/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package version

import _ "ptah.run/internal/planlint"
GO
require_refusal "a native command linking the Atlas check table through a compatibility package" \
	'rule "native-programs-link-atlas-table" grew' \
	'    internal/planlint imports internal/atlascodes, which cmd/ptah links'
rm -f "$target"

# The language server is a native program too.
target="$tree/cmd/ptah-ls/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package main

import _ "ptah.run/internal/atlascodes"
GO
require_refusal "the language server importing the Atlas check table" \
	'rule "native-programs-link-atlas-table" grew' \
	'    cmd/ptah-ls imports internal/atlascodes, which cmd/ptah-ls links'
rm -f "$target"

# The compatibility binary may import the table: it is outside every native
# program's closure.
target="$tree/cmd/ptah-compat/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package main

import _ "ptah.run/internal/atlascodes"
GO
require_acceptance "the compatibility binary importing the Atlas check table"
rm -f "$target"
require_acceptance "the repaired native programs"

# Shared packages must not name a dialect (stokaro/ptah#4204). core/astbuilder
# names none today, so each defect below is a package the baseline permits
# nothing.
target="$tree/core/astbuilder/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package astbuilder

import "ptah.run/core/platform"

var _ = platform.Postgres
GO
require_refusal "a shared package naming a dialect constant" \
	'rule "shared-packages-name-dialects" grew in core/astbuilder'
rm -f "$target"
require_acceptance "the repaired shared package"

# The native commands belong to the set as well.
target="$tree/internal/cli/skill/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package skill

import "ptah.run/core/platform"

func boundariesSelftestDefect(dialect string) bool { return dialect == platform.Postgres }
GO
require_refusal "a native command naming a dialect constant" \
	'rule "shared-packages-name-dialects" grew in internal/cli/skill'
rm "$target"

# A package with recorded debt naming one more dialect is a package count that
# grew, which a check of the total alone would also see; the move case below
# is the one only a per-package check sees. The package is the first one the
# baseline records debt for, so a package that pays its debt off does not turn
# this case into a second copy of the one above.
debt_dir="$(python3 -c "import json,sys; d=json.load(open(sys.argv[1])); r='shared-packages-name-dialects'; print(sorted(n for n,c in d['packages'][r].items() if c>0)[0])" "$baseline")"
debt_count="$(python3 -c "import json,sys; d=json.load(open(sys.argv[1])); print(d['packages']['shared-packages-name-dialects'][sys.argv[2]])" "$baseline" "$debt_dir")"
debt_package="$(cd "$tree" && go list -f '{{.Name}}' "./$debt_dir")"
target="$tree/$debt_dir/boundaries_selftest_defect.go"
cat >"$target" <<GO
package $debt_package

import "ptah.run/core/platform"

var _ = platform.MySQL
GO
require_refusal "a package with recorded debt naming one more dialect" \
	"rule \"shared-packages-name-dialects\" grew in $debt_dir from $debt_count to $((debt_count + 1))"
rm -f "$target"

# A literal in a switch case is a dialect name without the constant.
target="$tree/core/astbuilder/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package astbuilder

func boundariesSelftestDefect(dialect string) bool {
	switch dialect {
	case "mysql":
		return true
	}
	return false
}
GO
require_refusal "a shared package switching on a dialect literal" \
	'rule "shared-packages-name-dialects" grew in core/astbuilder'

# A family predicate is a dialect branch too; replacing a comparison with one
# must not read as progress.
cat >"$target" <<'GO'
package astbuilder

import "ptah.run/core/platform"

var _ = platform.IsPostgresFamily("x")
GO
require_refusal "a shared package calling a dialect family predicate" \
	'rule "shared-packages-name-dialects" grew in core/astbuilder'
rm -f "$target"

# The spelling outside a comparison, and the constant named in a doc comment,
# are words, not dialect branches.
cat >"$target" <<'GO'
package astbuilder

// boundariesSelftestLabel is not platform.Postgres, and is not compared.
var boundariesSelftestLabel = "postgres"
GO
require_acceptance "a dialect spelling in a comment and in an uncompared string"
rm -f "$target"

# An owner, a per-engine helper and the built-in bundle may name engines. Each
# is excluded from the shared set by a different clause.
for dependency in dialect/postgres/pglint:pglint internal/pgname:pgname internal/builtinlowering:builtinlowering internal/capabilityprobe:capabilityprobe; do
  dir="${dependency%%:*}"
  name="${dependency##*:}"
  target="$tree/$dir/boundaries_selftest_owner.go"
  cat >"$target" <<GO
package $name

import "ptah.run/core/platform"

var _ = platform.ClickHouse
GO
  require_acceptance "$dir naming a dialect"
  rm -f "$target"
done

# A collection of dialect names is a dialect branch wherever it is searched,
# so the names count where the collection is written, and so does the value a
# membership test searches for. Each shape is its own defect.
target="$tree/core/astbuilder/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package astbuilder

import "slices"

func boundariesSelftestDefect(dialect string) bool {
	return slices.Contains([]string{"mysql", "mariadb"}, dialect)
}
GO
require_refusal "a shared package listing dialect names in a slice literal" \
	'rule "shared-packages-name-dialects" grew in core/astbuilder'
cat >"$target" <<'GO'
package astbuilder

import "slices"

func boundariesSelftestDefect(names []string) bool {
	return slices.Contains(names, "sqlite")
}
GO
require_refusal "a shared package searching a slice for a dialect name" \
	'rule "shared-packages-name-dialects" grew in core/astbuilder'
cat >"$target" <<'GO'
package astbuilder

var boundariesSelftestDefect = map[string]int{"postgres": 1}
GO
require_refusal "a shared package keying a map literal by a dialect name" \
	'rule "shared-packages-name-dialects" grew in core/astbuilder'
cat >"$target" <<'GO'
package astbuilder

func boundariesSelftestDefect(byDialect map[string]int) int {
	return byDialect["clickhouse"]
}
GO
require_refusal "a shared package looking a dialect name up in a map" \
	'rule "shared-packages-name-dialects" grew in core/astbuilder'

# The same shapes over other words, and a dialect spelling in a struct field,
# are not dialect branches.
cat >"$target" <<'GO'
package astbuilder

import "slices"

var boundariesSelftestWords = map[string]int{"alpha": 1}

var boundariesSelftestRole = struct{ Name string }{Name: "postgres"}

func boundariesSelftestControl(byWord map[string]int) bool {
	return slices.Contains([]string{"alpha", "beta"}, "alpha") && byWord["beta"] > 0
}
GO
require_acceptance "collections, a lookup and a struct field holding no dialect name"
rm -f "$target"


# A fall must be recorded package by package. A baseline that still permits
# one more reference in a package is refused, and so is debt that moved
# between two packages with the total unchanged. The packages are the first
# two the baseline still records, so a package that reaches zero and leaves
# the baseline does not break this check. Where the baseline records one
# package, the debt moves to internal/parser, a shared package the rule
# requires and that names no dialect.
cp "$baseline" "$work_dir/baseline.orig"
python3 -c "import json,sys; p=sys.argv[1]; d=json.load(open(p)); r='shared-packages-name-dialects'; k=sorted(n for n,c in d['packages'][r].items() if c>0); d['packages'][r][k[0]]+=1; d['rules'][r]+=1; json.dump(d,open(p,'w'),indent=2)" "$baseline"
require_refusal "a package baseline higher than the package's count" \
	'rule "shared-packages-name-dialects" fell in'
cp "$work_dir/baseline.orig" "$baseline"
python3 -c "import json,sys; p=sys.argv[1]; d=json.load(open(p)); r='shared-packages-name-dialects'; k=sorted(n for n,c in d['packages'][r].items() if c>0)+['internal/parser']; d['packages'][r][k[1]]=d['packages'][r].get(k[1],0)+1; d['packages'][r][k[0]]-=1; json.dump(d,open(p,'w'),indent=2)" "$baseline"
require_refusal "dialect debt recorded in the wrong package with the total unchanged" \
	'rule "shared-packages-name-dialects" grew in'
cp "$work_dir/baseline.orig" "$baseline"
require_acceptance "the restored dialect-name baseline"

# A connector must not link internal/devclean, directly, through a helper
# package, or from a file only a tagged build compiles. Each import is one
# finding however many contours compile it, so a count of one pins that the
# two contours are not added up.
target="$tree/internal/connector/clickhouseconnect/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package clickhouseconnect

import _ "ptah.run/internal/devclean/replay"
GO
require_refusal "a connector importing a replay guard" \
	'rule "connectors-link-devclean" grew from 0 to 1' \
	'    internal/connector/clickhouseconnect imports internal/devclean/replay'
rm -f "$target"
require_acceptance "the repaired tree"

helper="$tree/internal/boundariesselftestlink"
mkdir -p "$helper"
cat >"$helper/link.go" <<'GO'
package boundariesselftestlink

import _ "ptah.run/internal/devclean/replay"
GO
cat >"$target" <<'GO'
package clickhouseconnect

import _ "ptah.run/internal/boundariesselftestlink"
GO
require_refusal "a connector linking a replay guard through a helper package" \
	'rule "connectors-link-devclean" grew' \
	'    internal/boundariesselftestlink imports internal/devclean/replay, which internal/connector/clickhouseconnect links'
rm -f "$target"
require_acceptance "a helper importing a replay guard that no connector links"
rm -rf "$helper"

# A package beside internal/devclean whose path only begins with its spelling
# is not under it, and the root package is.
helper="$tree/internal/devcleanselftest"
mkdir -p "$helper"
cat >"$helper/sibling.go" <<'GO'
package devcleanselftest
GO
cat >"$target" <<'GO'
package clickhouseconnect

import _ "ptah.run/internal/devcleanselftest"
GO
require_acceptance "a connector importing a package that only shares the spelling of internal/devclean"
rm -f "$target"
rm -rf "$helper"
unregistered="$tree/internal/connector/boundariesselftestconnect"
mkdir -p "$unregistered"
cat >"$unregistered/connect.go" <<'GO'
package boundariesselftestconnect

import _ "ptah.run/internal/devclean"
GO
require_refusal "a connector importing internal/devclean itself" \
	'rule "connectors-link-devclean" grew from 0 to 1' \
	'    internal/connector/boundariesselftestconnect imports internal/devclean'
rm -rf "$unregistered"
require_acceptance "the repaired tree"

target="$tree/internal/connector/clickhouseconnect/boundaries_selftest_observability.go"
cat >"$target" <<'GO'
//go:build observability

package clickhouseconnect

import _ "ptah.run/internal/devclean/replay"
GO
require_refusal "a connector importing a replay guard from a file only a tagged build compiles" \
	'rule "connectors-link-devclean" grew from 0 to 1' \
	'    internal/connector/clickhouseconnect imports internal/devclean/replay'
rm -f "$target"
require_acceptance "the repaired tree"

# A renderer must not link a comparator, directly or through a helper
# package.
target="$tree/engine/builtin/internal/dialects/internal/bufwriter/boundaries_selftest_defect.go"
cat >"$target" <<'GO'
package bufwriter

import _ "ptah.run/migration/schemadiff"
GO
require_refusal "a renderer importing a comparator" \
	'rule "renderer-imports-comparator" grew' \
	'    engine/builtin/internal/dialects/internal/bufwriter imports migration/schemadiff'
rm -f "$target"
require_acceptance "the repaired tree"

helper="$tree/internal/boundariesselftestcompare"
mkdir -p "$helper"
cat >"$helper/compare.go" <<'GO'
package boundariesselftestcompare

import _ "ptah.run/migration/schemadiff"
GO
cat >"$target" <<'GO'
package bufwriter

import _ "ptah.run/internal/boundariesselftestcompare"
GO
require_refusal "a renderer linking a comparator through a helper package" \
	'rule "renderer-imports-comparator" grew' \
	'    internal/boundariesselftestcompare imports migration/schemadiff, which engine/builtin/internal/dialects/internal/bufwriter links'
rm -f "$target"
require_acceptance "a helper importing a comparator that no renderer links"
rm -rf "$helper"
require_acceptance "the repaired tree"

echo "check-architecture-boundaries-selftest: OK ($refusals refusals, $acceptances acceptances, $reused of them a tree the gate had accepted)"
