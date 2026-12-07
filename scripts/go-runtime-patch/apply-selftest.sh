#!/usr/bin/env bash
# Proves apply.sh skips a toolchain that carries the fix and refuses one the
# patch does not fit, without writing to either, and that the go.mod toolchain
# is one of the two outcomes a Windows job can live with.
#
# The patched path itself runs on every Windows job and ends in a verified
# runtime or a failure. What a Windows job cannot show is the skip: it happens
# on the one pull request that raises go.mod to a release with the fix, and a
# skip that never fires reads the same as one that works. So each case builds a
# toolchain tree, runs apply.sh against it, and requires the outcome and an
# unchanged tree.
#
# Run it on Linux or macOS: the last case relies on apply.sh refusing a host
# that is not Windows.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/go-runtime-patch/upstream.sh
. "$here/upstream.sh"
toolchain="$(sed -n 's/^toolchain //p' "$here/../../go.mod")"

dir="$(mktemp -d)"
trap 'rm -rf "$dir"' EXIT

failures=0
cases=0

fail() {
	printf 'apply-selftest: %s: %s\n' "$1" "$2" >&2
	failures=$((failures + 1))
}

tree_sum() {
	(cd "$1" && find . -type f ! -path './bin/*' -exec shasum {} + | sort)
}

# expect runs apply.sh against a tree and requires the exit status, a line of
# its output, and that the tree is byte for byte what it was.
expect() {
	local name="$1" goroot="$2" want_status="$3" want_text="$4"
	cases=$((cases + 1))
	local before status=0
	before="$(tree_sum "$goroot")"
	"$here/apply.sh" "$goroot" >"$dir/out" 2>&1 || status=$?
	[ "$status" -eq "$want_status" ] || fail "$name" "exited $status, want $want_status: $(cat "$dir/out")"
	grep -qF -- "$want_text" "$dir/out" || fail "$name" "the output leaves out [$want_text]: $(cat "$dir/out")"
	[ "$(tree_sum "$goroot")" = "$before" ] || fail "$name" "the tree changed"
}

fake_toolchain() {
	local root="$dir/$1"
	mkdir -p "$root/src/runtime"
	printf 'go9.9.9\ntime 2026-01-01T00:00:00Z\n' >"$root/VERSION"
	printf '%s\n' "$2" >"$root/src/runtime/stack.go"
	printf '%s\n' "$root"
}

fixed="$(fake_toolchain fixed "package runtime

$GO_RUNTIME_PATCH_MARKER n uintptr) {}")"
expect 'a toolchain that carries the fix is skipped' "$fixed" 0 "go9.9.9 already defines ${GO_RUNTIME_PATCH_MARKER#func })"

stale="$(fake_toolchain stale 'package runtime')"
expect 'a toolchain the patch does not fit is refused' "$stale" 1 "does not apply to go9.9.9, and go9.9.9 does not carry the fix"

mkdir -p "$dir/empty"
expect 'a directory that is no toolchain is refused' "$dir/empty" 1 "is not a Go toolchain"

# The files the patch touches, copied out of the go.mod toolchain. On the host
# this runs on, apply.sh reaches the refusal to patch a toolchain that is not
# Windows only if the patch applies; a toolchain that carries the fix is the
# other outcome a Windows job can live with. A patch that does not apply fails
# every Windows job, and this is where a Linux run says so first.
real="$(GOTOOLCHAIN="$toolchain" go env GOROOT)"
copy_toolchain() {
	local root="$dir/$1"
	mkdir -p "$root/bin"
	cp "$real/VERSION" "$root/VERSION"
	ln -s "$real/bin/go" "$root/bin/go"
	sed -n 's|^diff --git a/\([^ ]*\) b/.*|\1|p' "$here/$GO_RUNTIME_PATCH_FILE" | while read -r file; do
		mkdir -p "$(dirname "$root/$file")"
		cp "$real/$file" "$root/$file"
	done
	printf '%s\n' "$root"
}

# section prints the lines of one file's diff whose first character is $2,
# without that character: " " for context, "-" for a removed line.
section() {
	F="$1" K="$2" awk '
		/^diff --git / { on = ($3 == "a/" ENVIRON["F"]); next }
		on && /^(---|\+\+\+) / { next }
		on && substr($0, 1, 1) == ENVIRON["K"] { print substr($0, 2) }
	' "$here/$GO_RUNTIME_PATCH_FILE"
}

# alter appends a comment to the first line of a file that is exactly $2.
alter() {
	T="$2" awk '$0 == ENVIRON["T"] && !done { print $0 " // altered"; done = 1; next } { print }' "$1" >"$1.new"
	mv "$1.new" "$1"
}

current="$(copy_toolchain current)"
cases=$((cases + 1))
before="$(tree_sum "$current")"
status=0
"$here/apply.sh" "$current" >"$dir/out" 2>&1 || status=$?
if ! grep -qE "refusing to patch a [a-z0-9]+ toolchain|already defines" "$dir/out"; then
	fail "the go.mod toolchain $toolchain" "neither takes the patch nor carries the fix (exit $status): $(cat "$dir/out")"
fi
[ "$(tree_sum "$current")" = "$before" ] || fail "the go.mod toolchain $toolchain" "the tree changed"

# One line of context is all a listed file is let off. A removed line the
# toolchain does not hold still refuses the patch.
for file in "${GO_RUNTIME_PATCH_REDUCED_CONTEXT[@]}"; do
	name="removed-$(basename "$file")"
	tree="$(copy_toolchain "$name")"
	alter "$tree/$file" "$(section "$file" - | head -n 1)"
	expect "a removed line $file does not hold is refused" "$tree" 1 "does not apply to"
done

# A file outside the list applies with full context: a context line the
# toolchain spells otherwise refuses the patch.
listed() {
	local file
	for file in "${GO_RUNTIME_PATCH_REDUCED_CONTEXT[@]}"; do
		[ "$file" = "$1" ] && return 0
	done
	return 1
}
# unique_context prints the first file outside the list, a tab and one of its
# context lines that occurs exactly once in that file of the toolchain.
unique_context() {
	local file hit
	while read -r file; do
		listed "$file" && continue
		# The loop stops at the first hit, so section may die of SIGPIPE.
		hit="$(section "$file" ' ' | while IFS= read -r candidate; do
			[ -n "$candidate" ] || continue
			[ "$(grep -cxF -- "$candidate" "$real/$file" || true)" -eq 1 ] || continue
			printf '%s\n' "$candidate"
			break
		done)" || true
		if [ -n "$hit" ]; then
			printf '%s\t%s\n' "$file" "$hit"
			return 0
		fi
	done < <(sed -n 's|^diff --git a/\([^ ]*\) b/.*|\1|p' "$here/$GO_RUNTIME_PATCH_FILE")
}
found="$(unique_context)"
if [ -z "$found" ]; then
	fail "a context line outside the list" "no context line outside the list occurs once in $toolchain"
else
	outside="${found%%$'\t'*}"
	tree="$(copy_toolchain context-outside)"
	alter "$tree/$outside" "${found#*$'\t'}"
	expect "a context line $outside spells otherwise is refused" "$tree" 1 "does not apply to"
fi

if [ "$failures" -ne 0 ]; then
	printf 'apply-selftest: %d failures in %d cases\n' "$failures" "$cases" >&2
	exit 1
fi
printf 'apply-selftest: OK (%d cases)\n' "$cases"
