#!/usr/bin/env bash
# Prints the packages whose code or tests depend on the operating system in a
# way that macOS answers for itself: a file for darwin, for every Unix, or for
# everything but Windows. Linux runs the last two kinds as well, but file
# systems, locks and signals differ between the two.
#
# The files come from `git ls-files` and their build constraints, so a new
# package joins the macOS job without an edit. Files of the integration tests
# are left out, because those need databases.
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"

# Fewer packages than this means that the pattern stopped matching.
floor=40

# macOS has Bash 3.2, which reads a case inside $(...) only with both
# parentheses around a pattern.
packages="$(
	git ls-files -- '*.go' ':!:*/testdata/*' ':!:integration/*' | while IFS= read -r file; do
		constraint="$(sed -n '/^package /q; s|^//go:build ||p' "$file")"
		case "$constraint" in
			(*integration*) continue ;;
			(*darwin* | *unix* | *'!windows'*) ;;
			(*)
				case "$file" in
					(*_darwin.go | *_darwin_test.go) ;;
					(*) continue ;;
				esac
				;;
		esac
		dir="$(dirname "$file")"
		# A directory of another module has its own tests and workflow.
		module="$dir"
		while [ "$module" != . ] && [ ! -f "$module/go.mod" ]; do module="$(dirname "$module")"; done
		[ "$module" = . ] && printf './%s\n' "$dir"
	done | LC_ALL=C sort -u
)"
count="$(grep -c . <<<"$packages")"
if [ "$count" -lt "$floor" ]; then
	printf 'list-macos-test-packages: found %s packages, expected at least %s\n' "$count" "$floor" >&2
	exit 1
fi
printf '%s\n' "$packages"
