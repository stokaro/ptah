#!/usr/bin/env bash
# Runs every fuzz target of the root module, one after another.
#
# The list comes from the sources, so a new target runs without an edit here or
# in the workflow. All targets run even when one fails, and the script then
# exits with a failure that names each of them. scripts/run-fuzz.sh tells a
# finding apart from the clock running out.
#
# Usage: scripts/fuzz-all.sh <fuzztime>   run every target for that long
#        scripts/fuzz-all.sh --list       print "<target> <package>" per line
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

# targets prints the fuzz functions of the tracked test files. A target in a
# nested module would not run from the root module, so it stops the script.
targets() {
	local found file name directory module
	found="$(git grep --untracked -hoE --heading --break '^func Fuzz[A-Za-z0-9_]*\(' -- '*_test.go')"
	while IFS= read -r line; do
		case "$line" in
		'') ;;
		'func Fuzz'*)
			name="${line#func }"
			printf '%s ./%s\n' "${name%(}" "$directory"
			;;
		*)
			file="$line"
			directory="$(dirname "$file")"
			module="$directory"
			while [ "$module" != . ]; do
				if [ -e "$module/go.mod" ]; then
					printf 'fuzz-all: %s is in the nested module %s, which this script does not run\n' "$file" "$module" >&2
					return 1
				fi
				module="$(dirname "$module")"
			done
			;;
		esac
	done <<<"$found"
}

list="$(targets | sort)"
# A pattern that stopped matching would report a run with no targets as a pass.
count="$(grep -c . <<<"$list" || true)"
if [ "$count" -lt 9 ]; then
	printf 'fuzz-all: found %s targets, want at least 9\n' "$count" >&2
	exit 1
fi

if [ "${1:-}" = --list ]; then
	printf '%s\n' "$list"
	exit 0
fi
if [ "$#" -ne 1 ]; then
	printf 'usage: %s <fuzztime> | --list\n' "$0" >&2
	exit 2
fi

failed=()
while read -r target package; do
	printf '::group::%s %s\n' "$target" "$package"
	scripts/run-fuzz.sh "$target" "$1" "$package" </dev/null || failed+=("$target $package")
	printf '::endgroup::\n'
done <<<"$list"

if [ "${#failed[@]}" -ne 0 ]; then
	printf 'fuzz-all: failed: %s\n' "${failed[@]}" >&2
	exit 1
fi
printf 'fuzz-all: %s targets passed\n' "$count"
