#!/usr/bin/env bash
set -euo pipefail

export GOWORK=off

baseline_ref="${PTAH_PUBLIC_API_BASELINE_REF:-}"
require_baseline=0

while [[ "$#" -gt 0 ]]; do
	case "$1" in
		--baseline-ref)
			if [[ "$#" -lt 2 ]]; then
				printf 'missing value for --baseline-ref\n' >&2
				exit 2
			fi
			baseline_ref="$2"
			shift 2
			;;
		--require-baseline)
			require_baseline=1
			shift
			;;
		*)
			printf 'unknown argument: %s\n' "$1" >&2
			exit 2
			;;
	esac
done

script_dir="$(cd "$(dirname "$0")" && pwd)"
module_path="$(go list -m -f '{{.Path}}')"
packages="$(mktemp)"
approvals="docs/public_api_approvals.txt"
baseline_dir="$(mktemp -d)"
exports_dir="$(mktemp -d)"
trap 'rm -f "$packages"; rm -rf "$baseline_dir" "$exports_dir"' EXIT

# List items only. A backticked package path in a prose paragraph is a
# mention, not a listing, and must not join the checked set.
#
# Read through the shared ledger command, which forwards to
# internal/featureinventory. This script carried a second copy of the pattern
# and the copy had the quiet failure mode: apidiff is fed from this set, so a
# pattern drifting by one character would compare FEWER packages and report
# FEWER incompatible changes rather than fail.
"$script_dir/list-public-api-packages.sh" >"$packages"

if [[ ! -s "$packages" ]]; then
	printf '%s: found no %s packages in docs/public_api.md; refusing to report a vacuous pass\n' \
		"$0" "$module_path" >&2
	exit 1
fi

if [[ -z "$baseline_ref" ]]; then
	baseline_ref="$(git tag --list 'v0.*' --sort=-v:refname | awk '/^v0\.[0-9]+\.[0-9]+$/ && !seen++ { print }')"
fi

if [[ -z "$baseline_ref" ]]; then
	printf 'No v0.x tag found; released-baseline public API check skipped.\n' >&2
	printf 'Run with --require-baseline after the first v0.x release tag exists.\n' >&2
	if [[ "$require_baseline" -eq 1 ]]; then
		exit 1
	fi
	exit 0
fi

if ! git rev-parse --verify --quiet "${baseline_ref}^{commit}" >/dev/null; then
	printf 'public API baseline ref does not resolve to a commit: %s\n' "$baseline_ref" >&2
	exit 1
fi

apidiff_bin="$(go tool -n apidiff)"
git archive "$baseline_ref" | tar -x -C "$baseline_dir"

baseline_packages="$(mktemp)"
trap 'rm -f "$packages" "$baseline_packages"; rm -rf "$baseline_dir" "$exports_dir"' EXIT

(
	cd "$baseline_dir"
	go list ./...
) | sort -u >"$baseline_packages"

# The baseline is an older tag, which may predate a module-path rename. Its
# `go list` output is in the OLD path, so comparing today's paths against it
# directly would match nothing and skip every package as "new" -- turning the
# gate into a silent vacuous pass rather than a failure anyone would notice.
baseline_module="$(cd "$baseline_dir" && go list -m -f '{{.Path}}')"

released="$exports_dir/released"
"$script_dir/list-public-api-packages.sh" "$baseline_dir" >"$released"
if [[ ! -s "$released" ]]; then
	printf 'No stable packages found in the ledger at %s\n' "$baseline_ref" >&2
	exit 1
fi

status=0
compared=0
report_break() {
	local path="$1" body="$2" digest
	printf '%s:\n%s\n' "$path" "$body"
	digest="$(printf '%s\n' "$body" | shasum -a 256 | awk '{print $1}')"
	if awk -v baseline="$baseline_ref" -v package="$path" -v digest="$digest" \
		'$1 == baseline && $2 == package && $3 == digest { found = 1 } END { exit !found }' "$approvals"; then
		printf 'approved pre-v1 public API incompatibility: %s against %s\n' "$path" "$baseline_ref" >&2
	else
		printf 'Missing approval: %s %s %s\n' "$baseline_ref" "$path" "$digest" >&2
		status=1
	fi
}

# A removed or reclassified package is invisible to the current ledger.
while IFS= read -r released_path; do
	current_path="$module_path${released_path#"$baseline_module"}"
	if ! grep -Fxq "$current_path" "$packages"; then
		report_break "$current_path" 'Stable package removed from the public API'
	fi
done <"$released"

while IFS= read -r package_path; do
	lookup_path="${package_path/#$module_path/$baseline_module}"
	if ! grep -Fxq "$lookup_path" "$baseline_packages"; then
		printf 'public API baseline %s has no package %s; treating it as a new stable package\n' \
			"$baseline_ref" "$lookup_path" >&2
		continue
	fi

	relative_package="${package_path#"$module_path"/}"
	export_file="$exports_dir/${relative_package//\//__}.export"

	(
		# Inside the baseline extraction the module still has its own path, so
		# the package must be named the baseline's way here. Passing today's
		# path makes apidiff fail to load a package that is present.
		cd "$baseline_dir"
		"$apidiff_bin" -w "$export_file" "$lookup_path"
	)

	diff_output="$("$apidiff_bin" -incompatible "$export_file" "$package_path" 2>&1)" || {
		printf '%s\n' "$diff_output" >&2
		status=1
		continue
	}

	compared=$((compared + 1))
	if [[ -n "$diff_output" ]]; then
		report_break "$package_path" "$diff_output"
	fi
done <"$packages"

printf 'Compared %d stable packages against %s\n' "$compared" "$baseline_ref"
if [[ "$compared" -eq 0 ]]; then
	printf 'Refusing to pass without comparing any packages.\n' >&2
	exit 1
fi

if [[ "$status" -ne 0 ]]; then
	printf '\nPublic API incompatibilities detected against baseline %s.\n' "$baseline_ref" >&2
	printf 'If the change is intentional before v1, add a reviewed approval in docs/public_api_approvals.txt and explain the rationale in the PR.\n' >&2
fi

exit "$status"
