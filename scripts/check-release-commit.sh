#!/usr/bin/env bash
# Refuses to release a commit that is not on master.
#
# A v* tag starts a full release: GitHub Releases, both image registries,
# Homebrew and npm. A tag on a commit that never reached master would be built,
# signed and published like any other. This runs before anything is built.
#
# It catches a tag in the wrong place. It cannot stop a person with write
# access who also edits the workflow in the tagged commit.
#
# Usage: scripts/check-release-commit.sh <commit> [<branch ref>]
# scripts/check-release-commit-selftest.sh holds it to the above.
set -euo pipefail

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
	printf 'usage: %s <commit> [<branch ref>]\n' "$0" >&2
	exit 2
fi
commit="$1"
branch="${2:-refs/remotes/origin/master}"

for name in "$commit" "$branch"; do
	if ! git rev-parse --verify --quiet "$name^{commit}" >/dev/null; then
		printf 'check-release-commit: %s names no commit in this checkout\n' "$name" >&2
		exit 1
	fi
done
if ! git merge-base --is-ancestor "$commit" "$branch"; then
	printf 'check-release-commit: %s is not on %s, so it is not released\n' "$commit" "${branch#refs/remotes/}" >&2
	printf 'Merge the commit first, then tag the commit on master.\n' >&2
	exit 1
fi
printf 'check-release-commit: %s is on %s\n' "$commit" "${branch#refs/remotes/}"
