#!/usr/bin/env bash
# Proves check-release-commit.sh accepts a commit on master and refuses every
# other one. The check runs only on a release tag, so nothing else shows that it
# still refuses.
set -euo pipefail

check="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/check-release-commit.sh"
dir="$(mktemp -d)"
trap 'rm -rf "$dir"' EXIT
cd "$dir"

git init -q
commit() {
	git -c user.name=selftest -c user.email=selftest@example.test -c commit.gpgsign=false commit -q --allow-empty -m "$1"
	git rev-parse HEAD
}
first="$(commit first)"
second="$(commit second)"
git update-ref refs/remotes/origin/master "$second"
ahead="$(commit ahead)"
git checkout -q -b side "$first"
side="$(commit side)"

failures=0
expect() {
	local name="$1" want="$2" status=0
	shift 2
	"$check" "$@" >/dev/null 2>&1 || status=$?
	if [ "$status" -ne "$want" ]; then
		printf 'check-release-commit-selftest: %s exits %s, want %s\n' "$name" "$status" "$want" >&2
		failures=$((failures + 1))
	fi
}

expect 'the head of master' 0 "$second"
expect 'an older commit of master' 0 "$first"
expect 'a commit ahead of master' 1 "$ahead"
expect 'a commit of another branch' 1 "$side"
expect 'an unknown commit' 1 0123456789012345678901234567890123456789
expect 'a checkout without master' 1 "$second" refs/remotes/origin/missing
expect 'no commit' 2

if [ "$failures" -ne 0 ]; then
	exit 1
fi
printf 'check-release-commit-selftest: OK (7 cases)\n'
