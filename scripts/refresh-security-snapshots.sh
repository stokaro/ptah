#!/usr/bin/env bash
# Runs the advisory source check and stages the snapshots it refreshed.
#
#   scripts/refresh-security-snapshots.sh <log>
#   scripts/refresh-security-snapshots.sh --selftest
#
# The command checks every engine and exits non-zero when one of them failed. The
# snapshots of the other engines are correct, so this script stages them, writes
# `changed` and `failed` to GITHUB_OUTPUT and exits 0. The workflow publishes the
# change and fails the job in its last step. The log holds both streams, because
# the reason of a failure is on standard error.
set -euo pipefail

# refresh <log> <command...>
refresh() {
	local log=$1 failed=false
	shift
	"$@" 2>&1 | tee "$log" || failed=true
	git add -A -- internal/vulnerability/
	local changed=true
	if git diff --cached --quiet; then
		changed=false
	else
		git diff --cached --stat
	fi
	printf 'changed=%s\nfailed=%s\n' "$changed" "$failed" >>"$GITHUB_OUTPUT"
}

fail() {
	echo "refresh-security-snapshots selftest: $*" >&2
	exit 1
}

# expect <name> <want outputs> <want log line> <command...> runs one case in a new
# repository.
expect() {
	local name=$1 want=$2 line=$3 dir
	shift 3
	dir="$(mktemp -d "$selftest_dir/case.XXXXXX")"
	(
		cd "$dir"
		git init -q
		mkdir -p internal/vulnerability
		echo old >internal/vulnerability/postgresql.json
		git add -A
		git -c user.name=t -c user.email=t@example.invalid commit -q -m base
		GITHUB_OUTPUT="$dir/output" refresh "$dir/log" "$@" >/dev/null
		[ "$(tr '\n' ' ' <"$dir/output")" = "$want" ] || fail "$name: outputs are $(tr '\n' ' ' <"$dir/output")"
		grep -qF -- "$line" "$dir/log" || fail "$name: the log lacks: $line"
	)
}

selftest() {
	selftest_dir="$(mktemp -d)"
	trap 'rm -rf "${selftest_dir:?}"' EXIT
	expect 'nothing new' 'changed=false failed=false ' 'up to date' \
		sh -c 'echo up to date'
	expect 'a refresh' 'changed=true failed=false ' 'refreshed' \
		sh -c 'echo new >internal/vulnerability/postgresql.json; echo refreshed'
	expect 'a refresh beside a failure' 'changed=true failed=true ' 'mariadb: page is gone' \
		sh -c 'echo new >internal/vulnerability/postgresql.json; echo "mariadb: page is gone" >&2; exit 1'
	expect 'a failure alone' 'changed=false failed=true ' 'mariadb: page is gone' \
		sh -c 'echo "mariadb: page is gone" >&2; exit 1'
	echo 'refresh-security-snapshots selftest: OK'
}

if [ "${1:-}" = --selftest ]; then
	selftest
	exit 0
fi
[ $# -eq 1 ] || { echo "usage: $0 <log> | --selftest" >&2; exit 2; }

cd "$(git rev-parse --show-toplevel)"
binary="$(mktemp -d)/securitysnapshots"
go build -o "$binary" ./internal/cmd/securitysnapshots
refresh "$1" "$binary"
