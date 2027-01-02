#!/usr/bin/env bash
# Runs the rebase action of .github/actions/ptah/rebase with the real CLI on
# branches of a throwaway repository, and reads back what it pushed.
set -euo pipefail
ptah="$(cd "$(dirname "${PTAH_BIN:?}")" && pwd)/$(basename "$PTAH_BIN")"
export PTAH_BIN="$ptah"
script="$PWD/.github/actions/ptah/rebase/rebase.sh"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
export GIT_CONFIG_GLOBAL="$work/gitconfig" GIT_CONFIG_NOSYSTEM=1
git config --file "$GIT_CONFIG_GLOBAL" user.name smoke
git config --file "$GIT_CONFIG_GLOBAL" user.email smoke@example.invalid
git config --file "$GIT_CONFIG_GLOBAL" init.defaultBranch main
unset GITHUB_STEP_SUMMARY

# directory_flag prints the flag a command of the installed CLI takes.
directory_flag() {
	if grep -Eq '^ *--migrations-dir +string' <<<"$("$ptah" migrations "$1" --help)"; then
		echo --migrations-dir
	else
		echo --dir
	fi
}
hash_flag="$(directory_flag hash)"
validate_flag="$(directory_flag validate)"
up_flag="$(directory_flag up)"

fail() {
	printf 'smoke-action-rebase: %s: %s\n' "$case" "$1" >&2
	sed 's/^/    | /' "$work/log" >&2
	exit 1
}
expect() {
	[[ "$2" == "$3" ]] || fail "$1: want $(printf '%q' "$2"), got $(printf '%q' "$3")"
}

# add writes a migration pair, or one Atlas file, and the integrity file.
add() {
	if [[ "$format" == atlas ]]; then
		printf 'CREATE TABLE %s (id INTEGER PRIMARY KEY);\n' "$2" >"db/$1_$2.sql"
	else
		printf 'CREATE TABLE %s (id INTEGER PRIMARY KEY);\n' "$2" >"db/$1_$2.up.sql"
		printf 'DROP TABLE %s;\n' "$2" >"db/$1_$2.down.sql"
	fi
}
save() {
	"$ptah" migrations hash "$hash_flag" db --dir-format "$format" >/dev/null
	git add -A
	git commit --quiet -m "$1"
}

# start makes a repository whose main and feature branches share one migration.
start() {
	case="$1"
	format="${2:-ptah}"
	: >"$work/log"
	rm -rf "$work/origin.git" "$work/repo"
	git init --quiet --bare "$work/origin.git"
	git init --quiet "$work/repo"
	cd "$work/repo"
	git remote add origin "$work/origin.git"
	mkdir db
	echo one >notes.txt
	if [[ "$format" == atlas ]]; then add 20240101000000 users; else add 0000000001 users; fi
	save first
	git branch feature
}
# run pushes both branches and runs the action on feature.
run() {
	local base="${1:-main}"
	git push --quiet origin "main:refs/heads/$base" feature
	git checkout --quiet feature
	before="$(git rev-parse HEAD)"
	: >"$work/output"
	status=0
	INPUT_MIGRATION_DIR="./db/" INPUT_BASE_BRANCH="$base" INPUT_BRANCH=feature GITHUB_OUTPUT="$work/output" \
		bash "$script" >"$work/log" 2>&1 || status=$?
	pushed="$(git --git-dir "$work/origin.git" rev-parse feature)"
}
# tables prints the table of every up migration in the order Ptah applies them.
tables() {
	"$ptah" migrations up --db-url "sqlite://$work/$1.db" "$up_flag" db --dir-format "$format" >>"$work/log" 2>&1 ||
		fail "the pushed directory does not apply"
	find db -name '*.sql' ! -name '*.down.sql' | LC_ALL=C sort | sed -E 's/.*[0-9]_([a-z]+)\..*/\1/' | paste -sd' ' -
}
unchanged() {
	expect "the remote branch" "$before" "$pushed"
	expect "the checkout" "$before" "$(git rev-parse HEAD)"
	expect "uncommitted files" "" "$(git status --porcelain)"
	[[ ! -e .git/MERGE_HEAD ]] || fail "the merge is still open"
}
rebased() {
	expect "the exit status" 0 "$status"
	grep -qx rebased=true "$work/output" || fail "rebased is not true"
	expect "the remote branch" "$(git rev-parse HEAD)" "$pushed"
	expect "main is merged" 0 "$(git merge-base --is-ancestor main "$pushed"; echo $?)"
	expect "uncommitted files" "" "$(git status --porcelain)"
	"$ptah" migrations validate "$validate_flag" db --dir-format "$format" >>"$work/log" 2>&1 || fail "the integrity file does not match"
	git ls-tree --name-only main db/ | grep '\.sql$' >"$work/files"
	while IFS= read -r file; do
		git diff --quiet main "$pushed" -- "$file" || fail "$file of main changed"
	done <"$work/files"
}

start "two migrations around one of the base"
git checkout --quiet main && add 0000000003 orders && save base
git checkout --quiet feature && add 0000000002 items && add 0000000004 prices && save ours
run
rebased
expect "the order" "users orders items prices" "$(tables around)"

start "the same version on both branches"
git checkout --quiet main && add 0000000002 orders && save base
git checkout --quiet feature && add 0000000002 items && add 0000000003 prices && save ours
run
rebased
expect "the order" "users orders items prices" "$(tables same)"

start "one migration with the newest version of the base"
git checkout --quiet main && add 0000000002 orders && save base
git checkout --quiet feature && add 0000000002 items && save ours
run
rebased
expect "the order" "users orders items" "$(tables newest)"

start "new migrations that are last already"
git checkout --quiet main && add 0000000002 orders && save base
git checkout --quiet feature && add 0000000005 items && add 0000000006 prices && save ours
run
rebased
expect "the files" "0000000001_users 0000000002_orders 0000000005_items 0000000006_prices" \
	"$(find db -name '*.up.sql' | LC_ALL=C sort | sed -E 's|db/(.*)\.up\.sql|\1|' | paste -sd' ' -)"

start "an Atlas directory" atlas
git checkout --quiet main && add 20240103000000 orders && save base
git checkout --quiet feature && add 20240102000000 items && add 20240103000000 prices && save ours
run
rebased
expect "the order" "users orders items prices" "$(tables atlas)"

start "a clean merge"
git checkout --quiet main && echo two >other.txt && git add -A && git commit --quiet -m other
git checkout --quiet feature && add 0000000002 items && save ours
run
expect "the exit status" 0 "$status"
grep -qx rebased=false "$work/output" || fail "rebased is not false"
unchanged

start "a conflict in another file"
git checkout --quiet main && add 0000000003 orders && echo main >notes.txt && save base
git checkout --quiet feature && add 0000000002 items && echo feature >notes.txt && save ours
run
expect "the exit status" 1 "$status"
grep -q 'conflicts with main in notes.txt\. ' "$work/log" || fail "the error does not name notes.txt alone"
unchanged

start "a migration edited without its integrity file"
git checkout --quiet main && add 0000000003 orders && save base
git checkout --quiet feature && add 0000000002 items && save ours
echo '-- edited' >>db/0000000001_users.up.sql && git commit --quiet -am edit
run
expect "the exit status" 1 "$status"
grep -q 'migrations of feature do not match db/ptah.sum' "$work/log" || fail "the error does not name the branch"
unchanged

start "a branch that is merged"
git checkout --quiet feature && add 0000000002 items && save ours
git checkout --quiet main && git merge --quiet --no-ff -m merge feature
run
expect "the exit status" 0 "$status"
grep -qx rebased=false "$work/output" || fail "rebased is not false"
grep -q 'is merged into main' "$work/log" || fail "the log does not say that the branch is merged"
unchanged

start "a checkout without history"
git checkout --quiet main && add 0000000003 orders && save base
git checkout --quiet feature && add 0000000002 items && save ours
git push --quiet origin main feature
git clone --quiet --depth 1 --branch feature "file://$work/origin.git" "$work/shallow"
cd "$work/shallow"
status=0
INPUT_MIGRATION_DIR=db INPUT_BASE_BRANCH=main INPUT_BRANCH=feature GITHUB_OUTPUT="$work/output" bash "$script" >"$work/log" 2>&1 || status=$?
expect "the exit status" 1 "$status"
grep -q 'fetch-depth: 0' "$work/log" || fail "the error does not name fetch-depth"

start "a base branch with an equals sign in its name"
git checkout --quiet main && add 0000000003 orders && save base
git checkout --quiet feature && add 0000000002 items && save ours
run "release=1"
rebased

start "a directory outside the checkout"
git push --quiet origin main feature
git checkout --quiet feature
status=0
INPUT_MIGRATION_DIR="../db" INPUT_BASE_BRANCH=main INPUT_BRANCH=feature GITHUB_OUTPUT="$work/output" \
	bash "$script" >"$work/log" 2>&1 || status=$?
expect "the exit status" 1 "$status"
grep -q 'a directory of the checkout, and ../db is not' "$work/log" || fail "the message does not name the directory"

start "a branch that origin does not have"
git push --quiet origin main
git checkout --quiet feature
status=0
INPUT_MIGRATION_DIR="db" INPUT_BASE_BRANCH=main INPUT_BRANCH=feature GITHUB_OUTPUT="$work/output" \
	bash "$script" >"$work/log" 2>&1 || status=$?
expect "the exit status" 1 "$status"
grep -q 'A branch of a fork is not in this repository' "$work/log" || fail "the message does not name a fork"

echo "smoke-action-rebase: OK (13 cases)"
