#!/usr/bin/env bash
# Run with the real CLI so lint and validation read the generated files.
set -euo pipefail
ptah="${PTAH_BIN:?}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
export INPUT_MIGRATION_DIR="$work/migrations" INPUT_DB_URL="sqlite://$work/app.db"
export INPUT_SCHEMA_FILE="$work/schema.sql" INPUT_GENERATE=true INPUT_DIALECT=sqlite
export GITHUB_OUTPUT="$work/output" INPUT_OUTPUT_DIR="$work/report"
unset GITHUB_STEP_SUMMARY
mkdir "$INPUT_MIGRATION_DIR"
up="$INPUT_MIGRATION_DIR/0000000001_a.up.sql"
echo 'CREATE TABLE a (id INTEGER PRIMARY KEY);' >"$up"
echo 'DROP TABLE a;' >"$INPUT_MIGRATION_DIR/0000000001_a.down.sql"
cp "$up" "$INPUT_SCHEMA_FILE"
echo 'CREATE TABLE b (id INTEGER PRIMARY KEY);' >>"$INPUT_SCHEMA_FILE"
"$ptah" migrations hash --migrations-dir "$INPUT_MIGRATION_DIR"
"$ptah" migrations up --db-url "$INPUT_DB_URL" --migrations-dir "$INPUT_MIGRATION_DIR"
sum="$INPUT_MIGRATION_DIR/ptah.sum"
cp "$sum" "$work/original"
cp "$up" "$work/up"
echo '-- unreviewed' >>"$up"
bash .github/actions/ptah/run.sh
grep -Eq '^generate-exit-code=[1-9][0-9]*$' "$GITHUB_OUTPUT"
grep -qx 'generated-count=0' "$GITHUB_OUTPUT"
cmp "$work/original" "$sum"

cp "$work/up" "$up"
: >"$GITHUB_OUTPUT"
bash .github/actions/ptah/run.sh
for verb in plan safety generate lint; do
	grep -qx "$verb-exit-code=0" "$GITHUB_OUTPUT"
done
grep -qx 'generated-count=2' "$GITHUB_OUTPUT"
grep -Fxq "generated-sum-path=$sum" "$GITHUB_OUTPUT"
"$ptah" migrations validate --migrations-dir "$INPUT_MIGRATION_DIR"

# Replay the checked-in history without using the target. An empty target
# would make the plan miss the removed column and recreate both tables.
unset INPUT_DB_URL
export INPUT_DEV_URL="sqlite://$work/replay.db" INPUT_MIGRATION_DIR="$work/history"
mkdir "$INPUT_MIGRATION_DIR"
cat >"$INPUT_MIGRATION_DIR/0000000001_initial.up.sql" <<'SQL'
CREATE TABLE users (id INTEGER PRIMARY KEY, bio TEXT);
CREATE TABLE posts (id INTEGER PRIMARY KEY);
SQL
printf 'DROP TABLE posts;\nDROP TABLE users;\n' >"$INPUT_MIGRATION_DIR/0000000001_initial.down.sql"
cat >"$INPUT_SCHEMA_FILE" <<'SQL'
CREATE TABLE users (id INTEGER PRIMARY KEY);
CREATE TABLE posts (id INTEGER PRIMARY KEY);
CREATE TABLE tags (id INTEGER PRIMARY KEY);
SQL
"$ptah" migrations hash --migrations-dir "$INPUT_MIGRATION_DIR"
: >"$GITHUB_OUTPUT"
bash .github/actions/ptah/run.sh
grep -qx 'plan-exit-code=0' "$GITHUB_OUTPUT"
grep -qx 'destructive=true' "$GITHUB_OUTPUT"
grep -qx 'generate-exit-code=0' "$GITHUB_OUTPUT"
grep -qx 'generated-count=2' "$GITHUB_OUTPUT"
grep -qi 'tags' "$INPUT_OUTPUT_DIR/ptah-plan.txt"
if grep -Ei 'CREATE TABLE .*posts' "$INPUT_OUTPUT_DIR/ptah-plan.txt"; then
	echo "replay plan recreated posts" >&2
	exit 1
fi
# Only this temporary verification database may drop the fixture column.
"$ptah" migrations up --allow-destructive --migrations-dir "$INPUT_MIGRATION_DIR" --db-url "sqlite://$work/verify.db"
