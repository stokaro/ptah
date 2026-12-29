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
