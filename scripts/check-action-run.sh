#!/usr/bin/env bash
# Exercises .github/actions/ptah/run.sh with a recording stand-in for the ptah
# binary, and holds what the script passes to each command it runs.
#
# The property held here is one a workflow author cannot see: an input reaches
# every command that reads it. `allow-value-rounding` has to reach both
# `migrations plan` runs and `migrations generate`, because each of them reads
# the rows a rounding change touches and refuses on its own, and it has to stay
# away from `migrations lint`, which takes no such flag. The flag reads no
# environment variable, so an input the script forgets to pass is a run that
# fails for a reason the workflow cannot fix. `schemas` reaches the same three
# commands, so the files generate writes cover the schemas the plan covered.
# Left out, it passes nothing; set to a value that names no schema, such as an
# unset repository variable or a list of them, it is refused before any command
# runs, rather than read as left out.
#
# The project settings (`env`, `config`, `vars`) reach every command that reads
# a project file, and lint only when the installed CLI takes a project file
# there. With a working directory, every command runs in it, and the paths the
# script reports still start at the checkout.
#
# PTAH_ACTION_RUN_SCRIPT aims the check at another copy of the script, which is
# how check-action-run-selftest.sh proves this check can fail.
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"

script="${PTAH_ACTION_RUN_SCRIPT:-$repo_root/.github/actions/ptah/run.sh}"

command -v node >/dev/null 2>&1 || {
	echo "check-action-run: need node" >&2
	exit 1
}

work="$(mktemp -d "${TMPDIR:-/tmp}/ptah-action-run-check.XXXXXX")"
trap 'rm -rf "$work"' EXIT INT TERM

# The stand-in writes one line per invocation, its arguments separated by a
# tab. Keep help requests separate so they cannot count as lint runs.
fake="$work/ptah"
cat >"$fake" <<'FAKE'
#!/usr/bin/env bash
if [[ "$*" == "migrations lint --help" ]]; then
	echo "$*" >>"$PTAH_ACTION_RUN_LOG.help"
	echo "      --dir-format string      Format for --dir or --migrations-dir"
	if [[ "${LINT_CONFIG:-project}" == project ]]; then
		echo "      --config string          Path to a ptah.yaml config file, or an Atlas project config"
	else
		echo "      --config string          Path to a lint config file (default: <dir>/.ptah-lint.yaml)"
	fi
	case "${LINT_HELP:-current}" in
		current) echo "      --migrations-dir string      Migration directory" ;;
		released) echo "      --dir string                 Migration directory" ;;
		unknown) echo "      --migrations-directory string    Directory" ;;
		error) echo "      --dir string                 Migration directory"; exit 1 ;;
	esac
	exit 0
fi
if [[ "$*" == "migrations plan --help" ]]; then
	echo "$*" >>"$PTAH_ACTION_RUN_LOG.help"
	echo "      --schema-format string   Format of --schema-cmd, for --format or --report"
	case "${PLAN_HELP:-current}" in
		current) echo "      --format string      Output format" ;;
		released) echo "      --report string          Report format" ;;
		unknown) echo "      --formats string     Output formats" ;;
		error) echo "      --format string      Output format"; exit 1 ;;
	esac
	exit 0
fi
(IFS=$'\t'; printf '%s\n' "$*") >>"$PTAH_ACTION_RUN_LOG"
pwd -P >>"$PTAH_ACTION_RUN_LOG.cwd"
if [[ "$2" == generate && -n "${GENERATE_FILE:-}" ]]; then
	echo 'SELECT 1;' >"$GENERATE_FILE"
fi
if [[ "$2" == generate && -n "${GENERATE_FAILURE:-}" ]]; then
	echo "invalid migration name" >&2
	exit "$GENERATE_FAILURE"
fi
if [[ "$2" == lint && -n "${LINT_REPORT:-}" ]]; then
	printf '%s\n' "$LINT_REPORT"
	exit 0
fi
printf '{"destructive":false}\n'
FAKE
chmod +x "$fake"

failures=0
checks=0
fail() {
	failures=$((failures + 1))
	printf '  FAIL  %s\n' "$*" >&2
}

# run_case runs the script with the inputs given as NAME=value arguments and
# leaves the invocations in $work/<case>.log.
run_case() {
	local name="$1"
	shift
	local log="$work/$name.log" output="$work/$name.output" migrations="$work/$name-migrations"
	: >"$log"
	: >"$output"
	mkdir -p "$migrations"
	if ! env PTAH_BIN="$fake" PTAH_ACTION_RUN_LOG="$log" GITHUB_OUTPUT="$output" GITHUB_STEP_SUMMARY= \
		INPUT_DB_URL="postgres://check@127.0.0.1/check" INPUT_DIR="." INPUT_MIGRATION_DIR="$migrations" \
		INPUT_OUTPUT_DIR="$work/$name-reports" INPUT_GENERATE=true INPUT_LINT=true "$@" \
		bash "$script" >"$work/$name.stdout" 2>&1; then
		fail "$name: the script exited non-zero"
		sed 's/^/    | /' "$work/$name.stdout" >&2
	fi
}

# count_with prints how many invocations of a command in a log carry a flag.
count_with() {
	local log="$1" command="$2" flag="$3"
	awk -F '\t' -v command="$command" -v flag="$flag" '
		$1 " " $2 == command { for (i = 3; i <= NF; i++) if ($i == flag) { n++; break } }
		END { print n + 0 }
	' "$log"
}

# count_runs prints how many invocations of a command a log holds.
count_runs() {
	awk -F '\t' -v command="$2" '$1 " " $2 == command { n++ } END { print n + 0 }' "$1"
}

expect() {
	local description="$1" want="$2" got="$3"
	checks=$((checks + 1))
	if [ "$want" != "$got" ]; then
		fail "$description: want $want, got $got"
	fi
}

# run_refused runs the script with the inputs given, and requires it to exit 2
# before it runs any operation. A help probe is allowed.
run_refused() {
	local name="$1"
	shift
	local log="$work/$name.log" status=0
	: >"$log"
	env PTAH_BIN="$fake" PTAH_ACTION_RUN_LOG="$log" GITHUB_OUTPUT="$work/$name.output" GITHUB_STEP_SUMMARY= \
		INPUT_DB_URL="postgres://check@127.0.0.1/check" INPUT_DIR="." INPUT_MIGRATION_DIR="$work/$name-migrations" \
		INPUT_OUTPUT_DIR="$work/$name-reports" INPUT_GENERATE=true INPUT_LINT=true "$@" \
		bash "$script" >"$work/$name.stdout" 2>&1 || status=$?
	expect "$name: the script exits 2" 2 "$status"
	expect "$name: no command runs" 0 "$(wc -l <"$log" | tr -d ' ')"
}

run_case allowed INPUT_ALLOW_VALUE_ROUNDING=true
run_case default
run_case "released CLI" LINT_HELP=released
run_case no-lint INPUT_LINT=false LINT_HELP=unknown
run_refused unknown-lint LINT_HELP=unknown
run_refused failed-help LINT_HELP=error
expect "disabled lint skips the help probe" no "$(grep -q '^migrations lint' "$work/no-lint.log.help" && echo yes || echo no)"
expect "disabled lint skips lint" 0 "$(count_runs "$work/no-lint.log" "migrations lint")"
check_lint_dir() {
	local name="$1" flag="$2"
	expect "$name: lint gets the requested directory once" 1 "$(
		awk -F '\t' -v flag="$flag" -v dir="$work/$name-migrations" '
			$1 == "migrations" && $2 == "lint" {
				for (i = 3; i <= NF; i++) {
					if ($i == "--dir" || $i == "--migrations-dir") {
						if ($i != flag || $(i+1) != dir) bad++
						n++
					}
				}
			}
			END { print bad ? -1 : n + 0 }
		' "$work/$name.log"
	)"
}
check_lint_dir default --migrations-dir
check_lint_dir "released CLI" --dir

# The plans ask for their output with the flag the installed CLI has: one plan
# for text, and one for the JSON document the safety verdict is read from.
run_case released-plan PLAN_HELP=released
run_refused unknown-plan PLAN_HELP=unknown
run_refused failed-plan-help PLAN_HELP=error
check_plan_format() {
	local name="$1" flag="$2" other="$3"
	expect "$name: the plans ask for text and for json" json,text "$(
		awk -F '\t' -v flag="$flag" '
			$1 == "migrations" && $2 == "plan" { for (i = 3; i < NF; i++) if ($i == flag) print $(i+1) }
		' "$work/$name.log" | LC_ALL=C sort | paste -sd , -
	)"
	expect "$name: no plan gets $other" 0 "$(count_with "$work/$name.log" "migrations plan" "$other")"
}
check_plan_format default --format --report
check_plan_format released-plan --report --format
run_case schemas INPUT_SCHEMAS=app,audit
run_case unset-schemas "INPUT_SCHEMAS=<from-url>"

# The floor: each case ran every command once, and a stand-in that stopped
# recording reads as zero invocations rather than as a pass.
for name in allowed default schemas unset-schemas; do
	expect "$name: migrations plan runs" 2 "$(count_runs "$work/$name.log" "migrations plan")"
	expect "$name: migrations generate runs" 1 "$(count_runs "$work/$name.log" "migrations generate")"
	expect "$name: migrations lint runs" 1 "$(count_runs "$work/$name.log" "migrations lint")"
done

expect "allow-value-rounding reaches both plans" 2 \
	"$(count_with "$work/allowed.log" "migrations plan" --allow-value-rounding)"
expect "allow-value-rounding reaches generate" 1 \
	"$(count_with "$work/allowed.log" "migrations generate" --allow-value-rounding)"
expect "allow-value-rounding stays away from lint" 0 \
	"$(count_with "$work/allowed.log" "migrations lint" --allow-value-rounding)"
expect "no input passes no --allow-value-rounding to plan" 0 \
	"$(count_with "$work/default.log" "migrations plan" --allow-value-rounding)"
expect "no input passes no --allow-value-rounding to generate" 0 \
	"$(count_with "$work/default.log" "migrations generate" --allow-value-rounding)"

expect "schemas reaches both plans" 2 "$(count_with "$work/schemas.log" "migrations plan" app,audit)"
expect "schemas reaches generate" 1 "$(count_with "$work/schemas.log" "migrations generate" app,audit)"
expect "schemas stays away from lint" 0 "$(count_with "$work/schemas.log" "migrations lint" --schemas)"
for name in default unset-schemas; do
	expect "$name: no --schemas reaches the plans" 0 "$(count_with "$work/$name.log" "migrations plan" --schemas)"
	expect "$name: no --schemas reaches generate" 0 "$(count_with "$work/$name.log" "migrations generate" --schemas)"
done
run_refused empty-schemas INPUT_SCHEMAS=
run_refused blank-schemas "INPUT_SCHEMAS=  "
# Two unset variables joined by a comma: no field names a schema.
run_refused comma-schemas "INPUT_SCHEMAS=,"
run_refused blank-list-schemas "INPUT_SCHEMAS= , "
# White space other than a space: a tab and a line break around the comma.
run_refused tab-list-schemas "INPUT_SCHEMAS=$(printf '\t,\n')"

# The project settings, in the order the script passes them.
project=(INPUT_ENV=ci INPUT_CONFIG=ptah.yaml "INPUT_VARS=$(printf 'region=eu\n\n  tier = a b ')")
run_case project "${project[@]}"
run_case lint-policy "${project[@]}" LINT_CONFIG=policy
run_case env-only INPUT_ENV=ci LINT_CONFIG=policy
run_case env-database INPUT_ENV=ci INPUT_DB_URL=
run_refused no-database INPUT_DB_URL=
run_refused two-databases INPUT_ENV=ci INPUT_DEV_URL=sqlite://dev.db
# with_project prints how many invocations of a command end in the settings.
with_project() {
	awk -F '\t' -v command="$2" -v want="$3" '
		$1 " " $2 == command && index($0 "\t", "\t" want "\t") { n++ }
		END { print n + 0 }
	' "$1"
}
settings="$(printf -- '--config\tptah.yaml\t--env\tci\t--var\tregion=eu\t--var\ttier = a b')"
expect "the project settings reach both plans" 2 "$(with_project "$work/project.log" "migrations plan" "$settings")"
expect "the project settings reach generate" 1 "$(with_project "$work/project.log" "migrations generate" "$settings")"
expect "the project settings reach lint" 1 "$(with_project "$work/project.log" "migrations lint" "$settings")"
expect "a CLI whose lint takes a policy file there gets no project file" 0 \
	"$(count_with "$work/lint-policy.log" "migrations lint" --config)"
expect "nor an environment it cannot find" 0 "$(count_with "$work/lint-policy.log" "migrations lint" --env)"
expect "and the log says so" 1 "$(grep -c '^::warning::.*cannot read the project file ptah.yaml' "$work/lint-policy.stdout")"
expect "the plans still get it" 2 "$(with_project "$work/lint-policy.log" "migrations plan" "$settings")"
expect "an environment of the default file reaches lint of every CLI" 1 \
	"$(count_with "$work/env-only.log" "migrations lint" --env)"
expect "the environment can name the database of the plans" 0 \
	"$(count_with "$work/env-database.log" "migrations plan" --db-url)"
expect "no input passes no project setting" 0 "$(grep -cE -- '--(config|env|var|dev-url)' "$work/default.log" || true)"

run_case lint-replay INPUT_LINT_DEV_URL=sqlite://lint.db
expect "lint-dev-url reaches lint" 1 "$(count_with "$work/lint-replay.log" "migrations lint" sqlite://lint.db)"
expect "lint-dev-url stays away from the plans" 0 "$(count_with "$work/lint-replay.log" "migrations plan" --dev-url)"

# A project in a subdirectory, as the checkout of a repository with several
# services holds it. The script starts at the checkout.
checkout="$work/checkout"
mkdir -p "$checkout/services/api/migrations"
touch "$checkout/services/api/migrations/ptah.sum"
validate_dir="$work/validate-help"
cat >"$validate_dir" <<FAKE
#!/usr/bin/env bash
if [[ "\$3" == --help && "\$2" != lint && "\$2" != plan ]]; then
	echo "      --migrations-dir string      Migration directory"
	exit 0
fi
exec "$fake" "\$@"
FAKE
chmod +x "$validate_dir"
(cd "$checkout" && run_case subdirectory PTAH_BIN="$validate_dir" INPUT_WORKING_DIRECTORY=services/api/ INPUT_MIGRATION_DIR=migrations \
	INPUT_OUTPUT_DIR=reports GENERATE_FILE=migrations/2_b.up.sql && [ "$failures" -eq 0 ]) || fail "the subdirectory run"
expect "every command runs in the working directory" "$(cd "$checkout/services/api" && pwd -P)" \
	"$(sort -u "$work/subdirectory.log.cwd")"
expect "the list of new files starts at the checkout" services/api/migrations/2_b.up.sql \
	"$(cat "$checkout/services/api/reports/ptah-generated.txt")"
expect "so does the integrity file" generated-sum-path=services/api/migrations/ptah.sum \
	"$(grep '^generated-sum-path=' "$work/subdirectory.output")"
expect "the reports are found from any directory" "$(cd "$checkout/services/api/reports" && pwd)/ptah-lint.json" \
	"$(sed -n 's/^lint-path=//p' "$work/subdirectory.output")"
run_refused missing-directory INPUT_WORKING_DIRECTORY=services/none

# The job summary lists the findings.
run_case summary GITHUB_STEP_SUMMARY="$work/summary.md" GITHUB_ACTION_PATH="$repo_root/.github/actions/ptah" \
	LINT_REPORT='{"findings":[{"severity":"error","rule":"r1","file":"m/1.sql","line":2,"message":"why"}]}'
expect "the job summary lists a finding" 1 "$(grep -cF '| error | <code>r1</code> | <code>m/1.sql:2</code> | why |' "$work/summary.md")"

# Drive the comment, check run and last shell step with the outputs from run.sh.
run_case refused GENERATE_FAILURE=2
run_case disabled INPUT_GENERATE=false
node - "$work" <<'NODE'
const assert = require("node:assert/strict");
const fs = require("node:fs");
const { spawnSync } = require("node:child_process");
const action = process.cwd() + "/.github/actions/ptah/";
const yaml = fs.readFileSync(action + "action.yml", "utf8");
const { buildComment } = require(action + "comment.js");
const check = require(action + "check-run.js");
async function verify(name, code, enabled) {
  const values = new Map(fs.readFileSync(process.argv[2] + "/" + name + ".output", "utf8")
    .trimEnd().split("\n").map(line => [line.slice(0, line.indexOf("=")), line.slice(line.indexOf("=") + 1)]));
  const step = title => yaml.split("    - name: " + title + "\n")[1].split("\n    - name:")[0];
  function env(title) {
    return Object.fromEntries([...step(title).matchAll(/^\s+(\w+): \$\{\{ steps\.run\.outputs\.([\w-]+) \}\}/gm)]
      .map(([, key, output]) => [key, values.get(output)]));
  }
  assert.equal(values.get("generate-exit-code"), String(code));
  assert.equal(Boolean(values.get("generate-path")), enabled);
  const original = process.env;
  process.env = env("Comment on pull request");
  const body = buildComment();
  assert.equal(body.includes("Generate command: exit " + code), enabled);
  assert.equal(body.includes("invalid migration name"), code !== 0);
  process.env = env("Set destructive-change check run");
  let verdict;
  await check({ context: { repo: {}, sha: "test", payload: {} },
    github: { rest: { checks: { create: result => { verdict = result; } } } } });
  assert.equal(verdict.conclusion, code === 0 ? "success" : "failure");
  if (name === "default") {
    fs.writeFileSync(process.env.PTAH_SAFETY_PATH, JSON.stringify({ destructive: true, highest: "destructive" }));
    for (const [safety, expected] of [["1", "failure"], ["0", "success"]]) {
      process.env.PTAH_SAFETY_EXIT_CODE = safety;
      await check({ context: { repo: {}, sha: "test", payload: {} },
        github: { rest: { checks: { create: result => { verdict = result; } } } } });
      assert.equal(verdict.conclusion, expected);
      assert.match(verdict.output.title, /destructive/);
      assert.equal(verdict.output.title.includes("allowed"), safety === "0");
    }
  }
  process.env = original;
  const title = "Fail on Ptah errors";
  const script = step(title).match(/^ {6}run: "\$GITHUB_ACTION_PATH\/([\w-]+\.sh)"$/m);
  assert.ok(script, title + " runs a script of the action");
  assert.equal(spawnSync("bash", [action + script[1]], { env: { PATH: original.PATH, ...env(title) } }).status, code);
}
async function verifyUnits() {
  const comment = require(action + "comment.js");
  const original = process.env;
  const comments = [];
  const checks = [];
  const github = {
    paginate: async () => comments,
    rest: {
      issues: {
        createComment: ({ body }) => comments.push({ body, id: comments.length, user: { type: "Bot" } }),
        updateComment: ({ comment_id, body }) => { comments[comment_id].body = body; },
      },
      checks: { create: result => checks.push(result) },
    },
  };
  const context = { repo: {}, payload: { pull_request: { number: 1, head: { sha: "test" } } } };
  assert.equal(yaml.split("PTAH_UNIT_NAME: ${{ inputs.name }}").length - 1, 2);
  for (const [name, status] of [["orders", "1"], ["billing", "0"], ["billing", "1"], ["", "0"], ["", "0"]]) {
    process.env = { PTAH_UNIT_NAME: name, PTAH_PLAN_EXIT_CODE: "0", PTAH_GENERATE_EXIT_CODE: "0",
      PTAH_LINT_EXIT_CODE: "0", PTAH_SAFETY_EXIT_CODE: status };
    await comment({ context, github });
    await check({ context, github });
  }
  assert.equal(comments.length, 3);
  assert.match(comments[0].body, /## Ptah migration plan \(orders\)/);
  assert.match(comments[1].body, /## Ptah migration plan \(billing\)/);
  assert.match(comments[1].body, /Safety command: exit 1/);
  assert.ok(comments[2].body.startsWith("<!-- ptah-action-comment -->\n## Ptah migration plan\n"));
  assert.equal(checks[0].name, "Ptah destructive-change verdict (orders)");
  assert.equal(checks[1].name, "Ptah destructive-change verdict (billing)");
  assert.equal(checks[3].name, "Ptah destructive-change verdict");
  assert.deepEqual(checks.map(check => check.conclusion), ["failure", "success", "failure", "success", "success"]);
  process.env.PTAH_UNIT_NAME = "orders\n## billing";
  assert.throws(buildComment, /name/);
  process.env = original;
}
(async () => {
  await verifyUnits();
  await verify("refused", 2, true);
  await verify("default", 0, true);
  await verify("disabled", 0, false);
})().catch(error => { console.error(error); process.exitCode = 1; });
NODE

if [ "$failures" -ne 0 ]; then
	echo "check-action-run: $failures of $checks checks failed" >&2
	exit 1
fi
echo "check-action-run: OK ($checks checks)"
