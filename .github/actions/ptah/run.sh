#!/usr/bin/env bash
set -euo pipefail

ptah_bin="${PTAH_BIN:?PTAH_BIN is required}"
action_path="${GITHUB_ACTION_PATH:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)}"

# Every relative path of a run starts at the working directory. The comment and
# the workflow read the paths this script reports at the root of the checkout,
# so a path that leaves the script is absolute or carries the directory.
path_prefix=""
working_directory="${INPUT_WORKING_DIRECTORY:-}"
if [[ -n "$working_directory" ]]; then
	if [[ ! -d "$working_directory" ]]; then
		echo "working-directory $working_directory is not a directory" >&2
		exit 2
	fi
	path_prefix="${working_directory%/}/"
	cd "$working_directory"
fi

output_dir="${INPUT_OUTPUT_DIR:-}"
if [[ -z "$output_dir" ]]; then
	output_dir="$(mktemp -d)"
else
	mkdir -p "$output_dir"
	if [[ -n "$path_prefix" ]]; then
		output_dir="$(cd "$output_dir" && pwd)"
	fi
fi

plan_path="$output_dir/ptah-plan.txt"
safety_path="$output_dir/ptah-safety.json"
safety_error_path="$output_dir/ptah-safety.stderr.txt"
lint_path="$output_dir/ptah-lint.json"
lint_error_path="$output_dir/ptah-lint.stderr.txt"

# The desired schema is forwarded, never reinterpreted: each selector maps to
# the flag Ptah already has, and Ptah decides what a source means.
#
# `dir` defaults to empty, so a run selecting a SQL file does not scan the
# working directory for Go entities and compose a schema nobody asked for. The
# fallback below scans the current directory only for a run that selects
# nothing at all.
read_lines() {
	printf '%s\n' "$1" | while IFS= read -r line; do
		line="${line#"${line%%[![:space:]]*}"}"
		line="${line%"${line##*[![:space:]]}"}"
		[[ -n "$line" ]] && printf '%s\n' "$line"
	done
}

if [[ -n "${INPUT_SCHEMA_FORMAT:-}" && -z "${INPUT_SCHEMA_CMD:-}" ]]; then
	echo "schema-format selects the output format of schema-cmd, which is not set" >&2
	exit 2
fi

source_args=()
while IFS= read -r root; do
	source_args+=(--root-dir "$root")
done < <(read_lines "${INPUT_DIR:-}")
while IFS= read -r file; do
	source_args+=(--schema-file "$file")
done < <(read_lines "${INPUT_SCHEMA_FILE:-}")
if [[ -n "${INPUT_SCHEMA_CMD:-}" ]]; then
	source_args+=(--schema-cmd "$INPUT_SCHEMA_CMD")
	if [[ -n "${INPUT_SCHEMA_FORMAT:-}" ]]; then
		source_args+=(--schema-format "$INPUT_SCHEMA_FORMAT")
	fi
fi
if [[ "${#source_args[@]}" -eq 0 ]]; then
	source_args=(--root-dir .)
fi

# The schemas input defaults to a marker no workflow writes, so a run that
# leaves the input out is told apart from one that sets it to a value that
# names no schema: an empty string, such as an unset repository variable, or a
# list of such values, such as "${{ vars.A }},${{ vars.B }}" with both unset.
# The first lets db-url decide which schemas are read. The second is refused
# before anything runs, as Ptah refuses such a PTAH_SCHEMAS or --schemas: read
# as absent, it would plan, and comment on, every schema the URL reaches rather
# than the ones the workflow meant. Removing white space and commas leaves
# nothing of such a value; a quoted field such as "" is left for Ptah to refuse.
schemas_unset='<from-url>'
schemas="${INPUT_SCHEMAS-$schemas_unset}"
if [[ "$schemas" != "$schemas_unset" && -z "${schemas//[[:space:],]/}" ]]; then
	echo "schemas names no schema: give it a value, or leave the input out to let db-url decide which schemas are read" >&2
	exit 2
fi

migration_dir="${INPUT_MIGRATION_DIR:-migrations}"
if [[ -n "${INPUT_DEV_URL:-}" && -z "${INPUT_DB_URL:-}" ]]; then
	database_args=(--replay --dev-url "$INPUT_DEV_URL" --migrations-dir "$migration_dir")
	generate_database_args=("${database_args[@]}")
elif [[ -n "${INPUT_DB_URL:-}" && -z "${INPUT_DEV_URL:-}" ]]; then
	database_args=(--db-url "$INPUT_DB_URL")
	generate_database_args=("${database_args[@]}" --migrations-dir "$migration_dir")
elif [[ -n "${INPUT_ENV:-}" && -z "${INPUT_DB_URL:-}" ]]; then
	# The project environment names the database.
	database_args=()
	generate_database_args=(--migrations-dir "$migration_dir")
else
	echo "Set exactly one of db-url and dev-url, or env for a project environment that names the database." >&2
	exit 2
fi
project_args=()
if [[ -n "${INPUT_CONFIG:-}" ]]; then
	project_args+=(--config "$INPUT_CONFIG")
fi
if [[ -n "${INPUT_ENV:-}" ]]; then
	project_args+=(--env "$INPUT_ENV")
fi
while IFS= read -r var; do
	project_args+=(--var "$var")
done < <(read_lines "${INPUT_VARS:-}")
common_args=(migrations plan "${source_args[@]}" ${database_args[@]+"${database_args[@]}"} ${project_args[@]+"${project_args[@]}"})
if [[ "$schemas" != "$schemas_unset" ]]; then
	common_args+=(--schemas "$schemas")
fi
# The plan and the generation read the rows of a column whose type change rounds
# or cuts its values, and refuse while a row would change. The flag
# reads no environment variable, so the input is the only way to ask, and it
# reaches every command that reads those rows.
allow_value_rounding="false"
if [[ "${INPUT_ALLOW_VALUE_ROUNDING:-false}" == "true" ]]; then
	allow_value_rounding="true"
	common_args+=(--allow-value-rounding)
fi

# The action and the CLI ship independently. Check the installed binary
# before generating files. Match flag declarations so --dir-format and
# examples in the help text cannot select a directory flag.
read_help() {
	if ! help="$("$ptah_bin" migrations "$1" --help)"; then
		echo "Could not read ptah migrations $1 --help" >&2
		exit 2
	fi
}
directory_flag() {
	read_help "$1"
	if grep -Eq '^[[:space:]]*--migrations-dir[[:space:]]+string([[:space:]]|$)' <<<"$help"; then
		echo --migrations-dir
	elif grep -Eq '^[[:space:]]*--dir[[:space:]]+string([[:space:]]|$)' <<<"$help"; then
		echo --dir
	else
		echo "ptah migrations $1 requires a CLI with --migrations-dir or --dir" >&2
		exit 2
	fi
}

# The plan takes the form of its output with --format, or with --report in an
# older CLI.
plan_format_flag() {
	read_help plan
	if grep -Eq '^[[:space:]]*--format[[:space:]]+string([[:space:]]|$)' <<<"$help"; then
		echo --format
	elif grep -Eq '^[[:space:]]*--report[[:space:]]+string([[:space:]]|$)' <<<"$help"; then
		echo --report
	else
		echo "ptah migrations plan requires a CLI with --format or --report" >&2
		exit 2
	fi
}

# An older CLI reads --config of lint as a lint policy file, and a project file
# there ends the lint with a parse error. Its help says which file it takes.
reads_project_file() {
	read_help "$1"
	grep -Eq '^[[:space:]]*--config[[:space:]]+string[[:space:]]+Path to a ptah\.yaml' <<<"$help"
}

lint_dir_flag=""
lint_project_args=()
validate_dir_flag=""
hash_dir_flag=""
if [[ "${INPUT_LINT:-true}" == "true" ]]; then
	lint_dir_flag="$(directory_flag lint)"
	if [[ "${#project_args[@]}" -ne 0 ]]; then
		if [[ -z "${INPUT_CONFIG:-}" ]] || reads_project_file lint; then
			lint_project_args=("${project_args[@]}")
		else
			echo "::warning::This version of ptah migrations lint cannot read the project file ${INPUT_CONFIG}, so lint ran without it. Update Ptah, or set working-directory to the directory of the file and leave config out."
		fi
	fi
fi
if [[ "${INPUT_GENERATE:-false}" == "true" && ( -e "$migration_dir/ptah.sum" || -L "$migration_dir/ptah.sum" ) ]]; then
	validate_dir_flag="$(directory_flag validate)"
	hash_dir_flag="$(directory_flag hash)"
fi
format_flag="$(plan_format_flag)"

set +e
"$ptah_bin" "${common_args[@]}" "$format_flag" text >"$plan_path" 2>&1
plan_status="$?"

safety_args=("${common_args[@]}" "$format_flag" json --check-destructive)
if [[ "${INPUT_ALLOW_DESTRUCTIVE:-false}" == "true" ]]; then
	safety_args+=(--allow-destructive)
fi
"$ptah_bin" "${safety_args[@]}" >"$safety_path" 2>"$safety_error_path"
safety_status="$?"

# reported_path prints a path of the working directory as the steps after this
# one read it.
reported_path() {
	case "$1" in
		/*) printf '%s\n' "$1" ;;
		*) printf '%s\n' "$path_prefix$1" ;;
	esac
}

generated_sum_path=""
generate_status="0"
generate_path=""
generated_list_path="$output_dir/ptah-generated.txt"
: >"$generated_list_path"
if [[ "${INPUT_GENERATE:-false}" == "true" ]]; then
	mkdir -p "$migration_dir"
	# The directory is compared before and after rather than parsing the
	# command's prose: the file names carry a timestamp the caller cannot
	# predict, and a message format is a worse contract than the filesystem.
	before="$(mktemp)"
	after="$(mktemp)"
	find "$migration_dir" -type f -name '*.sql' | LC_ALL=C sort >"$before"
	generate_args=(migrations generate "${source_args[@]}" "${generate_database_args[@]}" ${project_args[@]+"${project_args[@]}"})
	if [[ -n "${INPUT_GENERATE_NAME:-}" ]]; then
		generate_args+=(--name "$INPUT_GENERATE_NAME")
	fi
	# The files cover the schemas the plan covered, not every schema the URL
	# reaches.
	if [[ "$schemas" != "$schemas_unset" ]]; then
		generate_args+=(--schemas "$schemas")
	fi
	if [[ "$allow_value_rounding" == "true" ]]; then
		generate_args+=(--allow-value-rounding)
	fi
	generate_path="$output_dir/ptah-generate.txt"
	# Never authorize an unrelated edit by hashing a directory that failed validation.
	: >"$generate_path"
	if [[ -n "$validate_dir_flag" ]]; then
		"$ptah_bin" migrations validate "$validate_dir_flag" "$migration_dir" ${project_args[@]+"${project_args[@]}"} >>"$generate_path" 2>&1
		generate_status="$?"
	fi
	if [[ "$generate_status" == 0 ]]; then
		"$ptah_bin" "${generate_args[@]}" >>"$generate_path" 2>&1
		generate_status="$?"
	fi
	find "$migration_dir" -type f -name '*.sql' | LC_ALL=C sort >"$after"
	comm -13 "$before" "$after" | while IFS= read -r file; do
		reported_path "$file"
	done >"$generated_list_path"
	rm -f "$before" "$after"
	if [[ "$generate_status" == 0 && -n "$hash_dir_flag" && -s "$generated_list_path" ]]; then
		"$ptah_bin" migrations hash "$hash_dir_flag" "$migration_dir" >>"$generate_path" 2>&1
		generate_status="$?"
		if [[ "$generate_status" == 0 ]]; then
			generated_sum_path="$(reported_path "$migration_dir/ptah.sum")"
		fi
	fi
fi

lint_status="0"
if [[ -n "$lint_dir_flag" ]]; then
	lint_args=(migrations lint "$lint_dir_flag" "$migration_dir" --format json --fail-on "${INPUT_LINT_FAIL_ON:-error}")
	if [[ -n "${INPUT_DIALECT:-}" ]]; then
		lint_args+=(--dialect "$INPUT_DIALECT")
	fi
	if [[ -n "${INPUT_LINT_DEV_URL:-}" ]]; then
		lint_args+=(--dev-url "$INPUT_LINT_DEV_URL")
	fi
	lint_args+=(${lint_project_args[@]+"${lint_project_args[@]}"})
	# Scope the lint to a changeset when the caller named one. Without this the
	# action lints the whole directory on every run, which on a repository with
	# history means reporting migrations that shipped long ago and cannot be
	# edited -- an immutable history is not a changeset, and with the default
	# fail-on the gate is then permanently red (stokaro/ptah-action#6).
	#
	# --git-base wins over --latest: a pull request has a real changeset, and
	# the count is the fallback for a build that has none.
	if [[ -n "${INPUT_LINT_GIT_BASE:-}" ]]; then
		lint_args+=(--git-base "$INPUT_LINT_GIT_BASE")
	elif [[ -n "${INPUT_LINT_LATEST:-}" ]]; then
		lint_args+=(--latest "$INPUT_LINT_LATEST")
	fi
	"$ptah_bin" "${lint_args[@]}" >"$lint_path" 2>"$lint_error_path"
	lint_status="$?"
else
	printf '{"failed":false,"findings":[]}\n' >"$lint_path"
	: >"$lint_error_path"
fi
set -e

destructive="$(
	node - "$safety_path" <<'NODE'
const fs = require("fs");
try {
  const report = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));
  console.log(report.destructive ? "true" : "false");
} catch {
  console.log("unknown");
}
NODE
)"

{
	printf 'plan-path=%s\n' "$plan_path"
	printf 'safety-path=%s\n' "$safety_path"
	printf 'safety-error-path=%s\n' "$safety_error_path"
	printf 'lint-path=%s\n' "$lint_path"
	printf 'lint-error-path=%s\n' "$lint_error_path"
	printf 'plan-exit-code=%s\n' "$plan_status"
	printf 'safety-exit-code=%s\n' "$safety_status"
	printf 'lint-exit-code=%s\n' "$lint_status"
	printf 'destructive=%s\n' "$destructive"
	printf 'generate-path=%s\n' "$generate_path"
	printf 'generate-exit-code=%s\n' "$generate_status"
	printf 'generated-sum-path=%s\n' "$generated_sum_path"
	printf 'generated-list-path=%s\n' "$generated_list_path"
	printf 'generated-count=%s\n' "$(wc -l <"$generated_list_path" | tr -d ' ')"
} >>"$GITHUB_OUTPUT"

if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
	{
		printf '## Ptah migration plan\n\n'
		printf '| Check | Result |\n'
		printf '| --- | --- |\n'
		printf '| Plan | exit %s |\n' "$plan_status"
		printf '| Safety | exit %s, destructive: %s |\n' "$safety_status" "$destructive"
		printf '| Lint | exit %s |\n' "$lint_status"
		if [[ "${INPUT_GENERATE:-false}" == "true" ]]; then
			printf '| Generate | exit %s, %s file(s) |\n' \
				"$generate_status" "$(wc -l <"$generated_list_path" | tr -d ' ')"
		fi
		PTAH_LINT_PATH="$lint_path" PTAH_WORKING_DIRECTORY="$working_directory" node "$action_path/findings.js"
	} >>"$GITHUB_STEP_SUMMARY"
fi
