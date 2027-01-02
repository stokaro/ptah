#!/usr/bin/env bash
# Merges the base branch into a branch that adds migrations. When the two
# conflict in the integrity file alone, it moves the branch's migrations after
# those of the base, writes the integrity file again, commits and pushes.
#
# A clean merge changes nothing: GitHub can merge such a branch itself. A
# conflict in any other file ends the step, because a person has to resolve it.
set -euo pipefail

ptah="${PTAH_BIN:?PTAH_BIN is required}"
dir="${INPUT_MIGRATION_DIR:-migrations}"
dir="${dir#./}"
dir="${dir%/}"
base="${INPUT_BASE_BRANCH:?base-branch is required outside a repository event}"
branch="${INPUT_BRANCH:?branch is required}"

fail() {
	printf '::error::%s\n' "$1"
	exit 1
}
nothing() {
	printf '%s\n' "$1"
	printf 'rebased=false\ncommit=\n' >>"$GITHUB_OUTPUT"
	exit 0
}

# Git prints a path with other letters than ASCII in quotes unless it is told not
# to, and the paths are compared below.
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=core.quotePath GIT_CONFIG_VALUE_0=false

work="$(mktemp -d)"
merging=false
cleanup() {
	rm -rf "$work"
	if [[ "$merging" == true ]]; then
		git reset --quiet --hard "$head"
		git clean --quiet -fd -- "$dir"
	fi
}
trap cleanup EXIT

[[ "$branch" != "$base" ]] || nothing "$branch is the base branch, so there is nothing to rebase."
[[ "$(git rev-parse --is-shallow-repository)" == false ]] ||
	fail "The checkout has no history to merge. Set fetch-depth: 0 for actions/checkout."
[[ -z "$(git status --porcelain)" ]] || fail "The checkout has uncommitted changes."
parent='(^|/)\.\.(/|$)'
[[ "$dir" != /* && ! "$dir" =~ $parent ]] || fail "migration-dir has to be a directory of the checkout, and $dir is not."

git fetch --quiet --no-tags origin \
	"+refs/heads/$base:refs/remotes/origin/$base" "+refs/heads/$branch:refs/remotes/origin/$branch" ||
	fail "Cannot fetch $base and $branch from origin. A branch of a fork is not in this repository, so the action cannot rebase it."
head="$(git rev-parse HEAD)"
[[ "$head" == "$(git rev-parse "refs/remotes/origin/$branch")" ]] ||
	fail "The checkout is not the newest commit of $branch. Set ref: $branch for actions/checkout."
# A migration is published once its branch merged, and it keeps its version.
if git merge-base --is-ancestor "$head" "refs/remotes/origin/$base"; then
	nothing "$branch is merged into $base, so its migrations keep their versions."
fi

identity=(-c user.name='github-actions[bot]' -c user.email='41898282+github-actions[bot]@users.noreply.github.com')
merging=true
if git "${identity[@]}" merge --quiet --no-commit --no-ff "refs/remotes/origin/$base" >"$work/merge" 2>&1; then
	nothing "$branch merges into $base without a conflict."
fi
conflicts="$(git diff --name-only --diff-filter=U)"
[[ -n "$conflicts" ]] || fail "git merge failed: $(tr '\n' ' ' <"$work/merge")"
sum="$dir/ptah.sum"
format=ptah
if [[ "$conflicts" == "$dir/atlas.sum" ]]; then
	sum="$dir/atlas.sum"
	format=atlas
fi
if [[ "$conflicts" != "$sum" ]]; then
	fail "$branch conflicts with $base in $(grep -Fxv -- "$sum" <<<"$conflicts" | paste -sd, - | sed 's/,/, /g'). Resolve it by hand."
fi

# run_ptah runs a migrations command over a directory. Some releases call the
# flag of the directory --dir in some of the commands.
run_ptah() {
	local verb="$1" target="$2" flag=--migrations-dir
	shift 2
	grep -Eq '^[[:space:]]*--migrations-dir[[:space:]]+string' <<<"$("$ptah" migrations "$verb" --help)" || flag=--dir
	"$ptah" migrations "$verb" "$flag" "$target" --dir-format "$format" "$@"
}

# The integrity file is written again below, which would approve any edit of a
# migration. So both sides have to agree with their own integrity file first.
check_side() {
	local name="$1" commit="$2"
	mkdir -p "$work/side"
	git archive "$commit" -- "$dir" | tar -x -C "$work/side"
	run_ptah validate "$work/side/$dir" >"$work/validate" 2>&1 ||
		fail "The migrations of $name do not match $sum: $(tail -n 1 "$work/validate")"
	rm -rf "$work/side"
}
check_side "$branch" "$head"
check_side "$base" "refs/remotes/origin/$base"

# files prints the migration files of a commit, without the directory.
files() {
	git ls-tree --name-only "$1" -- "$dir/" | sed "s|^.*/||" | grep '\.sql$' | LC_ALL=C sort
}
files "$head" >"$work/branch"
files "refs/remotes/origin/$base" >"$work/base"
comm -23 "$work/branch" "$work/base" >"$work/added"

# number prints the version of a file name so that a string comparison orders
# it: a Ptah version is a number, an Atlas version is text.
number() {
	local version="${1%%_*}"
	version="${version%.sql}"
	if [[ "$format" == ptah ]]; then
		[[ "$version" =~ ^[0-9]{1,19}$ ]] || return 1
		printf '%020d\n' "$((10#$version))"
	else
		printf '%s\n' "$version"
	fi
}
versions() {
	while IFS= read -r file; do
		# A file without a version, such as a repeatable migration, has no place
		# in the order.
		number "$file" || true
	done <"$1" | LC_ALL=C sort -u
}
last="$(versions "$work/base" | tail -n 1)"
versions "$work/added" >"$work/moving"
first="$(head -n 1 "$work/moving")"
if [[ -z "$first" ]]; then
	fail "$branch adds no versioned migration, and $sum still conflicts with $base. Resolve it by hand."
fi

if [[ -z "$last" || "$(printf '%s\n%s\n' "$first" "$last" | LC_ALL=C sort | tail -n 1)" == "$first" && "$first" != "$last" ]]; then
	# Every new migration runs after those of the base already.
	run_ptah hash "$dir" | tee "$work/moved"
else
	# Two branches can take the same version. Ptah does not read a directory
	# with two migrations of one version, so the branch's gets a free one first.
	top="$(versions "$work/branch" | cat - <(versions "$work/base") | LC_ALL=C sort | tail -n 1)"
	: >"$work/order"
	while IFS= read -r version; do
		if grep -Fxq -- "$version" <(versions "$work/base"); then
			[[ "$top" =~ ^[0-9]{1,20}$ ]] || fail "$branch and $base both add version $version, and $top has no next version."
			free="$(printf "%0${#top}d" "$((10#$top + 1))")"
			top="$free"
			while IFS= read -r file; do
				[[ "$(number "$file" || true)" == "$version" ]] || continue
				old="${file%%_*}"
				new="$free"
				if [[ "$format" == ptah ]]; then
					new="$(printf "%0${#old}d" "$((10#$free))")"
				fi
				git mv -- "$dir/$file" "$dir/$new${file#"$old"}"
			done <"$work/added"
			printf 'Version %s is taken on %s, so the migration gets a new one.\n' "$version" "$base"
			version="$free"
		fi
		printf '%s\n' "$version" >>"$work/order"
	done <"$work/moving"
	: >"$work/moved"
	while IFS= read -r version; do
		if [[ "$format" == ptah ]]; then
			version="$((10#$version))"
		fi
		# One call for each version, in ascending order, keeps their order. A
		# migration that is the last one already needs no move.
		if ! run_ptah rebase "$dir" --version "$version" >"$work/rebase" 2>&1; then
			grep -q 'already last' "$work/rebase" || fail "Migration $version cannot be moved: $(tail -n 1 "$work/rebase")"
			run_ptah hash "$dir" >"$work/rebase"
		fi
		grep -v '^warning: --db-url not provided' "$work/rebase" | tee -a "$work/moved"
	done <"$work/order"
fi
run_ptah validate "$dir"

git add --all -- "$dir"
git "${identity[@]}" commit --quiet -m "Merge $base and move the new migrations after it"
merging=false
if [[ "${INPUT_PUSH:-true}" == true ]]; then
	git push --quiet origin "HEAD:refs/heads/$branch"
fi
commit="$(git rev-parse HEAD)"
printf 'rebased=true\ncommit=%s\n' "$commit" >>"$GITHUB_OUTPUT"
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
	{
		printf '## Ptah migrations rebased\n\n%s conflicted with %s only in %s. Commit %s resolves it.\n\n' "$branch" "$base" "$sum" "$commit"
		# shellcheck disable=SC2016 # the backticks are Markdown
		printf '```text\n%s\n```\n' "$(cat "$work/moved")"
	} >>"$GITHUB_STEP_SUMMARY"
fi
