#!/usr/bin/env bash
# Holds the unit tests to a share of the statements they run: one floor for the
# whole set, and one for each package of scripts/data/coverage-floors.tsv.
#
# A package's own tests count, not the tests of its callers, because the run
# passes no -coverpkg. The total alone hides a package: migration/migrator has
# about 4% of the statements, so it could lose every test and the total would
# fall by three points.
#
#   scripts/check-coverage.sh                  runs the tests and checks both
#   scripts/check-coverage.sh --profile FILE   checks a profile that exists
#   scripts/check-coverage.sh --propose FILE   prints floors for a profile
#   scripts/check-coverage.sh --selftest       proves that it can refuse
set -euo pipefail

threshold="${PTAH_COVERAGE_THRESHOLD:-70.0}"
profile="${PTAH_COVERAGE_PROFILE:-coverage.out}"
floors="${PTAH_COVERAGE_FLOORS:-scripts/data/coverage-floors.tsv}"

roots=(./atlascompat/... ./catalog/... ./config/... ./core/... ./dbschema/... ./dialect/...
	./engine/... ./feature/... ./internal/... ./migration/...)
# Packages that exist for tests or as examples.
excluded=(/internal/dbschema/dbtest /internal/examples /internal/testutils /migration/generator/example)

# packages prints the measured packages, and refuses an exclusion that matches
# none, which is a package that moved.
packages() {
	local all pattern
	all="$(go list "${roots[@]}")"
	for pattern in "${excluded[@]}"; do
		if ! grep -qE "$pattern(/|\$)" <<<"$all"; then
			printf 'check-coverage: the exclusion %s matches no package\n' "$pattern" >&2
			return 1
		fi
		all="$(grep -vE "$pattern(/|\$)" <<<"$all")"
	done
	printf '%s\n' "$all"
}

# propose prints a floor for each large package that its own tests cover well:
# three points below the share it has. The tests of a caller cover the others,
# such as the embedding store, which needs a server.
propose() {
	awk '
		BEGIN { FS = "[ \t]+" }
		/^mode:/ { next }
		{ statements[$1] = $2; if ($3 > 0) hit[$1] = 1 }
		END {
			for (block in statements) {
				name = block
				sub(/:[^:]*$/, "", name)
				sub(/\/[^\/]*$/, "", name)
				sub(/^ptah\.run\//, "", name)
				of[name] += statements[block]
				if (block in hit) in_[name] += statements[block]
			}
			for (name in of) {
				share = 100 * in_[name] / of[name]
				if (of[name] >= 1000 && share >= 60) printf "%s\t%d\n", name, int(share) - 3
			}
		}
	' "$1" | LC_ALL=C sort
}

# check reads a profile and prints each floor that is not met. A block that two
# test binaries report is counted once, as `go tool cover` counts it.
check() {
	awk -v threshold="$threshold" -v floors="$floors" '
		BEGIN {
			FS = "[ \t]+"
			while ((getline line < floors) > 0) {
				if (line ~ /^(#|$)/) continue
				split(line, row, "\t")
				floor[row[1]] = row[2] + 0
				listed++
			}
			if (listed == 0) { printf "check-coverage: %s lists no package\n", floors; failed = 1 }
		}
		/^mode:/ { next }
		{
			statements[$1] = $2
			if ($3 > 0) hit[$1] = 1
		}
		END {
			for (block in statements) {
				name = block
				sub(/:[^:]*$/, "", name)
				sub(/\/[^\/]*$/, "", name)
				sub(/^ptah\.run\//, "", name)
				total += statements[block]; of[name] += statements[block]
				if (block in hit) { covered += statements[block]; in_[name] += statements[block] }
			}
			for (name in floor) {
				if (!(name in of)) {
					printf "check-coverage: %s has a floor and no measured statement\n", name
					failed = 1
					continue
				}
				share = 100 * in_[name] / of[name]
				if (share < floor[name]) {
					printf "check-coverage: %s is at %.1f%%, below its floor of %.1f%%\n", name, share, floor[name]
					failed = 1
				}
			}
			share = total ? 100 * covered / total : 0
			if (share < threshold) {
				printf "check-coverage: the total is at %.1f%%, below %.1f%%\n", share, threshold
				failed = 1
			}
			if (failed) exit 1
			printf "check-coverage: OK (%.1f%% of %d statements, %d package floors)\n", share, total, listed
		}
	' "$1"
}

selftest() {
	local work
	work="$(mktemp -d)"
	# shellcheck disable=SC2064 # the directory is known now
	trap "rm -rf '$work'" EXIT
	floors="$work/floors.tsv"
	threshold=70
	expect() {
		local description="$1" want="$2" needle="$3" output status=0
		output="$(check "$work/profile")" || status=$?
		if [ "$status" -ne "$want" ] || ! grep -qF -- "$needle" <<<"$output"; then
			printf 'check-coverage: selftest: %s: exit %s, want %s with "%s"\n%s\n' "$description" "$status" "$want" "$needle" "$output" >&2
			exit 1
		fi
	}
	# One block is reported by two test binaries, and hit in one of them.
	printf 'mode: atomic\nptah.run/core/a/x.go:1.1,2.2 90 0\nptah.run/core/a/x.go:1.1,2.2 90 4\nptah.run/core/a/x.go:3.1,4.2 10 0\nptah.run/engine/b/y.go:1.1,2.2 10 1\nptah.run/engine/b/y.go:3.1,4.2 10 0\n' >"$work/profile"
	printf '# package\tfloor\ncore/a\t89\nengine/b\t50\n' >"$floors"
	expect "a profile above every floor" 0 "OK (83.3% of 120 statements, 2 package floors)"
	printf 'core/a\t89\nengine/b\t51\n' >"$floors"
	expect "a package below its floor" 1 "engine/b is at 50.0%, below its floor of 51.0%"
	printf 'core/a\t89\nengine/gone\t10\n' >"$floors"
	expect "a floor for a package that moved" 1 "engine/gone has a floor and no measured statement"
	printf '# nothing\n' >"$floors"
	expect "an empty list of floors" 1 "lists no package"
	printf 'core/a\t89\n' >"$floors"
	threshold=84
	expect "a total below the threshold" 1 "the total is at 83.3%, below 84.0%"
	printf 'check-coverage: selftest OK\n'
}

case "${1:-}" in
	"")
		measured="$(packages)"
		# shellcheck disable=SC2086 # one word for each package
		go test -covermode=atomic -coverprofile="$profile" $measured
		check "$profile"
		;;
	--profile) check "$2" ;;
	--propose) propose "$2" ;;
	--packages) packages ;;
	--selftest) selftest ;;
	*)
		printf 'usage: %s [--profile FILE | --propose FILE | --packages | --selftest]\n' "$0" >&2
		exit 2
		;;
esac
