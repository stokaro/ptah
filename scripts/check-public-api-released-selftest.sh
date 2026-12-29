#!/usr/bin/env bash
# Exercise the release comparison with local tags and a minimal package ledger.
set -euo pipefail
export GOWORK=off
root="$(git rev-parse --show-toplevel)"
fixture="$(mktemp -d)"
trap 'rm -rf "$fixture"' EXIT
cd "$fixture"
git init -q
git config user.name "API fixture"
git config user.email "fixture@example.org"
git config commit.gpgsign false
git config tag.gpgsign false
mkdir docs scripts a old
cp "$root/scripts/check-public-api-released.sh" scripts/
cp "$root"/go.{mod,sum} .
go mod edit -module=example.org/api
cat >scripts/list-public-api-packages.sh <<'EOF'
#!/usr/bin/env bash
cat "${1:-.}/docs/public_api.md"
EOF
chmod +x scripts/list-public-api-packages.sh
printf 'example.org/api/a\nexample.org/api/old\n' >docs/public_api.md
: >docs/public_api_approvals.txt
echo 'package old' >old/old.go
echo 'package a' >a/a.go
git add .
git commit -qm candidate
git tag v0.47.0-rc.1
printf 'package a\nfunc A() {}\nfunc B() {}\n' >a/a.go
git commit -qam release
git tag v0.47.0

check() {
	local code=0
	scripts/check-public-api-released.sh --require-baseline >report 2>&1 || code=$?
	if [[ "$code" != "$1" ]] || ! grep -Fq "$2" report; then
		cat report >&2
		printf 'Expected exit %s and %s\n' "$1" "$2" >&2
		exit 1
	fi
}

printf 'package a\nfunc B() {}\n' >a/a.go
check 1 'A: removed'
grep -Fq 'Compared 2 stable packages against v0.47.0' report
awk '/^Missing approval:/ {print $3, $4, $5}' report >docs/public_api_approvals.txt
check 0 'approved pre-v1'
echo 'package a' >a/a.go
check 1 'B: removed'
git restore a/a.go
mkdir fresh
echo 'package fresh' >fresh/fresh.go
echo 'example.org/api/fresh' >>docs/public_api.md
check 0 'new stable package'
printf 'example.org/api/a\nexample.org/api/fresh\n' >docs/public_api.md
check 1 'Missing approval: v0.47.0 example.org/api/old '
rm old/old.go
check 1 'Stable package removed'
awk '/^Missing approval:/ {print $3, $4, $5}' report >docs/public_api_approvals.txt
check 0 'approved pre-v1'
echo 'example.org/api/fresh' >docs/public_api.md
check 1 'Refusing to pass without comparing any packages'
