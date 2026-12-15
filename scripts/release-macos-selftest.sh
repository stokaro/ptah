#!/usr/bin/env bash
# Exercise the release handoff using inert files and command fixtures.
set -euo pipefail

release_script="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/release-macos.sh"
fixture="$(mktemp -d)"
trap 'rm -rf "$fixture"' EXIT

expect_failure() {
	local error=$1
	shift
	if "$@" > "$fixture/error" 2>&1 || ! grep -Fq "$error" "$fixture/error"; then
		cat "$fixture/error" >&2
		echo "release-macos self-test: expected $error" >&2
		exit 1
	fi
}

cd "$fixture"
export GIT_CONFIG_GLOBAL=/dev/null
git init -q
git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm fixture --allow-empty
git tag v9.8.7
export GITHUB_RUN_ID=12345 GITHUB_EVENT_NAME=push GITHUB_REF_TYPE=tag
export GITHUB_REF_NAME=v9.8.7 GITHUB_REF=refs/tags/v9.8.7 GITHUB_JOB=release
export RUNNER_TEMP="$fixture/temporary" PTAH_MACOS_RELEASE_DIR="$fixture/signed"
mkdir -p "$RUNNER_TEMP" "$fixture/tools" dist

jq -n --arg commit "$(git rev-parse HEAD)" '{tag: "v9.8.7", version: "9.8.7", commit: $commit}' \
	> dist/metadata.json
for arch in amd64 arm64; do
	for name in ptah ptah-compat ptah-ls; do
		file="dist/${arch}/${name}"
		mkdir -p "${file%/*}"
		printf 'unsigned %s %s\n' "$arch" "$name" > "$file"
		chmod 755 "$file"
		jq -nc --arg arch "$arch" --arg name "$name" --arg path "$file" \
			'{type: "Binary", goos: "darwin", goarch: $arch, name: $name, path: $path, extra: {ID: $name}}'
	done | jq -s '.' > dist/artifacts.json
	"$release_script" stage "$arch" "$PTAH_MACOS_RELEASE_DIR"
done

# These commands process dummy files and cannot reach any keychain or service.
cat > tools/fixture <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
case "${0##*/}" in
	security)
		case "$1" in
			list-keychains)
				if [[ $# == 3 ]]; then
					cat "$FIXTURE_KEYCHAIN_LIST"
				else
					shift 4
					printf '    "%s"\n' "$@" > "$FIXTURE_KEYCHAIN_LIST"
				fi
				;;
			find-identity)
				if grep -Fxq "    \"$5\"" "$FIXTURE_KEYCHAIN_LIST"; then
					printf '  1) %s "Developer ID Application: Fixture (FIXTURE123)"\n' "$FIXTURE_CERTIFICATE_FINGERPRINT"
					if [[ ${FIXTURE_EXTRA_CERTIFICATE:-0} == 1 ]]; then
						printf '  2) BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB "Developer ID Application: Fixture (ANOTHER123)"\n'
					fi
				fi
				;;
		esac
		;;
	codesign)
		for binary in "$@"; do :; done
		case "$1" in
			--force)
				[[ $7 == --sign && $8 == "$FIXTURE_CERTIFICATE_FINGERPRINT" ]]
				printf 'fixture signature\n' >> "$binary"
				;;
			--verify) grep -Fxq 'fixture signature' "$binary" ;;
			--display) printf 'Authority=Developer ID Application: Fixture\nTeamIdentifier=FIXTURE123\n' ;;
			*) exit 1 ;;
		esac
		;;
	ditto) ;;
	xcrun)
		[[ $1 == notarytool && $2 == submit ]]
		printf '{"id":"00000000-0000-0000-0000-000000000001","status":"%s"}\n' "${FIXTURE_NOTARY_STATUS:-Accepted}"
		;;
	*) exit 1 ;;
esac
EOF
chmod 755 tools/fixture
for tool in security codesign ditto xcrun; do
	ln -s fixture "tools/$tool"
done
export PATH="$fixture/tools:$PATH"
export APPLE_API_ISSUER_ID=fixture APPLE_API_KEY=Zml4dHVyZQ== APPLE_API_KEY_ID=fixture
export APPLE_CERTIFICATE_BASE64=Zml4dHVyZQ== APPLE_CERTIFICATE_PASSWORD=fixture
export APPLE_SIGNING_IDENTITY="Developer ID Application: Fixture" APPLE_TEAM_ID=FIXTURE123
export FIXTURE_CERTIFICATE_FINGERPRINT=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA
export FIXTURE_KEYCHAIN_LIST="$fixture/current keychain list"
printf '    "/path with spaces/login.keychain-db"\n    "/another/keychain-db"\n' > "$fixture/keychain list"
cp "$fixture/keychain list" "$FIXTURE_KEYCHAIN_LIST"

sample=dist/arm64/ptah
expect_failure "a release tag push is required" env GITHUB_EVENT_NAME=pull_request \
	"$release_script" sign "$PTAH_MACOS_RELEASE_DIR"
expect_failure "APPLE_API_KEY secret is required" env APPLE_API_KEY= \
	"$release_script" sign "$PTAH_MACOS_RELEASE_DIR"
expect_failure "expected exactly one valid Developer ID Application identity" env APPLE_SIGNING_IDENTITY=unmatched \
	"$release_script" sign "$PTAH_MACOS_RELEASE_DIR"
expect_failure "expected exactly one valid Developer ID Application identity" env FIXTURE_EXTRA_CERTIFICATE=1 \
	"$release_script" sign "$PTAH_MACOS_RELEASE_DIR"
cmp "$fixture/keychain list" "$FIXTURE_KEYCHAIN_LIST"
expect_failure "unexpected signing authority or team" env APPLE_TEAM_ID=ANOTHER123 \
	"$release_script" sign "$PTAH_MACOS_RELEASE_DIR"
expect_failure "Apple did not accept" env FIXTURE_NOTARY_STATUS="In Progress" \
	"$release_script" sign "$PTAH_MACOS_RELEASE_DIR"
[[ ! -e $PTAH_MACOS_RELEASE_DIR/manifest.json ]]
expect_failure "missing notarized binary or manifest" "$release_script" install arm64 "$sample"

for arch in amd64 arm64; do
	cp "dist/$arch/"* "$PTAH_MACOS_RELEASE_DIR/$arch"
done
FIXTURE_EXTRA_CERTIFICATE=1 APPLE_SIGNING_IDENTITY="Developer ID Application: Fixture (FIXTURE123)" \
	"$release_script" sign "$PTAH_MACOS_RELEASE_DIR" >/dev/null
cmp "$fixture/keychain list" "$FIXTURE_KEYCHAIN_LIST"
expect_failure "no signed handoff" env GITHUB_RUN_ID=12346 \
	"$release_script" install arm64 "$sample"
expect_failure "a release tag push is required" env GITHUB_EVENT_NAME=pull_request \
	"$release_script" install arm64 "$sample"
mkdir -p wrong
printf 'changed build\n' > wrong/ptah
expect_failure "the release build differs" "$release_script" install arm64 wrong/ptah

cp "$PTAH_MACOS_RELEASE_DIR/arm64/ptah" "$fixture/restore"
printf 'tampered\n' >> "$PTAH_MACOS_RELEASE_DIR/arm64/ptah"
expect_failure "the signed binary differs" "$release_script" install arm64 "$sample"
mv "$fixture/restore" "$PTAH_MACOS_RELEASE_DIR/arm64/ptah"

for arch in amd64 arm64; do
	for name in ptah ptah-compat ptah-ls; do
		file="dist/$arch/$name"
		chmod 644 "$PTAH_MACOS_RELEASE_DIR/$arch/$name"
		"$release_script" install "$arch" "$file"
		cmp "$PTAH_MACOS_RELEASE_DIR/$arch/$name" "$file"
		[[ -x $file ]]
	done
done

echo "release-macos self-test: OK"
