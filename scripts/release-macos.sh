#!/usr/bin/env bash
# Stage, sign, and consume the six macOS binaries for one release run.
set -euo pipefail

readonly ARCHITECTURES=(amd64 arm64)
readonly BINARIES=(ptah ptah-compat ptah-ls)

fail() {
	echo "release-macos: $*" >&2
	exit 1
}

require_tag() {
	[[ ${GITHUB_EVENT_NAME:-} == push && ${GITHUB_REF_TYPE:-} == tag &&
		${GITHUB_REF:-} == "refs/tags/${GITHUB_REF_NAME:?}" && ${GITHUB_RUN_ID:-} =~ ^[0-9]+$ ]] ||
		fail "a release tag push is required"
	release_commit="$(git rev-parse HEAD)"
	[[ $(git rev-parse --verify "${GITHUB_REF}^{commit}") == "$release_commit" ]] ||
		fail "HEAD does not match the release tag"
}

digest() {
	local result
	result="$(shasum -a 256 < "$1")" || return 1
	printf '%s\n' "${result%% *}"
}

stage() {
	local arch=$1 destination=$2 name binary
	require_tag
	case "$arch" in amd64 | arm64) ;; *) fail "unexpected architecture $arch" ;; esac

	jq -e --arg tag "$GITHUB_REF_NAME" --arg commit "$release_commit" '
		.tag == $tag and .version == ($tag | ltrimstr("v")) and .commit == $commit
	' dist/metadata.json >/dev/null || fail "staged build must identify this release"

	mkdir -p "$destination/$arch"
	for name in "${BINARIES[@]}"; do
		binary="$(jq -er --arg arch "$arch" --arg name "$name" '
			[.[] | select(.type == "Binary" and .goos == "darwin" and
				.goarch == $arch and .name == $name and .extra.ID == $name)]
			| select(length == 1) | .[0].path
		' dist/artifacts.json)" || fail "expected one build for $arch/$name"
		[[ $binary == dist/*/"$name" && -f $binary && -x $binary && ! -L $binary ]] ||
			fail "missing executable for $arch/$name"
		cp -p "$binary" "$destination/$arch/$name"
	done
}

sign_binaries() (
	local directory=$1 secret arch name binary unsigned_hash signed_hash signature receipt attempt
	local submission_id submission_status command_status=0
	local signing_tmp signing_keychain keychain_password keychain_list line signing_identity
	local -a original_keychains=()
	local -a records signed_binaries
	require_tag
	for secret in APPLE_API_ISSUER_ID APPLE_API_KEY APPLE_API_KEY_ID \
		APPLE_CERTIFICATE_BASE64 APPLE_CERTIFICATE_PASSWORD APPLE_SIGNING_IDENTITY APPLE_TEAM_ID; do
		[[ -n ${!secret:-} ]] || fail "the $secret secret is required"
	done
	[[ $APPLE_TEAM_ID =~ ^[A-Z0-9]{10}$ ]] || fail "APPLE_TEAM_ID must be an Apple Team ID"
	for arch in "${ARCHITECTURES[@]}"; do
		for name in "${BINARIES[@]}"; do
			binary="$directory/$arch/$name"
			[[ -f $binary && -x $binary && ! -L $binary ]] || fail "missing executable for $arch/$name"
		done
	done

	# Keep the keys, receipt, and submission archive outside the handoff.
	umask 077
	keychain_list="$(security list-keychains -d user)"
	local keychain_path_pattern='^[[:space:]]*"(.*)"[[:space:]]*$'
	while IFS= read -r line; do
		[[ -n $line ]] || continue
		[[ $line =~ $keychain_path_pattern ]] || fail "cannot read the user keychain search list"
		original_keychains+=("${BASH_REMATCH[1]}")
	done <<< "$keychain_list"
	signing_tmp="$(mktemp -d "${RUNNER_TEMP:?}/ptah-macos-signing.XXXXXX")"
	signing_keychain="$signing_tmp/signing.keychain-db"
	trap '
		security list-keychains -d user -s ${original_keychains[@]+"${original_keychains[@]}"} >/dev/null 2>&1 || true
		security delete-keychain "$signing_keychain" >/dev/null 2>&1 || true
		rm -rf "$signing_tmp"
	' EXIT

	printf '%s' "$APPLE_CERTIFICATE_BASE64" | base64 --decode > "$signing_tmp/certificate.p12"
	case "$APPLE_API_KEY" in
		"-----BEGIN PRIVATE KEY-----"*) printf '%s\n' "$APPLE_API_KEY" > "$signing_tmp/api-key.p8" ;;
		*) printf '%s' "$APPLE_API_KEY" | base64 --decode > "$signing_tmp/api-key.p8" ;;
	esac

	keychain_password="$(openssl rand -hex 32)"
	printf '::add-mask::%s\n' "$keychain_password"
	security create-keychain -p "$keychain_password" "$signing_keychain"
	security list-keychains -d user -s "$signing_keychain" ${original_keychains[@]+"${original_keychains[@]}"}
	security set-keychain-settings -lut 3600 "$signing_keychain"
	security unlock-keychain -p "$keychain_password" "$signing_keychain"
	security import "$signing_tmp/certificate.p12" -f pkcs12 -k "$signing_keychain" \
		-P "$APPLE_CERTIFICATE_PASSWORD" -T /usr/bin/codesign
	security set-key-partition-list -S apple-tool:,apple:,codesign: -s -k "$keychain_password" \
		"$signing_keychain" >/dev/null
	signing_identity="$(security find-identity -v -p codesigning "$signing_keychain" |
		awk '
			BEGIN {
				expected = ENVIRON["APPLE_SIGNING_IDENTITY"]
				use_fingerprint = length(expected) == 40 && expected ~ /^[[:xdigit:]]+$/
			}
			$2 ~ /^[[:xdigit:]]+$/ && length($2) == 40 && match($0, /"Developer ID Application: .*"/) {
				name = substr($0, RSTART + 1, RLENGTH - 2)
				if (use_fingerprint ? toupper($2) == toupper(expected) : name == expected) {
					exact = $2
					exact_count++
				} else if (!use_fingerprint && index(name, expected) > 0) {
					partial = $2
					partial_count++
				}
			}
			END {
				if (exact_count == 1) print exact
				else if (!exact_count && partial_count == 1) print partial
			}
		')"
	[[ $signing_identity =~ ^[[:xdigit:]]{40}$ ]] ||
		fail "expected exactly one valid Developer ID Application identity matching APPLE_SIGNING_IDENTITY"

	for arch in "${ARCHITECTURES[@]}"; do
		for name in "${BINARIES[@]}"; do
			binary="$directory/$arch/$name"
			unsigned_hash="$(digest "$binary")"
			codesign --force --options runtime --timestamp --keychain "$signing_keychain" \
				--sign "$signing_identity" "$binary"
			codesign --verify --strict "$binary"
			signature="$(codesign --display --verbose=4 "$binary" 2>&1)"
			if ! grep -q '^Authority=Developer ID Application: ' <<< "$signature" ||
				! grep -Fxq "TeamIdentifier=$APPLE_TEAM_ID" <<< "$signature"; then
				fail "unexpected signing authority or team for $arch/$name"
			fi
			signed_hash="$(digest "$binary")"
			signed_binaries+=("$binary")
			records+=("$(jq -nc --arg path "$arch/$name" --arg unsigned "$unsigned_hash" \
				--arg signed "$signed_hash" '{path: $path, unsigned: $unsigned, signed: $signed}')")
		done
	done

	# Apple accepts a ZIP containing all six executables. Standalone binaries
	# get online tickets, and the original tar.gz archives carry the same bytes.
	ditto -c -k --norsrc "$directory" "$signing_tmp/submission.zip"
	receipt="$signing_tmp/receipt.json"
	xcrun notarytool submit "$signing_tmp/submission.zip" --wait --timeout 30m --output-format json \
		--key "$signing_tmp/api-key.p8" --key-id "$APPLE_API_KEY_ID" \
		--issuer "$APPLE_API_ISSUER_ID" > "$receipt" || command_status=$?
	submission_id="$(jq -er '.id | select(test("^[0-9A-Fa-f-]{36}$"))' "$receipt")" ||
		fail "Apple did not return a notarization submission ID"
	submission_status="$(jq -er '.status | select(test("^[A-Za-z ]+$"))' "$receipt")" ||
		fail "Apple did not return a valid status for submission $submission_id"
	printf 'Apple notarization submission %s (%s)\n' "$submission_id" "$submission_status"
	[[ $command_status == 0 && $submission_status == Accepted ]] ||
		fail "Apple did not accept the macOS binary submission"
	# The online tickets can take time to reach Gatekeeper after acceptance.
	for attempt in 1 2 3 4 5 6; do
		if codesign --verify --strict --check-notarization "${signed_binaries[@]}"; then
			break
		fi
		[[ $attempt != 6 ]] || fail "Apple accepted the submission but an online ticket check failed"
		sleep 10
	done

	printf '%s\n' "${records[@]}" | jq -s --arg tag "$GITHUB_REF_NAME" --arg commit "$release_commit" \
		--arg run "$GITHUB_RUN_ID" '{tag: $tag, commit: $commit, run: $run, binaries: .}' \
		> "$directory/manifest.json"
)

install_binary() {
	local arch=$1 binary=$2 path name manifest signed hashes unsigned_hash signed_hash
	require_tag
	case "$arch" in amd64 | arm64) ;; *) fail "unexpected architecture $arch" ;; esac
	name="${binary##*/}"
	case "$name" in ptah | ptah-compat | ptah-ls) ;; *) fail "unexpected macOS binary $name" ;; esac
	path="$arch/$name"
	manifest="${PTAH_MACOS_RELEASE_DIR:?missing notarized macOS binaries}/manifest.json"
	signed="$PTAH_MACOS_RELEASE_DIR/$path"
	[[ -f $manifest && ! -L $manifest && -f $signed && ! -L $signed && ! -L ${signed%/*} ]] ||
		fail "missing notarized binary or manifest for $path"
	hashes="$(jq -er --arg tag "$GITHUB_REF_NAME" --arg commit "$release_commit" \
		--arg run "$GITHUB_RUN_ID" --arg path "$path" '
		select(.tag == $tag and .commit == $commit and .run == $run)
		| [.binaries[] | select(.path == $path)]
		| select(length == 1) | .[0]
		| select(.unsigned | test("^[0-9a-f]{64}$"))
		| select(.signed | test("^[0-9a-f]{64}$"))
		| [.unsigned, .signed] | @tsv
	' "$manifest")" || fail "no signed handoff for $path in this release run"
	IFS=$'\t' read -r unsigned_hash signed_hash <<< "$hashes"
	[[ $(digest "$binary") == "$unsigned_hash" ]] || fail "the release build differs for $path"
	[[ $(digest "$signed") == "$signed_hash" ]] || fail "the signed binary differs for $path"

	# Actions artifacts drop executable permissions. Preserve the timestamp
	# GoReleaser set for this binary so the archive retains its normal metadata.
	install -m 755 "$signed" "$binary.signed"
	touch -r "$binary" "$binary.signed"
	mv -f "$binary.signed" "$binary"
}

case "${1:-}" in
	stage) stage "${@:2}" ;;
	sign) sign_binaries "${@:2}" ;;
	install) install_binary "${@:2}" ;;
	*) fail "usage: $0 stage <arch> <directory> | sign <directory> | install <arch> <binary>" ;;
esac
