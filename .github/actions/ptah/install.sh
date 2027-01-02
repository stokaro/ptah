#!/usr/bin/env bash
set -euo pipefail

# An unknown value is refused, and so is an empty one, which a workflow gets from
# a variable nobody set: read as false, it would skip the verification the
# workflow asked for.
case "${PTAH_VERIFY_SIGNATURE-false}" in
	true) verify_signature=true ;;
	false) verify_signature=false ;;
	*)
		printf 'verify-signature is true or false, not %s\n' "${PTAH_VERIFY_SIGNATURE:-empty}" >&2
		exit 1
		;;
esac

if [[ -n "${PTAH_BINARY_PATH:-}" ]]; then
	if [[ "$verify_signature" == true ]]; then
		printf 'verify-signature verifies a release download, and binary-path downloads none; set one of them\n' >&2
		exit 1
	fi
	cd "${PTAH_WORKING_DIRECTORY:-.}"
	ptah_dir="$(cd "$(dirname "$PTAH_BINARY_PATH")" && pwd)"
	ptah_bin="$ptah_dir/$(basename "$PTAH_BINARY_PATH")"
	if [[ ! -x "$ptah_bin" ]]; then
		printf 'Ptah binary is not executable: %s\n' "$ptah_bin" >&2
		exit 1
	fi
	printf 'ptah-bin=%s\n' "$ptah_bin" >>"$GITHUB_OUTPUT"
	exit 0
fi

if [[ "$verify_signature" == true ]] && ! command -v cosign >/dev/null 2>&1; then
	printf 'verify-signature needs cosign on PATH; run sigstore/cosign-installer in an earlier step\n' >&2
	exit 1
fi

version="${PTAH_VERSION:-latest}"
os="$(uname -s | tr '[:upper:]' '[:lower:]')"
arch="$(uname -m)"
case "$arch" in
	x86_64) arch="amd64" ;;
	aarch64 | arm64) arch="arm64" ;;
	*)
		printf 'unsupported runner architecture: %s\n' "$arch" >&2
		exit 1
		;;
esac

case "$os" in
	linux | darwin) ;;
	*)
		printf 'unsupported runner OS: %s\n' "$os" >&2
		exit 1
		;;
esac

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT
install_dir="${RUNNER_TEMP:-$tmp_dir}/ptah-action-bin"

install_from_source() {
	local ref="$1"
	printf 'No Ptah release asset found for %s; installing from source at %s.\n' "$version" "$ref" >&2
	GOPROXY=direct GOBIN="$install_dir" go install "ptah.run/cmd/ptah@$ref"
	chmod +x "$install_dir/ptah"
	printf '%s\n' "$install_dir" >>"$GITHUB_PATH"
	printf 'ptah-bin=%s\n' "$install_dir/ptah" >>"$GITHUB_OUTPUT"
}
mkdir -p "$install_dir"

api_url="${PTAH_ACTION_API_URL:-https://api.github.com/repos/stokaro/ptah}"
if [[ "$version" == "latest" ]]; then
	release_url="$api_url/releases/latest"
else
	release_url="$api_url/releases/tags/$version"
fi

curl_args=(-fsSL)
if [[ -n "${GITHUB_TOKEN:-}" ]]; then
	curl_args+=(-H "Authorization: Bearer $GITHUB_TOKEN")
fi
if ! curl "${curl_args[@]}" "$release_url" -o "$tmp_dir/release.json"; then
	printf 'could not read the Ptah release for %s\n' "$version" >&2
	exit 1
fi

# Exit 2 means the release has no archive for this runner, which is the one case
# that builds from source. Exit 3 means it has an archive and no checksums.txt:
# that is a refusal, because falling back to source would turn a missing
# checksum file into a different, unreviewed install.
selection_status=0
selection="$(
	node "$GITHUB_ACTION_PATH/select-asset.js" "$tmp_dir/release.json" "$os" "$arch" "$version"
)" || selection_status=$?
case "$selection_status" in
	0) ;;
	2)
		if [[ "$verify_signature" == true ]]; then
			printf 'refusing to build from source: the release has no archive for %s/%s, so there is no signature to verify\n' "$os" "$arch" >&2
			exit 1
		fi
		install_from_source "$selection"
		exit 0
		;;
	3)
		printf 'refusing to install: the release has an archive for %s/%s but no checksums.txt to verify it\n' "$os" "$arch" >&2
		exit 1
		;;
	*)
		printf 'could not read the Ptah release for %s\n' "$version" >&2
		exit 1
		;;
esac
asset_name="$(printf '%s\n' "$selection" | sed -n 1p)"
asset_url="$(printf '%s\n' "$selection" | sed -n 2p)"
checksums_url="$(printf '%s\n' "$selection" | sed -n 3p)"
release_tag="$(printf '%s\n' "$selection" | sed -n 4p)"
signature_url="$(printf '%s\n' "$selection" | sed -n 5p)"

sha256_of() {
	if command -v sha256sum >/dev/null 2>&1; then
		sha256sum "$1" | awk '{print $1}'
	elif command -v shasum >/dev/null 2>&1; then
		shasum -a 256 "$1" | awk '{print $1}'
	else
		printf 'need sha256sum or shasum to verify the Ptah archive\n' >&2
		return 1
	fi
}

archive="$tmp_dir/$asset_name"
checksums="$tmp_dir/checksums.txt"
curl "${curl_args[@]}" "$asset_url" -o "$archive"
curl "${curl_args[@]}" "$checksums_url" -o "$checksums"

# The checksum finds a damaged download. Someone who can replace the files of a
# release can replace checksums.txt too, and only the signature shows that. The
# identity names the release workflow at this tag, so a signature that another
# workflow or another release made does not pass.
if [[ "$verify_signature" == true ]]; then
	if [[ -z "$signature_url" ]]; then
		printf 'refusing to install: %s has no checksums.txt.sigstore.json to verify\n' "$release_tag" >&2
		exit 1
	fi
	curl "${curl_args[@]}" "$signature_url" -o "$tmp_dir/checksums.txt.sigstore.json"
	if ! cosign verify-blob --bundle "$tmp_dir/checksums.txt.sigstore.json" \
		--certificate-identity "https://github.com/stokaro/ptah/.github/workflows/release.yml@refs/tags/$release_tag" \
		--certificate-oidc-issuer https://token.actions.githubusercontent.com \
		"$checksums"; then
		printf 'refusing to install: the signature of checksums.txt did not verify for %s\n' "$release_tag" >&2
		exit 1
	fi
fi

# Verify before anything is unpacked, and refuse on every way the check can fail
# to happen: no line for the archive, an empty digest, a missing hash tool, a
# different digest. The name is matched as a whole field, so the archive's own
# .sbom.json line cannot stand in for it.
want="$(awk -v name="$asset_name" '$2 == name { print $1; exit }' "$checksums")"
if [[ -z "$want" ]]; then
	printf 'refusing to install: checksums.txt has no entry for %s\n' "$asset_name" >&2
	exit 1
fi
got="$(sha256_of "$archive")"
if [[ -z "$got" ]]; then
	printf 'refusing to install: could not compute the SHA-256 of %s\n' "$asset_name" >&2
	exit 1
fi
if [[ "$want" != "$got" ]]; then
	printf 'refusing to install: checksum mismatch for %s\n  want %s\n  got  %s\n' "$asset_name" "$want" "$got" >&2
	exit 1
fi

unpack_dir="$tmp_dir/unpack"
mkdir -p "$unpack_dir"
tar -xzf "$archive" -C "$unpack_dir"

ptah_bin="$unpack_dir/ptah"
if [[ ! -x "$ptah_bin" ]]; then
	printf 'downloaded archive did not contain an executable ptah binary\n' >&2
	exit 1
fi

cp "$ptah_bin" "$install_dir/ptah"
chmod +x "$install_dir/ptah"

printf '%s\n' "$install_dir" >>"$GITHUB_PATH"
printf 'ptah-bin=%s\n' "$install_dir/ptah" >>"$GITHUB_OUTPUT"
