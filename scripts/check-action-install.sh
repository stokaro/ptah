#!/usr/bin/env bash
# Exercises .github/actions/ptah/install.sh against a fixture release served
# from a temporary directory over HTTP, the way the action meets a real one.
#
# The properties held here are the ones a workflow author cannot see: the
# archive is verified against checksums.txt before anything is unpacked, every
# way the check can fail to happen is a refusal (a wrong digest, no entry for
# the archive, no checksums.txt in the release). Nothing here reaches GitHub;
# PTAH_ACTION_API_URL aims the script at the fixture.
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"

script="${PTAH_ACTION_INSTALL_SCRIPT:-$repo_root/.github/actions/ptah/install.sh}"
action_path="$repo_root/.github/actions/ptah"

for tool in python3 node tar curl; do
	command -v "$tool" >/dev/null 2>&1 || {
		echo "check-action-install: need $tool" >&2
		exit 1
	}
done
if command -v sha256sum >/dev/null 2>&1; then
	hasher=(sha256sum)
else
	hasher=(shasum -a 256)
fi

case "$(uname -s)" in
Linux) os=linux ;;
Darwin) os=darwin ;;
*)
	echo "check-action-install: this suite runs on Linux and macOS" >&2
	exit 1
	;;
esac
case "$(uname -m)" in
x86_64 | amd64) arch=amd64 ;;
aarch64 | arm64) arch=arm64 ;;
*)
	echo "check-action-install: unsupported architecture $(uname -m)" >&2
	exit 1
	;;
esac

work="$(mktemp -d "${TMPDIR:-/tmp}/ptah-action-check.XXXXXX")"
server_pid=""
cleanup() {
	if [ -n "$server_pid" ]; then kill "$server_pid" 2>/dev/null || true; fi
	rm -rf "$work"
}
trap cleanup EXIT INT TERM

failures=0
checks=0
fail() {
	failures=$((failures + 1))
	printf '  FAIL  %s\n' "$*" >&2
}
pass() { printf '  ok    %s\n' "$*"; }

site="$work/site"
mkdir -p "$site"
asset="ptah_1.0.0_${os}_${arch}.tar.gz"

stage="$work/stage"
mkdir -p "$stage"
printf '#!/bin/sh\necho ptah\n' >"$stage/ptah"
chmod 0755 "$stage/ptah"
tar -czf "$site/$asset" -C "$stage" ptah
good="$("${hasher[@]}" "$site/$asset" | awk '{print $1}')"

port_file="$work/port"
python3 - "$site" "$port_file" <<'PY' &
import http.server, os, socketserver, sys
os.chdir(sys.argv[1])
class Handler(http.server.SimpleHTTPRequestHandler):
    def do_GET(self):
        for status in (403, 503):
            if self.path.startswith(f"/{status}/"):
                self.send_error(status)
                return
        super().do_GET()
    def log_message(self, *args): pass
with socketserver.TCPServer(("127.0.0.1", 0), Handler) as httpd:
    open(sys.argv[2], "w").write(str(httpd.server_address[1]))
    httpd.serve_forever()
PY
server_pid=$!
deadline=$((SECONDS + 30))
while [ ! -s "$port_file" ] && [ "$SECONDS" -lt "$deadline" ]; do sleep 0.05; done
[ -s "$port_file" ] || {
	echo "check-action-install: the fixture server did not start" >&2
	exit 1
}
base="http://127.0.0.1:$(cat "$port_file")"

# release_json <archive-name> <with-checksums: yes|no|signed> -> writes $site/api/releases/tags/v1.0.0
release_json() {
	local name="$1" with_checksums="$2" assets
	assets="{\"name\":\"$name\",\"browser_download_url\":\"$base/$name\"}"
	if [ "$with_checksums" != no ]; then
		assets="$assets,{\"name\":\"checksums.txt\",\"browser_download_url\":\"$base/checksums.txt\"}"
	fi
	if [ "$with_checksums" = signed ]; then
		assets="$assets,{\"name\":\"checksums.txt.sigstore.json\",\"browser_download_url\":\"$base/checksums.txt.sigstore.json\"}"
	fi
	mkdir -p "$site/api/releases/tags"
	printf '{"tag_name":"v1.0.0","assets":[%s]}\n' "$assets" >"$site/api/releases/tags/v1.0.0"
}

# Block real module downloads even when testing a broken installer.
mkdir "$work/bin"
cat >"$work/bin/go" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >"$RUNNER_TEMP/go-call"
touch "$GOBIN/ptah"
STUB
chmod +x "$work/bin/go"
runner=""
bindir=""
status=0
# More environment for the installer, as NAME=value.
install_env=()

# run_install leaves the exit status in $status and the output in $out.
run_install() {
	runner="$work/runner"
	rm -rf "$runner"
	mkdir -p "$runner"
	: >"$runner/path"
	: >"$runner/output"
	status=0
	env -u GITHUB_TOKEN \
		PATH="$work/bin:$PATH" PTAH_VERSION="${1:-v1.0.0}" PTAH_ACTION_API_URL="${2:-$base/api}" \
		GITHUB_ACTION_PATH="$action_path" RUNNER_TEMP="$runner" \
		GITHUB_PATH="$runner/path" GITHUB_OUTPUT="$runner/output" \
		${install_env[@]+"${install_env[@]}"} \
		bash "$script" >"$work/out" 2>&1 || status=$?
	bindir="$runner/ptah-action-bin"
}

# expect runs the command after the description and fails the case when it
# fails. A negated check is written `expect "..." not test -e path`.
not() { ! "$@"; }
expect() {
	local description="$1"
	shift
	checks=$((checks + 1))
	if "$@"; then return 0; fi
	fail "$description"
	sed 's/^/      | /' "$work/out" >&2
	return 1
}

# A sound release installs ptah.
release_json "$asset" yes
printf '%s  %s\n' "0000000000000000000000000000000000000000000000000000000000000000" "$asset.sbom.json" >"$site/checksums.txt"
printf '%s  %s\n' "$good" "$asset" >>"$site/checksums.txt"
run_install
if expect "a verified archive installs (exit $status)" [ "$status" -eq 0 ] &&
	expect "ptah is installed and executable" test -x "$bindir/ptah" &&
	expect "ptah-bin is published" grep -qF "ptah-bin=$bindir/ptah" "$runner/output"; then
	pass "a verified archive installs ptah"
fi

# A digest that does not match refuses, and nothing is installed.
release_json "$asset" yes
printf '%s  %s\n' "1111111111111111111111111111111111111111111111111111111111111111" "$asset" >"$site/checksums.txt"
run_install
if expect "a wrong digest is refused" [ "$status" -ne 0 ] &&
	expect "the refusal names the mismatch" grep -q "checksum mismatch" "$work/out" &&
	expect "nothing was installed" not test -e "$bindir/ptah"; then
	pass "a checksum mismatch is refused and installs nothing"
fi

# checksums.txt that does not list the archive refuses. The sbom line must not
# stand in for it.
printf '%s  %s\n' "$good" "$asset.sbom.json" >"$site/checksums.txt"
run_install
if expect "no entry for the archive is refused" [ "$status" -ne 0 ] &&
	expect "the refusal says the entry is missing" grep -q "no entry for" "$work/out" &&
	expect "nothing was installed" not test -e "$bindir/ptah"; then
	pass "a checksums.txt without the archive is refused"
fi

# A release with the archive and no checksums.txt refuses, and does not fall
# back to a build from source.
release_json "$asset" no
run_install
if expect "a release without checksums.txt is refused" [ "$status" -ne 0 ] &&
	expect "the refusal names checksums.txt" grep -q "no checksums.txt" "$work/out" &&
	expect "no source build was attempted" not grep -q "installing from source" "$work/out" &&
	expect "nothing was installed" not test -e "$bindir/ptah"; then
	pass "a release without checksums.txt is refused, not built from source"
fi

# verify-signature. The stand-in for cosign passes one bundle and one file, and
# records how it was called. A system cosign must not answer in its place, so
# the case without cosign runs with a PATH that holds only what the script uses.
cat >"$work/bin/cosign" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$@" >"$RUNNER_TEMP/cosign-call"
grep -q '^good$' "$3"
STUB
chmod +x "$work/bin/cosign"
printf '%s  %s\n' "$good" "$asset" >"$site/checksums.txt"
printf 'good\n' >"$site/checksums.txt.sigstore.json"
install_env=(PTAH_VERIFY_SIGNATURE=true)
release_json "$asset" signed
run_install
if expect "a signed release installs (exit $status)" [ "$status" -eq 0 ] &&
	expect "ptah is installed" test -x "$bindir/ptah" &&
	expect "the signature is checked against the release workflow at the tag" \
		grep -Fxq 'https://github.com/stokaro/ptah/.github/workflows/release.yml@refs/tags/v1.0.0' "$runner/cosign-call" &&
	expect "and against the issuer of GitHub Actions" \
		grep -Fxq 'https://token.actions.githubusercontent.com' "$runner/cosign-call"; then
	pass "verify-signature installs a signed release"
fi
refused() {
	local description="$1" needle="$2"
	if expect "$description: the step fails" [ "$status" -ne 0 ] &&
		expect "$description: the error says why" grep -q -- "$needle" "$work/out" &&
		expect "$description: nothing was installed" not test -e "$bindir/ptah" &&
		expect "$description: no source build" not test -f "$runner/go-call"; then
		pass "verify-signature: $description is refused"
	fi
}
printf 'forged\n' >"$site/checksums.txt.sigstore.json"
run_install
refused "a signature that does not match" "signature of checksums.txt did not verify for v1.0.0"
release_json "$asset" yes
run_install
refused "a release without a signature" "has no checksums.txt.sigstore.json"
release_json "ptah_other_platform.tar.gz" signed
run_install
refused "a release without an archive for the runner" "no signature to verify"
release_json "$asset" signed
install_env=(PTAH_VERIFY_SIGNATURE=true PTAH_BINARY_PATH="$stage/ptah")
run_install
refused "a binary-path" "binary-path downloads none"
install_env=(PTAH_VERIFY_SIGNATURE=yes)
run_install
refused "a value that is not a boolean" "true or false, not yes"
install_env=(PTAH_VERIFY_SIGNATURE=)
run_install
refused "an empty value" "true or false, not empty"
mkdir "$work/tools"
for tool in bash env uname tr mktemp rm mkdir sed awk node curl tar cp chmod "${hasher[0]}"; do
	ln -s "$(command -v "$tool")" "$work/tools/$tool"
done
install_env=(PTAH_VERIFY_SIGNATURE=true PATH="$work/tools")
run_install
refused "a runner without cosign" "needs cosign on PATH"
install_env=()
printf 'forged\n' >"$site/checksums.txt.sigstore.json"
run_install
if expect "without the input nothing verifies the signature" [ "$status" -eq 0 ] &&
	expect "cosign is not called" not test -e "$runner/cosign-call"; then
	pass "verify-signature is off by default"
fi

release_json "ptah_other_platform.tar.gz" yes
cp "$site/api/releases/tags/v1.0.0" "$site/api/releases/latest"
run_install latest
if expect "a missing archive permits a source build" [ "$status" -eq 0 ] &&
	expect "the build uses the release tag" grep -Fxq 'install ptah.run/cmd/ptah@v1.0.0' "$runner/go-call"; then
	pass "the source build uses the release tag"
fi

check_lookup_failure() {
	run_install "$1" "$2"
	if expect "$1 $3: failed lookup stops the installer" [ "$status" -ne 0 ] &&
		expect "$1 $3: the error names the release lookup" grep -q 'could not read' "$work/out" &&
		expect "$1 $3: no source build" not test -f "$runner/go-call" &&
		expect "$1 $3: no binary" not test -e "$bindir/ptah"; then
		pass "$1 $3: release lookup failed closed"
	fi
}
printf '{}\n' >"$site/api/releases/latest"
check_lookup_failure latest "$base/api" "missing assets"
for code in 403 404 503; do
	check_lookup_failure latest "$base/$code" "$code"
	check_lookup_failure v1.0.0 "$base/$code" "$code"
done
kill "$server_pid"
wait "$server_pid" 2>/dev/null || true
server_pid=""
check_lookup_failure latest "$base/api" "refused connection"

echo
if [ "$failures" -ne 0 ]; then
	echo "check-action-install: $failures of $checks assertions failed" >&2
	exit 1
fi
echo "check-action-install: OK ($checks assertions)"
