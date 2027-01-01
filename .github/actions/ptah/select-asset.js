// Picks the release archive for one platform and the checksums.txt that
// verifies it. Prints the archive name, the archive URL, the checksums URL, the
// release tag and the URL of the signature of checksums.txt, one per line. The
// last line is empty for a release without a signature.
//
// Exit status:
//   0  both were found
//   2  the release has no archive for this platform, so the caller may build
//      from the release tag printed on stdout
//   3  the release has an archive but no checksums.txt; the caller must not
//      install an archive it cannot verify, and must not fall back to a build
//      from source to get around that
const fs = require("fs");

const [releasePath, os, arch, version] = process.argv.slice(2);
const release = JSON.parse(fs.readFileSync(releasePath, "utf8"));
const { assets, tag_name: tag } = release;
if (!Array.isArray(assets) || !/^v\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/.test(tag) ||
    (version !== "latest" && tag !== version)) {
  console.error("Expected a Ptah release with a matching version tag and an asset list");
  process.exit(1);
}
const suffix = `_${os}_${arch}.tar.gz`;
const archive = assets.find((candidate) => candidate.name.endsWith(suffix));

if (!archive) {
  const names = assets.map((candidate) => candidate.name).join(", ");
  console.error(`no Ptah release asset ending with ${suffix}; available assets: ${names}`);
  console.log(tag);
  process.exit(2);
}

const checksums = assets.find((candidate) => candidate.name === "checksums.txt");
if (!checksums) {
  console.error(`release has ${archive.name} but no checksums.txt to verify it against`);
  process.exit(3);
}

console.log(archive.name);
console.log(archive.browser_download_url);
console.log(checksums.browser_download_url);
console.log(tag);
console.log(assets.find((candidate) => candidate.name === "checksums.txt.sigstore.json")?.browser_download_url ?? "");
