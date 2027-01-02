#!/usr/bin/env bash
# Install native Virtbyte packages from GitHub Releases without a checkout.
set -euo pipefail

usage() {
  echo "Usage: install.sh [all-in-one|control-plane|agent] [vMAJOR.MINOR.PATCH]"
}

fail() {
  echo "Virtbyte: $*" >&2
  exit 1
}

role=${1:-all-in-one}
tag=${2:-}
case "$role" in
  -h|--help) usage; exit 0 ;;
  all-in-one|control-plane|agent) ;;
  *) usage >&2; exit 2 ;;
esac
(( $# <= 2 )) || fail "Too many arguments"
[[ -z "$tag" || "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "Expected vMAJOR.MINOR.PATCH"
[[ $(uname -s) == Linux && $(uname -m) == x86_64 ]] || fail "Native packages require Linux x86_64"
for tool in curl python3 sha256sum; do
  command -v "$tool" >/dev/null || fail "Install $tool first"
done

if command -v apt-get >/dev/null; then
  format=deb
  manager=apt-get
elif command -v dnf >/dev/null; then
  format=rpm
  manager=dnf
else
  fail "Install with apt-get or dnf"
fi

privilege=()
if (( EUID != 0 )); then
  command -v sudo >/dev/null || fail "Run as root or install sudo"
  privilege=(sudo)
fi

download() {
  curl --proto '=https' --proto-redir '=https' -fsSL --retry 3 --connect-timeout 15 -o "$2" "$1"
}

work=$(mktemp -d /tmp/virtbyte-install.XXXXXXXX)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
repo=Virtbyte/virtbyte
api="https://api.github.com/repos/$repo/releases"
if [[ -n "$tag" ]]; then
  download "$api/tags/$tag" releases.json
else
  download "$api" releases.json
fi

# Select a complete set from one stable release. GitHub supplies the SHA-256
# digest for each asset, including releases with versioned checksum filenames.
python3 - "$role" "$format" "$tag" > packages <<'PY'
import json
import re
import sys

role, package_format, requested = sys.argv[1:]
components = ["control-plane", "agent"] if role == "all-in-one" else [role]
with open("releases.json", encoding="utf-8") as source:
    data = json.load(source)
releases = [data] if requested else data
for release in releases:
    tag = release["tag_name"]
    if release["draft"] or release["prerelease"] or not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tag):
        continue
    if requested and tag != requested:
        continue
    version = tag[1:]
    suffix = f"_{version}_amd64.deb" if package_format == "deb" else f"-{version}-1.x86_64.rpm"
    names = [f"virtbyte-{component}{suffix}" for component in components]
    assets = {asset["name"]: asset for asset in release["assets"]}
    if not all(name in assets for name in names):
        continue
    for name in names:
        digest = assets[name].get("digest") or ""
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            sys.exit(f"Missing SHA-256 digest for {name}")
        print(tag, name, digest[7:])
    break
else:
    sys.exit(f"No complete {package_format} package set for {role} in {requested or 'recent stable releases'}")
PY

packages=()
while read -r selected filename digest; do
  echo "Downloading $selected $filename"
  download "https://github.com/$repo/releases/download/$selected/$filename" "$filename"
  printf '%s  %s\n' "$digest" "$filename" | sha256sum --check --strict
  packages+=("$work/$filename")
done < packages
(( ${#packages[@]} > 0 )) || fail "No verified packages"

"${privilege[@]}" "$manager" install "${packages[@]}"
echo "Complete configuration before starting services. See https://github.com/$repo/blob/main/docs/runbooks/deploy-plain-os.md"
