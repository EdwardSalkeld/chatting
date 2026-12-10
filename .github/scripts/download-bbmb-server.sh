#!/usr/bin/env bash
# Downloads the bbmb-server release binary that CI tests against into the
# directory given as the first argument.
set -euo pipefail

# Must match the bbmb release production runs: the `bbmb` flake input in
# EdwardSalkeld/lab (flake.nix). Change both together.
BBMB_VERSION="v10"

dest="${1:?usage: download-bbmb-server.sh <dest-dir>}"
base="https://github.com/EdwardSalkeld/bbmb/releases/download/${BBMB_VERSION}"

for name in bbmb-server-linux-amd64 bbmb-server-linux-amd64.sha256; do
  curl --retry 5 --retry-all-errors --retry-delay 2 -fsSL \
    -o "${dest}/${name}" "${base}/${name}"
done
(
  cd "${dest}"
  sha256sum -c bbmb-server-linux-amd64.sha256
)
chmod +x "${dest}/bbmb-server-linux-amd64"
