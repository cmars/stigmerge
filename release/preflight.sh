#!/usr/bin/env bash
#
# Preflight checks for a stigmerge release: a clean working tree, the main
# branch, the tools a release needs, and no crate already tagged with the
# version being released. These checks cover tools, not secrets; a missing
# secret fails later at the publish adapter with a clear message.

set -euo pipefail

crates=(stigmerge stigmerge_peer stigmerge_fileindex)
tools=(cargo git git-cliff)

if [ "$#" -ne 1 ]; then
  echo "usage: $(basename "$0") <version>" >&2
  exit 2
fi
version=$1

cd "$(git rev-parse --show-toplevel)"

failed=0

fail() {
  echo "preflight: FAIL: $*"
  failed=1
}

dirty=$(git status --porcelain)
if [ -n "$dirty" ]; then
  fail "working tree has uncommitted changes:"
  while IFS= read -r line; do
    echo "    $line"
  done <<< "$dirty"
fi

branch=$(git rev-parse --abbrev-ref HEAD)
if [ "$branch" != "main" ]; then
  fail "releases are cut from main, but HEAD is on '$branch'"
fi

missing=()
for tool in "${tools[@]}"; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    missing+=("$tool")
  fi
done
if [ "${#missing[@]}" -gt 0 ]; then
  fail "missing required tools: ${missing[*]}"
fi

tagged=()
for crate in "${crates[@]}"; do
  tag="${crate}-v${version}"
  if git rev-parse -q --verify "refs/tags/$tag" >/dev/null; then
    tagged+=("$tag")
  fi
done
if [ "${#tagged[@]}" -gt 0 ]; then
  fail "version $version is already tagged: ${tagged[*]}"
fi

if [ "$failed" -ne 0 ]; then
  echo "preflight: FAILED"
  exit 1
fi

echo "preflight: OK for version $version"
