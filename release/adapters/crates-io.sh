#!/usr/bin/env bash
#
# Publish adapter: crates.io. Publishes each published crate with cargo, using
# CARGO_REGISTRY_TOKEN, which cargo reads from the environment. An
# already-uploaded version counts as success, so a re-run is safe.

set -euo pipefail

# Published in dependency order. cargo publish resolves each workspace dep
# against crates.io (the path is stripped), so a dependent must come after the
# crates it needs. stigmerge-e2e is excluded (publish = false).
crates=(stigmerge_fileindex stigmerge_peer stigmerge)

usage() {
  echo "usage: $(basename "$0") [--dry-run] <version>" >&2
  exit 2
}

dry_run=0
version=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --dry-run) dry_run=1; shift ;;
    -h | --help) usage ;;
    -*) echo "$(basename "$0"): unknown option: $1" >&2; usage ;;
    *)
      if [ -n "$version" ]; then
        echo "$(basename "$0"): unexpected argument: $1" >&2
        usage
      fi
      version=$1
      shift
      ;;
  esac
done
[ -n "$version" ] || usage

cd "$(git rev-parse --show-toplevel)"

if [ "$dry_run" -eq 1 ]; then
  echo "crates-io: release $version (dry run; nothing is executed)"
  echo "  CARGO_REGISTRY_TOKEN must be set; cargo reads it from the environment"
  for crate in "${crates[@]}"; do
    echo "  cargo publish -p $crate"
  done
  exit 0
fi

if [ -z "${CARGO_REGISTRY_TOKEN:-}" ]; then
  echo "crates-io: CARGO_REGISTRY_TOKEN is not set; export it on the release box" >&2
  exit 1
fi

# A version that is already on crates.io is success, so a re-run is safe.
for crate in "${crates[@]}"; do
  if output=$(cargo publish -p "$crate" 2>&1); then
    echo "crates-io: published $crate $version"
  elif grep -qi "already" <<< "$output"; then
    echo "crates-io: $crate $version is already published; treating as success"
  else
    echo "$output" >&2
    echo "crates-io: failed to publish $crate $version" >&2
    exit 1
  fi
done
