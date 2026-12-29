#!/usr/bin/env bash
#
# Stage-2 artifact build and publish. Builds the cargo-dist global artifacts --
# the shell installer, the homebrew formula, and the MSI -- from the per-target
# artifacts collected in target/distrib, then publishes them through the github
# and docker adapters. The crates.io publish is a separate stage run by
# release.sh and is deliberately not part of this script.

set -euo pipefail

script_dir=$(cd -- "$(dirname -- "$0")" && pwd)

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

# A dry run prints each command instead of running it.
run() {
  if [ "$dry_run" -eq 1 ]; then
    echo "[dry-run] would run: $*"
  else
    "$@"
  fi
}

run dist plan
run dist build --artifacts=global
run "$script_dir/adapters/github.sh" "$version"
run "$script_dir/adapters/docker.sh" "$version"