#!/usr/bin/env bash

cd $(dirname $0)/..

set -euxo pipefail

# The typed runner (stigmerge-e2e) reproduces this script's orchestration:
# build the old binary from the release tag in a git worktree with its own
# lockfile, build the current binary, run the upgrade scenario once, write
# one record per run to stdout, and exit non-zero if any run fails.
old_ref=${1:-stigmerge-v0.6.3}

cargo build
exec cargo run -q -p stigmerge-e2e -- --scenario upgrade --old-ref "${old_ref}"
