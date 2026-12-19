#!/usr/bin/env bash

cd $(dirname $0)/..

set -euxo pipefail

# The typed runner (stigmerge-e2e) reproduces this script's orchestration:
# build the workspace, run the seed-fetch scenario once, write one record per
# run to stdout, and exit non-zero if any run fails.
cargo build
exec cargo run -q -p stigmerge-e2e -- --scenario seed-fetch
