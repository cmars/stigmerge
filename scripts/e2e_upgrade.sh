#!/usr/bin/env bash

cd $(dirname $0)/..

set -euxo pipefail

# Delay increments by one until the max poll delay is reached
# So a max poll delay of 25 will allow an overall timeout of
# 1+2+...+25 = 300s
max_poll_delay=25

old_ref=${1:-stigmerge-v0.6.3}

old_dir=$(mktemp -d)
seed_dir=$(mktemp -d)
fetch_dir=$(mktemp -d)

cleanup() {
    # Kill by PID; the backgrounded subshells exec the binary, so the
    # background PID is the binary itself.
    kill ${old_seed_pid:-} ${new_seed_pid:-} ${fetch_pid:-} 2>/dev/null || true
    git worktree remove --force ${old_dir} 2>/dev/null || true
    rm -rf ${seed_dir} ${fetch_dir}
}
trap cleanup EXIT

# Build the old binary from the release tag with its own lockfile, so the
# state directory starts out written by the previous release.
git worktree add --detach ${old_dir} ${old_ref}
(cd ${old_dir} && cargo build)
old_binary=${old_dir}/target/debug/stigmerge

cargo build
new_binary=$(pwd)/target/debug/stigmerge

head -c 2097153 /dev/urandom > ${seed_dir}/testfile
digest=$(sha256sum ${seed_dir}/testfile | cut -d' ' -f1)

function get_seed_key {
    cat ${seed_dir}/state/share_key 2>/dev/null || true
}

# The old seeder writes the state directory this test then opens in place.
(cd ${seed_dir}; exec ${old_binary} --no-ui --state-dir ${seed_dir}/state seed testfile 2>&1 > old_seed.log) &
old_seed_pid=$!

for i in $(seq $max_poll_delay); do
    seed_key=$(get_seed_key || true)
    if [ -n "${seed_key}" ]; then
        break
    fi
    sleep ${i}
done

if [ -z "${seed_key}" ]; then
    cat ${seed_dir}/old_seed.log
    echo "old seeder never announced"
    exit 1
fi
echo "got seed key ${seed_key}"

kill ${old_seed_pid}
wait ${old_seed_pid} 2>/dev/null || true

# The new binary opens the state directory the old version wrote: table store
# migration and node identity load. It stays resident so the fetch has a seeder.
(cd ${seed_dir}; exec ${new_binary} --no-ui --state-dir ${seed_dir}/state seed testfile 2>&1 > new_seed.log) &
new_seed_pid=$!

(cd ${fetch_dir}; exec ${new_binary} --no-ui --state-dir ${fetch_dir}/state fetch ${seed_key}) &
fetch_pid=$!

for i in $(seq $max_poll_delay); do
    if [ -e ${fetch_dir}/testfile ]; then
        fetch_digest=$(sha256sum ${fetch_dir}/testfile | cut -d' ' -f1)
        if [ "${digest}" = "${fetch_digest}" ]; then
            break
        fi
    fi
    sleep ${i}
done

if [ ! -e ${fetch_dir}/testfile ] || [ "${digest}" != "${fetch_digest}" ]; then
    cat ${seed_dir}/new_seed.log
    echo "upgrade fetch failed"
    exit 1
fi
echo "upgrade fetch digest matches"
