#!/usr/bin/env bash
#
# Plan a release. --render bumps the manifests, commits, tags, and renders the
# changelog, then stops for review. --commit folds the changelog into the bump
# commit and re-points the tags. Nothing is inferred from history.

set -euo pipefail

# Published crates by package name; stigmerge-e2e is excluded (publish = false).
crates=(stigmerge stigmerge_peer stigmerge_fileindex)

usage() {
  echo "usage: $(basename "$0") [--dry-run | --render | --commit] <version>" >&2
  exit 2
}

mode=""
version=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --dry-run) mode="dry-run"; shift ;;
    --render) mode="render"; shift ;;
    --commit) mode="commit"; shift ;;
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

print_plan() {
  local crate
  echo "plan: release $version"
  for crate in "${crates[@]}"; do
    echo "  bump ${crate//_/-}/Cargo.toml and tag ${crate}-v${version} (annotated)"
  done
  echo "  bump Cargo.toml [workspace.package] and refresh Cargo.lock (cargo update -w)"
  echo "  render: git-cliff --config cliff.toml --tag stigmerge-v${version} --latest --prepend CHANGELOG.md"
  echo "  commit bump + lock + changelog in one commit; the tags point at it"
}

if [ "$mode" = "dry-run" ] || [ -z "$mode" ]; then
  print_plan
  exit 0
fi

set_version() { sed -i -E "s/^version = \"[^\"]*\"/version = \"$version\"/" "$1"; }

if [ "$mode" = "render" ]; then
  for crate in "${crates[@]}"; do
    set_version "${crate//_/-}/Cargo.toml"
  done
  set_version Cargo.toml
  cargo update -w
  git add Cargo.toml Cargo.lock stigmerge/Cargo.toml stigmerge-peer/Cargo.toml stigmerge-fileindex/Cargo.toml
  git commit -m "chore: release v${version}"
  for crate in "${crates[@]}"; do
    git tag -a "${crate}-v${version}" -m "release ${crate} ${version}"
  done
  git-cliff --config cliff.toml --tag "stigmerge-v${version}" --latest --prepend CHANGELOG.md
  exit 0
fi

# --commit: fold the reviewed changelog into the bump commit, then re-point the tags.
git add CHANGELOG.md
git commit --amend --no-edit
for crate in "${crates[@]}"; do
  git tag -a -f "${crate}-v${version}" -m "release ${crate} ${version}"
done
