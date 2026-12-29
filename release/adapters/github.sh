#!/usr/bin/env bash
# Publish adapter: GitHub. Creates the release on the stigmerge-v<version> tag, uploads
# the artifacts, and pushes the formula to cmars/homebrew-tap. Idempotent: an existing
# release and an unchanged formula are both no-ops, so a re-run is safe.

set -euo pipefail

tap_repo="cmars/homebrew-tap"
formula="target/distrib/stigmerge.rb"

usage() { echo "usage: $(basename "$0") [--dry-run] <version>" >&2; exit 2; }

dry_run=0
version=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --dry-run) dry_run=1; shift ;;
    -h | --help) usage ;;
    -*) echo "$(basename "$0"): unknown option: $1" >&2; usage ;;
    *)
      [ -z "$version" ] || { echo "$(basename "$0"): unexpected argument: $1" >&2; usage; }
      version=$1; shift ;;
  esac
done
[ -n "$version" ] || usage

cd "$(git rev-parse --show-toplevel)"; tag="stigmerge-v${version}"

if [ "$dry_run" -eq 1 ]; then
  echo "github: release $version (dry run; nothing is executed)"
  echo "  gh release view $tag || gh release create $tag --title 'stigmerge v$version' --notes '<CHANGELOG.md entry>'"
  echo "  gh release upload --clobber $tag target/distrib/*"
  echo "  git clone https://x-access-token:<HOMEBREW_TAP_TOKEN>@github.com/$tap_repo.git <tmp> (token masked;"
  echo "  gh repo clone $tap_repo when unset; in the action (GITHUB_ACTIONS=true) a missing token fails instead) && cp $formula <tmp>/ && commit + push to that URL (only if changed)"
  exit 0
fi
if [ -z "${HOMEBREW_TAP_TOKEN:-}" ] && [ "${GITHUB_ACTIONS:-}" = "true" ]; then
  echo "github: HOMEBREW_TAP_TOKEN is required to push $tap_repo in the action" >&2
  exit 1
fi
[ -f "$formula" ] || { echo "github: missing $formula; run the build first" >&2; exit 1; }
assets=(target/distrib/*)
[ -e "${assets[0]}" ] || { echo "github: no build artifacts in target/distrib" >&2; exit 1; }

git rev-parse -q --verify "refs/tags/$tag" >/dev/null || { echo "github: tag $tag not found; run the build first" >&2; exit 1; }
# The body is the changelog entry for this version, read from CHANGELOG.md; stage 1 rendered it and the action has no git-cliff.
body=$(awk -v v="$version" 'index($0, "## [") == 1 { if (found) exit; if (index($0, v)) found = 1 } found' CHANGELOG.md 2>/dev/null) || body=""
[ -n "$body" ] || body="stigmerge $version; see CHANGELOG.md"
if ! gh release view "$tag" >/dev/null 2>&1; then
  gh release create "$tag" --title "stigmerge v$version" --notes "$body"
fi
# --clobber makes a re-run after a partial upload safe.
gh release upload --clobber "$tag" "${assets[@]}"

# Tap: clone, drop in the formula, and commit only when it changed, so a re-run makes
# no empty commit. GITHUB_TOKEN cannot push cross-repo, so HOMEBREW_TAP_TOKEN (a
# fine-grained PAT for cmars/homebrew-tap, contents write) authenticates the clone and
# push when set; without it, fall back to gh auth (release box). GitHub Actions always
# sets GITHUB_ACTIONS=true, so there a missing token fails clearly instead of a 403.
tap_dir=$(mktemp -d)
trap 'rm -rf "$tap_dir"' EXIT
if [ -n "${HOMEBREW_TAP_TOKEN:-}" ]; then
  tap_url="https://x-access-token:${HOMEBREW_TAP_TOKEN}@github.com/${tap_repo}.git"
  git clone --quiet "$tap_url" "$tap_dir"
  # Reset the remote so the token does not persist in the clone's .git/config.
  git -C "$tap_dir" remote set-url origin "https://github.com/${tap_repo}.git"
  tap_push=(git -C "$tap_dir" push "$tap_url" HEAD)
else
  gh repo clone "$tap_repo" "$tap_dir"
  tap_push=(git -C "$tap_dir" push)
fi
cp "$formula" "$tap_dir/"
git -C "$tap_dir" add -A
if git -C "$tap_dir" diff --cached --quiet; then
  echo "github: tap formula unchanged; nothing to push"
else
  git -C "$tap_dir" commit -m "stigmerge: formula $version"
  "${tap_push[@]}"
fi
