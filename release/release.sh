#!/usr/bin/env bash
#
# The release driver. Phases: preflight, plan, review, publish. Plan renders the
# changelog; review waits for the operator; publish calls the adapter and pushes.

set -euo pipefail

crates=(stigmerge stigmerge_peer stigmerge_fileindex)
phases=(preflight plan review publish)
script_dir=$(cd -- "$(dirname -- "$0")" && pwd)

usage() {
  echo "usage: $(basename "$0") [--dry-run] [--only <phase>] <version>" >&2
  echo "phases: ${phases[*]}" >&2
  exit 2
}

dry_run=0
only="" version=""

while [ "$#" -gt 0 ]; do
  case "$1" in
    --dry-run) dry_run=1; shift ;;
    --only) [ "$#" -ge 2 ] || usage; only=$2; shift 2 ;;
    -h | --help) usage ;;
    -*) echo "$(basename "$0"): unknown option: $1" >&2; usage ;;
    *) [ -z "$version" ] || { echo "$(basename "$0"): unexpected argument: $1" >&2; usage; }; version=$1; shift ;;
  esac
done
[ -n "$version" ] || usage

case "$only" in
  "") ;;
  preflight) echo "$(basename "$0"): --only does not run preflight; it runs only in a full run" >&2; exit 2 ;;
  plan | review | publish) ;;
  *) echo "$(basename "$0"): unknown phase: $only" >&2; usage ;;
esac

# The push is the last step: the bump commit to main, then the annotated tags.
push_release() {
  local ref crate refs=(HEAD:main)
  for crate in "${crates[@]}"; do refs+=("${crate}-v${version}"); done
  if [ "$dry_run" -eq 1 ]; then
    for ref in "${refs[@]}"; do echo "[dry-run] would run: git push origin $ref"; done
    return 0
  fi
  echo "=== push"
  for ref in "${refs[@]}"; do git push origin "$ref"; done
}

# A dry run prints the command; a real run renders in plan and commits in review.
run_phase() {
  local phase=$1
  local script="$script_dir/$phase.sh" extra=()
  if [ "$phase" = plan ]; then extra+=(--render); fi
  if [ "$phase" = review ]; then script="$script_dir/plan.sh"; extra+=(--commit); fi
  if [ "$phase" = publish ]; then script="$script_dir/adapters/crates-io.sh"; fi
  if [ "$dry_run" -eq 1 ]; then
    echo "[dry-run] would run: $script $version ${extra[*]}"
  else
    echo "=== $phase"
    if [ "$phase" = review ]; then
      echo "Review CHANGELOG.md, then press Enter to fold it into the release commit (Ctrl-C to abort)."
      read -r
    fi
    "$script" "$version" "${extra[@]}"
  fi
  if [ "$phase" = publish ]; then push_release; fi
}

if [ "$dry_run" -eq 1 ]; then
  echo "release $version (dry run): no phase is executed; phase order: ${phases[*]}"
fi

if [ -n "$only" ]; then
  run_phase "$only"
else
  if [ "$dry_run" -eq 0 ]; then run_phase preflight; fi
  for phase in plan review publish; do run_phase "$phase"; done
fi
