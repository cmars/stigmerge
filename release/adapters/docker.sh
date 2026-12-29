#!/usr/bin/env bash
#
# Publish adapter: Docker Hub. Logs in with DOCKERHUB_USERNAME and
# DOCKERHUB_TOKEN, builds the image from the repository Dockerfile, and pushes
# it tagged with the release version. A push is inherently idempotent, so a
# re-run is safe.

set -euo pipefail

image="stigmerge/stigmerge"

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
  echo "docker: release $version (dry run; nothing is executed)"
  echo "  DOCKERHUB_USERNAME and DOCKERHUB_TOKEN must be set"
  echo "  print \"\$DOCKERHUB_TOKEN\" | docker login -u \"\$DOCKERHUB_USERNAME\" --password-stdin"
  echo "  docker build -t $image:$version ."
  echo "  docker push $image:$version"
  exit 0
fi

if [ -z "${DOCKERHUB_USERNAME:-}" ] || [ -z "${DOCKERHUB_TOKEN:-}" ]; then
  echo "docker: DOCKERHUB_USERNAME and DOCKERHUB_TOKEN must be set on the release box" >&2
  exit 1
fi

printf '%s' "$DOCKERHUB_TOKEN" | docker login -u "$DOCKERHUB_USERNAME" --password-stdin
docker build -t "$image:$version" .
docker push "$image:$version"
