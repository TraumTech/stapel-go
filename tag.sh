#!/bin/bash
set -euo pipefail

MODULE="${1:?Usage: ./tag.sh <module> <version>  (e.g. ./tag.sh observability/redis v0.1.1)}"
VERSION="${2:?Usage: ./tag.sh <module> <version>  (e.g. ./tag.sh observability/redis v0.1.1)}"

if [ "$MODULE" = "." ]; then
  TAG="${VERSION}"
else
  TAG="${MODULE}/${VERSION}"
fi

if git rev-parse -q --verify "refs/tags/${TAG}" >/dev/null; then
  echo "Tag exists, skipping: $TAG"
else
  git tag "$TAG"
  echo "Created tag: $TAG"
fi
