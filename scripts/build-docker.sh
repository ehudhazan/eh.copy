#!/usr/bin/env bash
set -euo pipefail

IMAGE_REPO="${IMAGE_REPO:-ehudhazan/ehcopy}"
TODAY="$(date +%Y.%m.%d)"
TODAY_ISO="$(date +%Y-%m-%d)"
DAY_COMMITS="$(git rev-list --count --since="${TODAY_ISO} 00:00:00" HEAD)"
VERSION="${TODAY}.${DAY_COMMITS}"

echo "Building ${IMAGE_REPO}:${VERSION} and ${IMAGE_REPO}:latest ..."
docker build \
  -t "${IMAGE_REPO}:latest" \
  -t "${IMAGE_REPO}:${VERSION}" \
  .

if [[ "${1:-}" == "--push" ]]; then
  echo "Pushing ${IMAGE_REPO}:${VERSION} and ${IMAGE_REPO}:latest ..."
  docker push "${IMAGE_REPO}:${VERSION}"
  docker push "${IMAGE_REPO}:latest"
fi

echo "Done: ${IMAGE_REPO}:${VERSION} + ${IMAGE_REPO}:latest"
