#!/bin/bash
set -euo pipefail

VERSION="${1:?Usage: ./release.sh <version>  (e.g. ./release.sh v0.7.0)}"

ROOT_MODULE="github.com/TraumTech/stapel-go"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

# Слой 0 — модули без внутренних зависимостей: корень (пакет stapel) и
# интерфейсы наблюдаемости.
BASE_MODULES=(. observability)

# Слой 1 — интеграции наблюдаемости: зависят только от observability.
INTEGRATIONS=(
  observability/franzgo
  observability/grpc
  observability/http
  observability/kafkago
  observability/mongo
  observability/mongov2
  observability/otel
  observability/pgx
  observability/prometheus
  observability/redis
  observability/river
  observability/sentry
  observability/zerolog
)

# Слой 2 — сборки по правилам платформы: «модуль: внутренние зависимости».
COMPOSITES=(
  "observability/stapel: . observability observability/otel observability/prometheus observability/sentry observability/zerolog"
  "postgres: . observability observability/pgx"
  "grpc: . observability observability/grpc"
)

module_path() {
  if [ "$1" = "." ]; then echo "${ROOT_MODULE}"; else echo "${ROOT_MODULE}/$1"; fi
}

# Зависимости берём по тегам из сети, а не из go.work: иначе в go.mod не
# попадут версии и суммы только что выпущенных модулей.
bump() {
  local module="$1"; shift
  for dep in "$@"; do
    echo "  ${module}: go get $(module_path "${dep}")@${VERSION}"
    (cd "${SCRIPT_DIR}/${module}" && GOWORK=off go get "$(module_path "${dep}")@${VERSION}")
  done
  (cd "${SCRIPT_DIR}/${module}" && GOWORK=off go mod tidy)
}

commit_and_push() {
  git add -A
  if git diff --cached --quiet; then
    echo "  нет изменений для коммита (go.mod уже на ${VERSION})"
  else
    git commit -m "$1"
    git push origin HEAD
  fi
}

echo "=== Release ${VERSION} ==="

# Идемпотентно: при запуске из CI по событию release тег корня уже создан
# самим релизом — tag.sh существующие теги пропускает.
echo ""
echo "--- Слой 0: теги корня и observability ---"
for module in "${BASE_MODULES[@]}"; do
  "${SCRIPT_DIR}/tag.sh" "${module}" "${VERSION}"
done
git push origin --tags

echo ""
echo "--- Слой 1: интеграции наблюдаемости ---"
for module in "${INTEGRATIONS[@]}"; do
  bump "${module}" observability
done
commit_and_push "release: update observability dependency to ${VERSION} in integrations"
for module in "${INTEGRATIONS[@]}"; do
  "${SCRIPT_DIR}/tag.sh" "${module}" "${VERSION}"
done
git push origin --tags

echo ""
echo "--- Слой 2: сборки платформы ---"
for entry in "${COMPOSITES[@]}"; do
  module="${entry%%:*}"
  read -r -a deps <<< "${entry#*:}"
  bump "${module}" "${deps[@]}"
done
(cd "${SCRIPT_DIR}" && go work sync)
commit_and_push "release: update SDK dependencies to ${VERSION} in platform modules"
for entry in "${COMPOSITES[@]}"; do
  "${SCRIPT_DIR}/tag.sh" "${entry%%:*}" "${VERSION}"
done
git push origin --tags

echo ""
echo "=== Release ${VERSION} complete ==="
