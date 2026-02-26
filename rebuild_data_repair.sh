#!/bin/bash
set -euo pipefail

SERVICE="data_repair"

echo "Stopping existing container for ${SERVICE} (if running)..."
docker-compose stop "${SERVICE}" >/dev/null 2>&1 || true

echo "Removing old container for ${SERVICE}..."
docker-compose rm -f "${SERVICE}" >/dev/null 2>&1 || true

echo "Rebuilding Docker service: ${SERVICE}"
docker-compose up --build -d --force-recreate --no-deps --remove-orphans "${SERVICE}"
