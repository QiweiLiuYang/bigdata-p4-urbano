#!/usr/bin/env bash
set -e

cd "$(dirname "$0")/.."

if [ -f .env ]; then
    set -a
    source .env
    set +a
fi

if [ -n "$RECOLECTOR_ORIGEN" ]; then
    rsync -avz "$RECOLECTOR_ORIGEN" data/raw/
else
    echo "Recolector en local (sin RECOLECTOR_ORIGEN): se omite rsync"
fi

.venv/bin/python datalake/subir_raw.py