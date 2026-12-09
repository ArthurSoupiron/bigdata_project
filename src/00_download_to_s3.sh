#!/usr/bin/env bash
# Etape 0 : telecharge les 3 fichiers bruts OpenFlights et les depose sur S3 (MinIO Onyxia).
# Usage : export BUCKET=<identifiant_onyxia> && bash src/00_download_to_s3.sh
set -euo pipefail
source "$(dirname "$0")/config.env"

WORKDIR="$(mktemp -d)"
echo "[$(date -Iseconds)] Telechargement dans ${WORKDIR}"
for f in airports routes airlines; do
  curl -sSfL -o "${WORKDIR}/${f}.dat" "${OPENFLIGHTS_URL}/${f}.dat"
done

echo "[$(date -Iseconds)] Tailles et empreintes SHA-256 :"
ls -l "${WORKDIR}"/*.dat
du -ch "${WORKDIR}"/*.dat | tail -1
sha256sum "${WORKDIR}"/*.dat | tee "${WORKDIR}/SHA256SUMS"

echo "[$(date -Iseconds)] Upload vers s3/${BUCKET}/${RAW_PREFIX}/"
mc cp "${WORKDIR}"/*.dat "${WORKDIR}/SHA256SUMS" "s3/${BUCKET}/${RAW_PREFIX}/"
mc ls "s3/${BUCKET}/${RAW_PREFIX}/"
echo "[$(date -Iseconds)] Etape 0 terminee"
