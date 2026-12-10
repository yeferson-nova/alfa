#!/usr/bin/env bash
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

AMBIENTE="${1:-}"
DESDE="${2:-}"
if [[ "$AMBIENTE" != "dev" && "$AMBIENTE" != "qa" ]] || ! [[ "$DESDE" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "Uso: bash descargar-configs-emisiones.sh dev|qa AAAA-MM-DD"
  echo "Solo lectura: baja las versiones (desde esa fecha UTC) de los 3 JSON de extraccion de Emisiones."
  exit 1
fi

CUBETA="niif-$AMBIENTE-assets"
CARPETA="$HOME/configs-emisiones-$AMBIENTE-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$CARPETA"
for LLAVE in pcr-vida/config_extraccion_pcr_vida.json generales/config_extraccion_generales.json satelites/config_extraccion_satelites.json; do
  CASO="$(dirname "$LLAVE")"
  aws s3api list-object-versions --bucket "$CUBETA" --prefix "$LLAVE" \
    --query "Versions[?Key=='$LLAVE'].[VersionId,LastModified]" --output text |
  while read -r VERSION FECHA; do
    [[ "$FECHA" < "$DESDE" ]] && continue
    NOMBRE="$CASO-$(echo "$FECHA" | cut -c1-19 | tr -d ':-')Z.json"
    aws s3api get-object --bucket "$CUBETA" --key "$LLAVE" --version-id "$VERSION" "$CARPETA/$NOMBRE" >/dev/null
    python3 -c "
import json,sys
d=json.load(open(sys.argv[1]))
print('%-48s lote %s | universos %d | tablas con universo_id %d' % (sys.argv[2], d.get('lote_cargue_id'), len(d.get('universos') or {}),
      json.dumps(d).count('\"universo_id\"')))" "$CARPETA/$NOMBRE" "$NOMBRE"
  done
done
tar czf "$CARPETA.tar.gz" -C "$HOME" "$(basename "$CARPETA")"
echo
echo "Paquete para descargar: $CARPETA.tar.gz"
