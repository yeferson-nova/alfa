#!/usr/bin/env bash
set -uo pipefail

MODO="${1:-revisar}"
LOTE="${2:-20261210150552}"
BUCKET="niif-qa-assets"
REGION="${AWS_REGION:-us-east-1}"
CARPETA="$HOME/corregir-manifiestos-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$CARPETA"

BASES=(
  "pcr-vida 2026-12-10T23:08:30+00:00"
  "generales 2026-12-10T23:08:32+00:00"
  "satelites 2026-12-11T01:12:24+00:00"
)

echo "Modo: $MODO | lote esperado: $LOTE | respaldo y archivos en $CARPETA"
[ "$MODO" = "revisar" ] || [ "$MODO" = "aplicar" ] || { echo "Uso: bash corregir-manifiestos-reused.sh [revisar|aplicar] [lote]"; exit 1; }

fallo=0
for entrada in "${BASES[@]}"; do
  read -r caso fecha <<< "$entrada"
  clave="$caso/parametros_extraccion.json"
  version=$(aws s3api list-object-versions --bucket "$BUCKET" --prefix "$clave" --region "$REGION" \
    --query "Versions[?Key=='$clave' && LastModified=='$fecha'].VersionId" --output text)
  if [ -z "$version" ] || [ "$version" = "None" ]; then
    echo "== $caso: no existe la version base de $fecha"
    fallo=1
    continue
  fi
  aws s3api get-object --bucket "$BUCKET" --key "$clave" --region "$REGION" "$CARPETA/$caso-actual.json" >/dev/null
  aws s3api get-object --bucket "$BUCKET" --key "$clave" --version-id "$version" --region "$REGION" "$CARPETA/$caso-base.json" >/dev/null

  python3 - "$CARPETA/$caso-base.json" "$CARPETA/$caso-corregido.json" "$LOTE" "$caso" "$fecha" <<'EOF' || fallo=1
import json, sys
base, destino, lote, caso, fecha = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5]
d = json.load(open(base, encoding="utf-8-sig"))
problemas = []
if int(d.get("lote_cargue_id") or 0) != lote:
    problemas.append(f"lote del manifiesto {d.get('lote_cargue_id')}")
if d.get("estado_extraccion") != "SUCCESS":
    problemas.append(f"estado_extraccion {d.get('estado_extraccion')}")
for clave in ("estado_validacion", "estado_remediacion", "datasets_disponibilizados_silver"):
    if d.get(clave) is not None:
        problemas.append(f"la base ya trae {clave}")
cambiadas, intactas = [], []
for item in d.get("datasets_extraidos", []):
    if int(item.get("lote_cargue_id_dataset") or 0) != lote:
        problemas.append(f"{item.get('tabla_relativa')} con lote {item.get('lote_cargue_id_dataset')}")
    if item.get("estado") == "REUSED":
        item["estado"] = "COMPLETE"
        item["datos_nuevos"] = True
        cambiadas.append(item["tabla_relativa"])
    else:
        intactas.append(f"{item['tabla_relativa']} ({item.get('estado')}, datos_nuevos {item.get('datos_nuevos')})")
print(f"== {caso} | base {fecha} | lote {d.get('lote_cargue_id')} | tablas {len(d.get('datasets_extraidos', []))} | REUSED a COMPLETE: {len(cambiadas)} | sin cambio: {len(intactas)}")
for t in intactas:
    print("   sin cambio:", t)
if problemas:
    print("   NO SE CORRIGE:", "; ".join(problemas))
    sys.exit(1)
json.dump(d, open(destino, "w", encoding="utf-8"), ensure_ascii=False, indent=2)
EOF
done

if [ "$fallo" -ne 0 ]; then
  echo "Se detiene: alguna base no cumple. No se subio nada."
  exit 1
fi

if [ "$MODO" = "revisar" ]; then
  echo "Revision terminada. No se subio nada. Para subir: bash corregir-manifiestos-reused.sh aplicar $LOTE"
  exit 0
fi

for entrada in "${BASES[@]}"; do
  read -r caso fecha <<< "$entrada"
  aws s3 cp "$CARPETA/$caso-corregido.json" "s3://$BUCKET/$caso/parametros_extraccion.json" \
    --content-type application/json --region "$REGION" >/dev/null && echo "subido: s3://$BUCKET/$caso/parametros_extraccion.json"
done
echo "Respaldo de las versiones que estaban vigentes: $CARPETA/*-actual.json"
echo "Siguiente: nohup bash continuar-emisiones-silver.sh qa EMISIONES-202606-20261210T150550Z $LOTE > continuar2.log 2>&1 &"
