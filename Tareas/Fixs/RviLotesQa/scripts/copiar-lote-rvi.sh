#!/usr/bin/env bash
# Copia un lote de Silver de la ruta anterior a la ruta por caso de uso que lee la remediación.
#   bash copiar-lote-rvi.sh            -> revisar (solo lectura): archivos, filas y destino
#   bash copiar-lote-rvi.sh copiar     -> revisa y, solo si todo cuadra, copia y comprueba el resultado
# Requiere pyarrow: python3 -m pip install pyarrow
# No borra nada. Para deshacer: borrar la carpeta de destino (el bucket tiene versionado).
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
MODO="${1:-revisar}"
SALIDA="copiar-lote-rvi-${MODO}-$(date -u +%Y%m%dT%H%M%SZ).txt"
python3 - "$MODO" <<'EOF' 2>&1 | sed -E 's/(^|[^0-9])[0-9]{12}([^0-9]|$)/\1<cuenta>\2/g' | tee "$SALIDA"
import sys
import boto3
import pyarrow.compute as pc
import pyarrow.fs as pafs
import pyarrow.parquet as pq

MODO = sys.argv[1]
BUCKET = "alfa-datalake-qa-silver"
ORIGEN = "niif/ALFAPRD/general/alfaprd_general_anp_movimientos_pago/"
DESTINO = ORIGEN + "caso_uso=reserva_matematica_rvi/data/"
LOTE = 1795038161
FILAS_ESPERADAS = 22904074
ARCHIVOS_ESPERADOS = 20

if MODO not in ("revisar", "copiar"):
    sys.exit("Modo no valido: use revisar o copiar")

s3 = boto3.client("s3")
fs = pafs.S3FileSystem(region="us-east-1")


def parquet_directos(prefijo):
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefijo):
        for objeto in pagina.get("Contents", []):
            clave = objeto["Key"]
            if clave.endswith(".parquet") and objeto["Size"] > 0 and "/" not in clave[len(prefijo):]:
                yield clave


def filas_por_lote(clave):
    archivo = pq.ParquetFile(fs.open_input_file(f"{BUCKET}/{clave}"))
    columna = next(n for n in archivo.schema_arrow.names if n.lower() == "lote_cargue_id")
    valores = archivo.read(columns=[columna]).column(0).cast("int64")
    return {x["values"]: x["counts"] for x in pc.value_counts(valores).to_pylist()}


def revisar_origen():
    archivos, filas, mezclados = [], 0, 0
    for clave in parquet_directos(ORIGEN):
        lotes = filas_por_lote(clave)
        if set(lotes) == {LOTE}:
            archivos.append(clave)
            filas += lotes[LOTE]
        elif LOTE in lotes:
            mezclados += 1
    return archivos, filas, mezclados


def contar_destino():
    claves = list(parquet_directos(DESTINO))
    filas = sum(filas_por_lote(c).get(LOTE, 0) for c in claves)
    return claves, filas


print(f"== Modo: {MODO} | lote {LOTE} | s3://{BUCKET}/{ORIGEN} -> .../caso_uso=reserva_matematica_rvi/data/")
archivos, filas, mezclados = revisar_origen()
destino_previo = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=DESTINO)
                  for o in p.get("Contents", [])]
checks = {
    f"archivos del lote = {ARCHIVOS_ESPERADOS}": len(archivos) == ARCHIVOS_ESPERADOS,
    f"filas del lote = {FILAS_ESPERADAS}": filas == FILAS_ESPERADAS,
    "sin archivos con lotes mezclados": mezclados == 0,
    "destino vacio": not destino_previo,
}
print(f"   archivos: {len(archivos)} | filas: {filas} | mezclados: {mezclados} | objetos en destino: {len(destino_previo)}")
for texto, ok in checks.items():
    print(f"   {'PASS' if ok else 'FAIL'} {texto}")

if not all(checks.values()):
    sys.exit("FAIL: no se copia nada")
if MODO == "revisar":
    print("OK: todo cuadra. Para copiar: bash copiar-lote-rvi.sh copiar")
    sys.exit(0)

print("== Copiando")
for clave in archivos:
    nombre = clave.rsplit("/", 1)[-1]
    s3.copy_object(Bucket=BUCKET, Key=DESTINO + nombre, CopySource={"Bucket": BUCKET, "Key": clave})
    print("   copiado", nombre)

print("== Comprobacion")
claves, filas_destino = contar_destino()
ok = len(claves) == ARCHIVOS_ESPERADOS and filas_destino == FILAS_ESPERADAS
print(f"   {'PASS' if ok else 'FAIL'} destino con {len(claves)} archivos y {filas_destino} filas del lote {LOTE}")
sys.exit(0 if ok else 1)
EOF
echo "Salida: $SALIDA"
