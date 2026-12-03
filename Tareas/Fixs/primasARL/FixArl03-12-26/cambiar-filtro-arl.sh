#!/usr/bin/env bash
set -euo pipefail
export AWS_PAGER="" AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
export AMB="${1:-}" MODO="${2:-ver}"
case "$AMB" in dev|qa) ;; *) echo "Uso: bash cambiar-filtro-arl.sh <dev|qa> [--aplicar]"; exit 1 ;; esac

python3 - <<'PY'
import copy
import json
import os
import re
import sys
import time

import boto3
from boto3.dynamodb.conditions import Key

AMB, APLICAR = os.environ["AMB"], os.environ["MODO"] == "--aplicar"
CUENTAS = {"dev": "533267035849", "qa": "533267205627"}
cuenta = boto3.client("sts").get_caller_identity()["Account"]
if cuenta != CUENTAS[AMB]:
    sys.exit(f"La sesion es de la cuenta {cuenta}, que no es {AMB}. No se cambio nada.")

tabla = boto3.resource("dynamodb").Table(f"niif-{AMB}-cnf-mallas")
items = tabla.query(KeyConditionExpression=Key("PK").eq("MALLA#PRIMAS_ARL"), ConsistentRead=True)["Items"]
periodo = next(i for i in items if i["SK"] == "EXTRACCION")["controlExtraccion"]["periodo_negocio"]

cambios = []
for item in items:
    if not item["SK"].startswith("CICLO#"):
        continue
    nuevo = copy.deepcopy(item["segmentos"])
    for segmento in nuevo:
        for uso in segmento.get("estructuras", []):
            actual = uso.get("where")
            if uso.get("tabla") != "PAR_ENDOSOS" or not actual:
                continue
            print(f"{item['SK']} PAR_ENDOSOS actual: {actual}")
            partes = re.fullmatch(r"\s*PERIODO\s*(?:<=|=)\s*'(\d{6})'\s*", actual)
            if not partes:
                sys.exit("El filtro no es PERIODO = o PERIODO <=. No se cambio nada.")
            if partes[1] != periodo:
                sys.exit(f"El filtro dice {partes[1]} y la configuracion {periodo}. No se cambio nada.")
            uso["where"] = f"TO_CHAR(FEC_PROCESO_POINT,'YYYYMM') = '{periodo}'"
            print(f"{item['SK']} PAR_ENDOSOS nuevo:  {uso['where']}")
            cambios.append((item, nuevo))

if len(cambios) != 1:
    sys.exit(f"Se esperaba 1 filtro y hay {len(cambios)}. No se cambio nada.")
if not APLICAR:
    sys.exit("Solo lectura. Para aplicar, agregue --aplicar")

item, nuevo = cambios[0]
respaldo = f"respaldo-cnf-arl-{AMB}-{time.strftime('%Y%m%d-%H%M%S')}.json"
with open(respaldo, "w", encoding="utf-8") as archivo:
    json.dump(item, archivo, default=str, ensure_ascii=False, indent=2)
tabla.update_item(
    Key={"PK": item["PK"], "SK": item["SK"]},
    UpdateExpression="SET segmentos = :nuevo",
    ConditionExpression="segmentos = :anterior",
    ExpressionAttributeValues={":nuevo": nuevo, ":anterior": item["segmentos"]},
)
leido = tabla.get_item(Key={"PK": item["PK"], "SK": item["SK"]}, ConsistentRead=True)["Item"]
print("APLICADO Y VERIFICADO" if leido["segmentos"] == nuevo else "ERROR: lo leido no coincide", "| respaldo:", respaldo)
PY
