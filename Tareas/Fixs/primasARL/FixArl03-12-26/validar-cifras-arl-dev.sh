#!/usr/bin/env bash
set -uo pipefail
export AWS_PAGER="" AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
export AMB="${AMB:-dev}" PERIODO="${1:-202603}" WG="${WG:-primary}" OUT="${OUT:-}"
SALIDA="validar-cifras-arl-${AMB}-${PERIODO}-$(date -u +%Y%m%d-%H%M%S).txt"

python3 - <<'PY' 2>&1 | tee "$SALIDA"
import json
import os
import re
import sys
import time

import boto3
from boto3.dynamodb.conditions import Key

AMB, PERIODO, WG, OUT = (os.environ[v] for v in ("AMB", "PERIODO", "WG", "OUT"))
if not re.fullmatch(r"\d{6}", PERIODO):
    sys.exit("El periodo debe ser AAAAMM")

BASE = f"niif-{AMB}-gold-catalog-db"
TABLA = f'"{BASE}"."scd_primas_arl"'
ASSETS = f"niif-{AMB}-assets"
GOLD = f"alfa-datalake-{AMB}-gold"
s3, athena = boto3.client("s3"), boto3.client("athena")


def titulo(texto):
    print(f"\n== {texto}")


def intentar(accion):
    try:
        return accion()
    except Exception as error:
        print(f"NO SE PUDO LEER: {type(error).__name__}: {str(error)[:200]}")
        return None


def leer_json(bucket, llave):
    objeto = s3.get_object(Bucket=bucket, Key=llave)
    print(f"s3://{bucket}/{llave} modificado {objeto['LastModified']:%Y-%m-%d %H:%M:%S} UTC")
    return json.loads(objeto["Body"].read())


def buscar(nodo, clave):
    if isinstance(nodo, dict):
        for nombre, valor in nodo.items():
            if nombre == clave and valor is not None:
                yield valor
            yield from buscar(valor, clave)
    elif isinstance(nodo, list):
        for valor in nodo:
            yield from buscar(valor, clave)


def consultar(sql):
    pedido = {"QueryString": sql, "WorkGroup": WG, "QueryExecutionContext": {"Database": BASE}}
    if OUT:
        pedido["ResultConfiguration"] = {"OutputLocation": OUT}
    identificador = athena.start_query_execution(**pedido)["QueryExecutionId"]
    for _ in range(120):
        estado = athena.get_query_execution(QueryExecutionId=identificador)["QueryExecution"]["Status"]
        if estado["State"] == "SUCCEEDED":
            break
        if estado["State"] in ("FAILED", "CANCELLED"):
            raise RuntimeError(estado.get("StateChangeReason", estado["State"]))
        time.sleep(2)
    else:
        raise RuntimeError("Athena no termino en 4 minutos")
    filas = athena.get_query_results(QueryExecutionId=identificador)["ResultSet"]["Rows"]
    return [[dato.get("VarCharValue", "NULL") for dato in fila["Data"]] for fila in filas]


def mostrar(sql):
    filas = intentar(lambda: consultar(sql)) or []
    for fila in filas:
        print("  ".join(f"{valor:>18}" for valor in fila))
    return filas[1:]


titulo(f"Ambiente {AMB}, periodo {PERIODO}, cuenta {boto3.client('sts').get_caller_identity()['Account']}")

titulo("1. Filtro guardado en DynamoDB cnf-mallas")


def filtros_dynamo():
    items = boto3.resource("dynamodb").Table(f"niif-{AMB}-cnf-mallas").query(
        KeyConditionExpression=Key("PK").eq("MALLA#PRIMAS_ARL"))["Items"]
    for item in items:
        for filtro in buscar(item, "where"):
            print(f"{item['SK']}: {filtro}")


intentar(filtros_dynamo)

titulo("2. Filtro que lee la extraccion (S3)")
config = intentar(lambda: leer_json(ASSETS, "primas-arl/config_extraccion_primas_arl.json"))
if config:
    print("periodo_negocio:", config.get("periodo_negocio"))
    print("where:", list(buscar(config, "where")))

titulo("3. Ultima ejecucion (parametros_extraccion.json)")
parametros = intentar(lambda: leer_json(ASSETS, "primas-arl/parametros_extraccion.json"))
if parametros:
    for clave in ("periodo_negocio", "lote_cargue_id", "total_registros_silver_preparada",
                  "lotes_usados_preparacion_silver", "estado_gold_scd", "metricas_gold_scd",
                  "control_periodo_scd"):
        print(f"{clave}: {json.dumps(parametros.get(clave), ensure_ascii=False)}")
    for dataset in parametros.get("datasets_extraidos", []):
        if "par_endosos" in str(dataset.get("tabla_relativa", "")).lower():
            for clave in ("total_registros", "registros_excluidos_por_segmento", "lotes_segmento"):
                print(f"par_endosos {clave}: {dataset.get(clave)}")

titulo("4. Periodo activo del SCD")
print(intentar(lambda: leer_json(GOLD, "niif/_control_scd/scd_primas_arl/periodo_activo.json")))

FILTRO = f"CAST(per_proceso_point AS VARCHAR) = '{PERIODO}'"
CIFRAS = "COUNT(*) AS registros, CAST(SUM(vlr_prima) AS DECIMAL(38,2)) AS prima"

titulo("5. Cifra del correo: activos con per_proceso_point del periodo")
correo = mostrar(f"SELECT {CIFRAS} FROM {TABLA} WHERE {FILTRO} AND act_reg = 1")

titulo("6. Activos de Gold por periodo de expedicion y periodo de proceso Point (20 mayores)")
mostrar(f"SELECT per_expedicion, per_proceso_point, {CIFRAS} FROM {TABLA} "
        "WHERE act_reg = 1 GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 20")

ULTIMA = (f"WITH ultima AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY nid_poliza, nid_endoso "
          f"ORDER BY vrs_reg DESC, act_reg DESC, fec_ini_vig_reg DESC) AS orden FROM {TABLA}) ")

titulo("7. Ultima version de cada endoso procesado en el periodo, activa o inactiva")
completa = mostrar(f"{ULTIMA} SELECT {CIFRAS} FROM ultima WHERE orden = 1 AND {FILTRO}")

titulo("8. Lo mismo, abierto por periodo de expedicion y estado")
mostrar(f"{ULTIMA} SELECT per_expedicion, act_reg, {CIFRAS} FROM ultima "
        f"WHERE orden = 1 AND {FILTRO} GROUP BY 1, 2 ORDER BY 1, 2")

titulo("9. Diferencia")
if correo and completa:
    registros = int(completa[0][0]) - int(correo[0][0])
    montos = [0.0 if fila[0][1] == "NULL" else float(fila[0][1]) for fila in (completa, correo)]
    print(f"Procesados en Point en {PERIODO} que Gold tiene inactivos: {registros} registros, "
          f"{montos[0] - montos[1]:,.2f} de prima")
PY
echo
echo "Salida guardada en $SALIDA"
