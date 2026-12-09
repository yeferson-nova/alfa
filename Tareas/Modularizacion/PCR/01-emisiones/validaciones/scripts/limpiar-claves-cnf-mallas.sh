#!/usr/bin/env bash
# Quita de cnf-mallas (Emisiones) las claves de control que ningun componente lee.
# Uso:
#   bash limpiar-claves-cnf-mallas.sh dev                 respalda y muestra que cambiaria (no escribe)
#   bash limpiar-claves-cnf-mallas.sh dev --aplicar       respalda, escribe y verifica
#   bash limpiar-claves-cnf-mallas.sh dev --revertir DIR  vuelve a escribir los items respaldados en DIR
# Solo DEV. Escribe con condicion sobre fechaActualizacion: si alguien cambio el item despues del respaldo, no lo pisa.
# No toca consulta_sql: verifica que la huella de todas las SQL quede igual.
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

AMBIENTE="${1:-}"
ACCION="${2:-}"
DIR_REVERTIR="${3:-}"
if [[ "$AMBIENTE" != "dev" ]]; then
  echo "Uso: bash limpiar-claves-cnf-mallas.sh dev [--aplicar | --revertir DIR]"
  exit 1
fi

python3 - "$AMBIENTE" "$ACCION" "$DIR_REVERTIR" <<'PY'
import copy, hashlib, json, os, sys
from datetime import datetime, timezone

import boto3
from boto3.dynamodb.types import TypeDeserializer, TypeSerializer

AMBIENTE, ACCION, DIR_REVERTIR = sys.argv[1], sys.argv[2], sys.argv[3]
TABLA = f"niif-{AMBIENTE}-cnf-mallas"
MALLAS = ["MALLA#PCR_VIDA", "MALLA#GENERALES", "MALLA#SATELITES"]
ITEMS = ["CICLO#001", "EXTRACCION"]
CLAVES = {
    "preservar_hints_oracle",
    "proyectar_columnas",
    "universos",
    "query_timeout_segundos",
    "umbral_broadcast_bytes",
    "ajuste_rrc_iva_comision",
}
ORIGEN = "LIMPIEZA_CLAVES_SIN_USO"
ddb = boto3.client("dynamodb")
de, se = TypeDeserializer(), TypeSerializer()


def a_python(item):
    return {k: de.deserialize(v) for k, v in item.items()}


def a_dynamo(item):
    return {k: se.serialize(v) for k, v in item.items()}


def quitar(nodo, ruta, hallazgos):
    if isinstance(nodo, dict):
        for clave in list(nodo):
            if clave in CLAVES:
                hallazgos.append(f"{ruta}/{clave}")
                del nodo[clave]
            else:
                quitar(nodo[clave], f"{ruta}/{clave}", hallazgos)
    elif isinstance(nodo, list):
        for valor in nodo:
            quitar(valor, f"{ruta}[]", hallazgos)


def huellas_sql(nodo, salida=None):
    salida = [] if salida is None else salida
    if isinstance(nodo, dict):
        for clave, valor in nodo.items():
            if clave == "consulta_sql" and isinstance(valor, str):
                salida.append(hashlib.sha256(" ".join(valor.split()).encode()).hexdigest()[:12])
            else:
                huellas_sql(valor, salida)
    elif isinstance(nodo, list):
        for valor in nodo:
            huellas_sql(valor, salida)
    return sorted(salida)


def leer(pk, sk):
    return ddb.get_item(TableName=TABLA, Key={"PK": {"S": pk}, "SK": {"S": sk}}, ConsistentRead=True).get("Item")


if ACCION == "--revertir":
    if not DIR_REVERTIR or not os.path.isdir(DIR_REVERTIR):
        sys.exit("Indica la carpeta del respaldo")
    for nombre in sorted(os.listdir(DIR_REVERTIR)):
        if nombre.endswith(".json"):
            item = json.load(open(os.path.join(DIR_REVERTIR, nombre), encoding="utf-8"))
            ddb.put_item(TableName=TABLA, Item=item)
            print(f"REVERTIDO {item['PK']['S']} {item['SK']['S']}")
    sys.exit(0)

marca = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
respaldo = os.path.expanduser(f"~/respaldo-cnf-mallas-{AMBIENTE}-{marca}")
os.makedirs(respaldo)
aplicar = ACCION == "--aplicar"
print(f"Tabla {TABLA}  modo {'APLICAR' if aplicar else 'REVISION (no escribe)'}  respaldo {respaldo}")
fallas = 0
for pk in MALLAS:
    for sk in ITEMS:
        crudo = leer(pk, sk)
        if not crudo:
            print(f"{pk:<18} {sk:<11} no existe")
            continue
        with open(os.path.join(respaldo, f"{pk.split('#')[1]}_{sk.replace('#', '')}.json"), "w", encoding="utf-8") as f:
            json.dump(crudo, f, ensure_ascii=False)
        item = a_python(crudo)
        nuevo = copy.deepcopy(item)
        hallazgos = []
        quitar(nuevo, "", hallazgos)
        resumen = {}
        for h in hallazgos:
            resumen[h.replace("[]", "")] = resumen.get(h.replace("[]", ""), 0) + 1
        print(f"{pk:<18} {sk:<11} fecha {item.get('fechaActualizacion')}  claves a quitar: {len(hallazgos)}")
        for ruta, n in sorted(resumen.items()):
            print(f"    {n:>3} x {ruta}")
        if not hallazgos or not aplicar:
            continue
        if huellas_sql(item) != huellas_sql(nuevo):
            sys.exit(f"{pk} {sk}: las SQL cambiarian, no se escribe")
        nuevo["fechaActualizacion"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        nuevo["origenActualizacion"] = ORIGEN
        condicion = {"ConditionExpression": "fechaActualizacion = :f", "ExpressionAttributeValues": {":f": crudo["fechaActualizacion"]}} if "fechaActualizacion" in crudo else {}
        try:
            ddb.put_item(TableName=TABLA, Item=a_dynamo(nuevo), **condicion)
        except ddb.exceptions.ConditionalCheckFailedException:
            print("    NO ESCRITO: el item cambio despues del respaldo")
            fallas += 1
            continue
        verificado = a_python(leer(pk, sk))
        quedan = []
        quitar(copy.deepcopy(verificado), "", quedan)
        estado = "OK" if not quedan and huellas_sql(verificado) == huellas_sql(item) else "REVISAR"
        print(f"    ESCRITO y verificado: {estado} (claves restantes {len(quedan)}, SQL iguales {huellas_sql(verificado) == huellas_sql(item)})")
print(f"Respaldo en {respaldo}. Para revertir: bash limpiar-claves-cnf-mallas.sh dev --revertir {respaldo}")
sys.exit(1 if fallas else 0)
PY
