#!/usr/bin/env bash
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

AMBIENTE="${1:-dev}"
SALIDA="verificar-malla-${AMBIENTE}-$(date -u +%Y%m%d-%H%M%S).txt"

python3 - "$AMBIENTE" <<'PY' 2>&1 | tee "$SALIDA"
import json
import re
import sys
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

ambiente = sys.argv[1]
maquina = f"niif-{ambiente}-emisiones"
job = f"niif-{ambiente}-extraccion-estandar-emisiones"
lambda_config = f"niif-{ambiente}-configuration-general"
tabla_cnf = f"niif-{ambiente}-cnf-mallas"
tabla_prg = f"niif-{ambiente}-prg-programaciones"
zip_esperado = f"s3://niif-{ambiente}-assets/glue-resources/pcr-emisiones/modulos.zip"
tareas_glue_esperadas = 14
fases_esperadas = [4, 5, 6, 7, 8, 9]
version_esperada = "EMISIONES_EXTRACCION_V1"
casos = {"pcr_vida": "MALLA#PCR_VIDA", "generales": "MALLA#GENERALES", "satelites": "MALLA#SATELITES"}

sts = boto3.client("sts")
sfn = boto3.client("stepfunctions")
glue = boto3.client("glue")
lam = boto3.client("lambda")
s3 = boto3.client("s3")
ddb = boto3.resource("dynamodb")

bloqueos = []
avisos = []


def titulo(texto):
    print(f"\n== {texto}")


def s3_partes(uri):
    sin = uri.replace("s3://", "", 1)
    bucket, _, key = sin.partition("/")
    return bucket, key


def objeto_s3(uri):
    bucket, key = s3_partes(uri)
    try:
        r = s3.head_object(Bucket=bucket, Key=key)
        return f"existe | {r['ContentLength']} bytes | {r['LastModified'].isoformat()}"
    except ClientError as exc:
        return f"NO EXISTE ({exc.response['Error']['Code']})"


def a_nativo(valor):
    if isinstance(valor, Decimal):
        return int(valor) if valor == int(valor) else float(valor)
    if isinstance(valor, dict):
        return {k: a_nativo(v) for k, v in valor.items()}
    if isinstance(valor, list):
        return [a_nativo(v) for v in valor]
    return valor


region = boto3.session.Session().region_name
cuenta = sts.get_caller_identity()["Account"]
print(f"ambiente: {ambiente} | region: {region}")
if region != "us-east-1":
    bloqueos.append(f"region {region}: debe ser us-east-1")

titulo(f"1. Step Function {maquina}")
arn_maquina = f"arn:aws:states:{region}:{cuenta}:stateMachine:{maquina}"
try:
    d = sfn.describe_state_machine(stateMachineArn=arn_maquina)
    definicion = json.loads(d["definition"])
    def todos_los_estados(estados_nivel):
        for nombre, estado in estados_nivel.items():
            yield nombre, estado
            for rama in estado.get("Branches", []):
                yield from todos_los_estados(rama.get("States", {}))
            for clave in ("Iterator", "ItemProcessor"):
                if clave in estado:
                    yield from todos_los_estados(estado[clave].get("States", {}))

    estados = dict(todos_los_estados(definicion.get("States", {})))
    glue_tareas = {n: e for n, e in estados.items() if e.get("Resource", "").startswith("arn:aws:states:::glue:startJobRun")}
    con_id = sorted(n for n, e in glue_tareas.items() if e.get("Parameters", {}).get("Arguments", {}).get("--EJECUCION_ID.$") == "$$.Execution.Name")
    sin_id = sorted(set(glue_tareas) - set(con_id))
    print(f"creada/actualizada: {d.get('creationDate')} | estados: {len(estados)} | tareas Glue: {len(glue_tareas)} | con --EJECUCION_ID: {len(con_id)}")
    if sin_id:
        print(f"sin --EJECUCION_ID: {sin_id}")
    if len(con_id) != tareas_glue_esperadas or sin_id:
        bloqueos.append(f"Step Function: {len(con_id)} de {tareas_glue_esperadas} tareas Glue con --EJECUCION_ID")
    else:
        print("PASS definicion con el ID en las 14 tareas Glue")
except ClientError as exc:
    bloqueos.append(f"Step Function no legible: {exc.response['Error']['Code']}")
    print(f"ERROR {exc.response['Error']['Code']}")

titulo(f"2. Job {job}")
try:
    j = glue.get_job(JobName=job)["Job"]
    argumentos = j.get("DefaultArguments", {})
    extra = argumentos.get("--extra-py-files")
    script = j["Command"]["ScriptLocation"]
    print(f"script: {script} | {objeto_s3(script)}")
    print(f"--extra-py-files: {extra}")
    print(f"trabajadores: {j.get('WorkerType')} x {j.get('NumberOfWorkers')} | glue {j.get('GlueVersion')} | timeout {j.get('Timeout')} min")
    if not extra:
        bloqueos.append("job sin --extra-py-files: fallara con ModuleNotFoundError")
    else:
        rutas = [r.strip() for r in extra.split(",")]
        if zip_esperado not in rutas:
            bloqueos.append(f"--extra-py-files no incluye {zip_esperado}")
        for ruta in rutas:
            estado = objeto_s3(ruta)
            print(f"  {ruta}: {estado}")
            if estado.startswith("NO EXISTE"):
                bloqueos.append(f"no existe {ruta}")
        if zip_esperado in rutas:
            print("PASS job con el paquete de modulos")
except ClientError as exc:
    bloqueos.append(f"job no legible: {exc.response['Error']['Code']}")

titulo(f"3. Lambda {lambda_config}")
try:
    f = lam.get_function_configuration(FunctionName=lambda_config)
    print(f"ultima modificacion: {f['LastModified']} | sha256 codigo: {f['CodeSha256'][:16]} | runtime {f.get('Runtime')}")
except ClientError as exc:
    bloqueos.append(f"lambda no legible: {exc.response['Error']['Code']}")

titulo(f"4. Programacion PROGRAMACION#EMISIONES ({tabla_prg})")
prg = a_nativo(ddb.Table(tabla_prg).get_item(Key={"PK": "PROGRAMACION#EMISIONES", "SK": "METADATA"}, ConsistentRead=True).get("Item") or {})
if not prg:
    bloqueos.append("no existe PROGRAMACION#EMISIONES/METADATA")
else:
    activos = prg.get("casosActivos") or {}
    filtros = prg.get("filtros") or {}
    print(f"activo: {prg.get('activo')} | periodo: {prg.get('periodoNegocio')} | modo: {prg.get('modoEjecucion')}")
    print(f"casos activos: {activos}")
    print(f"productos por caso: { {c: len((filtros.get(c) or {}).get('productos') or []) for c in casos} }")
    print(f"idEjecucion fijo: {'SI' if prg.get('idEjecucion') else 'no'} | loteCargueId fijo: {'SI' if prg.get('loteCargueId') is not None else 'no'}")
    print(f"campos: {sorted(prg.keys())}")
    if prg.get("activo") is False:
        bloqueos.append("PROGRAMACION#EMISIONES inactiva")
    if prg.get("loteCargueId") is not None:
        avisos.append("loteCargueId fijo en el PRG: la extraccion puede reanudar desde checkpoints viejos en vez de leer Oracle")
    if not any(v is True for v in activos.values()):
        bloqueos.append("ningun caso activo en el PRG")

titulo(f"5. cnf-mallas ({tabla_cnf})")
cnf = ddb.Table(tabla_cnf)
for caso, pk in casos.items():
    for sk in ("EXTRACCION", "CICLO#001"):
        item = a_nativo(cnf.get_item(Key={"PK": pk, "SK": sk}, ConsistentRead=True).get("Item") or {})
        if not item:
            bloqueos.append(f"no existe {pk}/{sk}")
            print(f"{pk}/{sk}: NO EXISTE")
            continue
        version = item.get("versionModelo")
        linea = f"{pk}/{sk}: versionModelo={version} | actualizado={item.get('fechaActualizacion')} | origen={item.get('origenActualizacion')}"
        if sk == "CICLO#001":
            fases = sorted({int(t.get("fase")) for c in item.get("ciclos", []) for s in c.get("segmentos", []) for t in s.get("tablas", [])})
            nucleo = [t.get("tabla") for f in (item.get("nucleoComun") or {}).get("fases", []) for t in f.get("tablas", [])]
            linea += f" | fases rama={fases} | tablas nucleo={len(nucleo)}"
            if fases != fases_esperadas:
                bloqueos.append(f"{pk}/{sk}: fases {fases}; la configuradora exige {fases_esperadas}")
        if version != version_esperada:
            bloqueos.append(f"{pk}/{sk}: versionModelo {version}; la configuradora exige {version_esperada}")
        print(linea)

titulo(f"6. Ultimas ejecuciones de {maquina}")
try:
    for e in sfn.list_executions(stateMachineArn=arn_maquina, maxResults=5)["executions"]:
        print(f"{e['name']} | {e['status']} | {e['startDate'].isoformat()} | {e.get('stopDate').isoformat() if e.get('stopDate') else '-'}")
except ClientError as exc:
    print(f"ERROR {exc.response['Error']['Code']}")

titulo(f"7. Ultimas ejecuciones del job {job}")
try:
    for r in glue.get_job_runs(JobName=job, MaxResults=3)["JobRuns"]:
        args = r.get("Arguments", {})
        error = (r.get("ErrorMessage") or "")[:160]
        print(f"{r['Id'][:14]}... | {r['JobRunState']} | {r['StartedOn'].isoformat()} | {round(r.get('ExecutionTime', 0) / 60, 1)} min | --EJECUCION_ID: {args.get('--EJECUCION_ID', '-')} | {error}")
except ClientError as exc:
    print(f"ERROR {exc.response['Error']['Code']}")

titulo("VEREDICTO")
for a in avisos:
    print(f"AVISO: {a}")
if bloqueos:
    for b in bloqueos:
        print(f"BLOQUEO: {b}")
    print("NO LISTO para lanzar la malla")
else:
    print("LISTO para lanzar la malla")
PY

echo "Salida: $SALIDA"
