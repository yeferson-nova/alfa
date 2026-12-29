#!/usr/bin/env bash
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

EJECUCION="${1:-arl-202605-auto-20261229T010012Z-c66b3306}"
AMB="${AMB:-prd}"
SALIDA="$HOME/logs-arl-${AMB}-${EJECUCION}"
mkdir -p "$SALIDA"

python3 - "$EJECUCION" "$AMB" "$SALIDA" <<'EOF'
import json, re, sys, os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import boto3

ejecucion, amb, salida = sys.argv[1:4]
bogota = ZoneInfo("America/Bogota")
sts = boto3.client("sts")
sfn = boto3.client("stepfunctions")
glue = boto3.client("glue")
logs = boto3.client("logs")
s3 = boto3.client("s3")
resumen = []

def anotar(texto=""):
    print(texto)
    resumen.append(texto)

def hora(valor):
    if isinstance(valor, (int, float)):
        valor = datetime.fromtimestamp(valor / 1000, tz=ZoneInfo("UTC"))
    return valor.astimezone(bogota).strftime("%Y-%m-%d %H:%M:%S") + " Bogotá"

def guardar(nombre, datos):
    with open(os.path.join(salida, nombre), "w", encoding="utf-8") as f:
        if isinstance(datos, str):
            f.write(datos)
        else:
            json.dump(datos, f, ensure_ascii=False, indent=2, default=str)

def bajar_logs(grupo, prefijo, nombre, inicio=None, fin=None, patron=None):
    argumentos = {"logGroupName": grupo}
    if prefijo:
        argumentos["logStreamNamePrefix"] = prefijo
    if inicio:
        argumentos["startTime"] = inicio
    if fin:
        argumentos["endTime"] = fin
    if patron:
        argumentos["filterPattern"] = patron
    lineas = []
    try:
        for pagina in logs.get_paginator("filter_log_events").paginate(**argumentos):
            for e in pagina.get("events", []):
                lineas.append(f"{hora(e['timestamp'])} | {e['logStreamName']} | {e['message'].rstrip()}")
    except logs.exceptions.ResourceNotFoundException:
        anotar(f"   {grupo}: no existe")
        return []
    guardar(nombre, "\n".join(lineas) + "\n")
    anotar(f"   {grupo} ({prefijo or 'ventana de la ejecución'}): {len(lineas)} líneas -> {nombre}")
    return lineas

cuenta = sts.get_caller_identity()["Account"]
maquina = f"arn:aws:states:us-east-1:{cuenta}:stateMachine:niif-{amb}-primas-arl"
arn = f"arn:aws:states:us-east-1:{cuenta}:execution:niif-{amb}-primas-arl:{ejecucion}"
anotar(f"Cuenta {cuenta} | ejecución {ejecucion}")

detalle = sfn.describe_execution(executionArn=arn)
guardar("01-ejecucion.json", detalle)
inicio_ms = int(detalle["startDate"].timestamp() * 1000) - 60000
fin_ms = int((detalle.get("stopDate") or datetime.now(tz=ZoneInfo("UTC"))).timestamp() * 1000) + 300000
anotar(f"Estado: {detalle['status']} | inicio {hora(detalle['startDate'])} | fin {hora(detalle['stopDate']) if detalle.get('stopDate') else 'sigue en curso'}")

eventos = []
for pagina in sfn.get_paginator("get_execution_history").paginate(executionArn=arn, includeExecutionData=True):
    eventos.extend(pagina["events"])
guardar("02-historial-step-function.json", eventos)

anotar("")
anotar("== Pasos de la Step Function (en orden)")
nombres = {}
for e in eventos:
    if e["type"].endswith("StateEntered"):
        nombres[e["id"]] = e["stateEnteredEventDetails"]["name"]
        anotar(f"   {hora(e['timestamp'])}  entra  {e['stateEnteredEventDetails']['name']}")

def paso_de(evento):
    actual = evento.get("previousEventId")
    indice = {x["id"]: x for x in eventos}
    while actual:
        if actual in nombres:
            return nombres[actual]
        actual = indice.get(actual, {}).get("previousEventId")
    return "?"

anotar("")
anotar("== Fallos registrados")
corridas_glue = {}
lambdas = set()
for e in eventos:
    t = e["type"]
    clave = next((k for k in e if k.endswith("EventDetails")), None)
    d = e.get(clave, {}) if clave else {}
    if t in ("TaskScheduled",):
        if d.get("resourceType") == "lambda":
            try:
                lambdas.add(json.loads(d["parameters"]).get("FunctionName", "").split(":")[-1].split(":")[0])
            except Exception:
                pass
    if t in ("TaskSucceeded", "TaskFailed", "TaskSubmitted"):
        texto = d.get("output") or d.get("cause") or ""
        for m in re.finditer(r'"Id"\s*:\s*"(jr_[0-9a-f]+)"', texto.replace('\\"', '"')):
            nombre_job = re.search(r'"JobName"\s*:\s*"([^"]+)"', texto.replace('\\"', '"'))
            corridas_glue[m.group(1)] = nombre_job.group(1) if nombre_job else "?"
    if "Failed" in t or "TimedOut" in t or "Aborted" in t:
        causa = d.get("cause", "")
        try:
            causa_json = json.loads(causa)
            mensaje = causa_json.get("ErrorMessage") or causa_json.get("errorMessage") or causa
        except Exception:
            mensaje = causa
        anotar(f"   {hora(e['timestamp'])} | {t} | paso {paso_de(e)} | {d.get('error', '')}")
        anotar(f"      {mensaje}")

anotar("")
anotar(f"== Jobs de Glue de la ejecución ({len(corridas_glue)})")
for id_run, job in corridas_glue.items():
    if job == "?":
        continue
    run = glue.get_job_run(JobName=job, RunId=id_run, PredecessorsIncluded=False)["JobRun"]
    guardar(f"glue-{job}-{id_run[:12]}-detalle.json", run)
    anotar(f" - {job} {id_run} | {run['JobRunState']} | {hora(run['StartedOn'])} | {run.get('ExecutionTime', 0)} s")
    if run.get("ErrorMessage"):
        anotar(f"   Error: {run['ErrorMessage']}")
    if run["JobRunState"] in ("FAILED", "ERROR", "TIMEOUT", "STOPPED"):
        base = f"glue-{job}-{id_run[:12]}"
        bajar_logs("/aws-glue/jobs/output", id_run, f"{base}-output.log")
        error = bajar_logs("/aws-glue/jobs/error", id_run, f"{base}-error.log")
        bajar_logs("/aws-glue/jobs/logs-v2", id_run, f"{base}-logs-v2.log")
        trazas = [l for l in error if re.search(r"Traceback|Error|Exception|ValueError|exclusi|respaldo|llaves", l)]
        guardar(f"{base}-error-filtrado.log", "\n".join(trazas) + "\n")
        anotar(f"   Líneas de error filtradas: {len(trazas)} -> {base}-error-filtrado.log")

anotar("")
anotar(f"== Lambdas de la ejecución ({len(lambdas)})")
for fn in sorted(x for x in lambdas if x):
    bajar_logs(f"/aws/lambda/{fn}", None, f"lambda-{fn}.log", inicio_ms, fin_ms, f'"{ejecucion}"')
    bajar_logs(f"/aws/lambda/{fn}", None, f"lambda-{fn}-errores.log", inicio_ms, fin_ms, "?ERROR ?Error ?Traceback ?Exception")

anotar("")
anotar("== Tabla general/acu_personas_juridicas en S3 (solo lectura)")
config = json.loads(s3.get_object(Bucket=f"niif-{amb}-assets", Key="primas-arl/config_extraccion_primas_arl.json")["Body"].read())
guardar("config_extraccion_primas_arl.json", config)
rutas = {k: v.replace("{env}", amb) for k, v in config["rutas"].items()}
tabla = next(t for c in config["ciclos"] for g in c["segmentos"] for t in g["tablas"] if t["tabla_relativa"] == "general/acu_personas_juridicas")
segmento = tabla["segmentacion_horizontal"]["segmento_id"]
anotar(f"   periodo del JSON: {config.get('periodo_negocio')} | segmento: {segmento}")

def listar(uri, nombre):
    bucket, _, prefijo = uri.replace("s3://", "").partition("/")
    carpetas, archivos = {}, 0
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefijo):
        for o in pagina.get("Contents", []):
            resto = o["Key"][len(prefijo):]
            partes = resto.split("/")
            grupo = "/".join(p for p in partes[:-1] if p.startswith(("caso_uso=", "lote_cargue_id=")))[:120] or "(raíz)"
            dia = hora(o["LastModified"])[:10]
            llave = (grupo, dia)
            carpetas[llave] = carpetas.get(llave, 0) + 1
            archivos += 1
    anotar(f"   {nombre}: {uri} ({archivos} archivos)")
    for (grupo, dia), n in sorted(carpetas.items()):
        anotar(f"      {grupo} | {dia} | {n} archivos")

listar(f"{rutas['ruta_segmentos_base'].rstrip('/')}/{segmento}/llaves/", "Llaves del segmento")
listar(f"{rutas['s3_bronze_base'].rstrip('/')}/general/acu_personas_juridicas/", "Bronce")
listar(f"{rutas['s3_silver_base'].rstrip('/')}/general/acu_personas_juridicas/", "Silver")

guardar("00-RESUMEN.txt", "\n".join(resumen) + "\n")
EOF

tar -czf "$SALIDA.tar.gz" -C "$HOME" "$(basename "$SALIDA")"
echo
echo "Listo: $SALIDA.tar.gz (Actions > Download file en CloudShell)"
