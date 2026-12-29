#!/usr/bin/env bash
set -uo pipefail

export AWS_PAGER="" AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

uso() {
  cat <<'TXT'
Uso (hora de Bogota en todas las fechas):
  bash operar-emisiones-cedidas.sh <dev|qa|prd> validar [desde AAAA-MM-DDTHH:MM]
      Solo lectura. Revisa la ultima ejecucion de Emisiones y Cedidas y junta todo en un zip.
  bash operar-emisiones-cedidas.sh <dev|qa|prd> logemisiones
      Solo lectura. Baja todo el log de la ultima ejecucion de Emisiones y lo deja en un zip. No programa nada.
  bash operar-emisiones-cedidas.sh <dev|qa|prd> logcedidas [desde AAAA-MM-DDTHH:MM]
      Solo lectura. Baja historia, fallos y log de cada job de Cedidas y de sus Step Functions hijas, en un zip.
  bash operar-emisiones-cedidas.sh <dev|qa|prd> reprogramar <EMISIONES|PRIMAS_CEDIDAS> <AAAA-MM-DDTHH:MM> [simular|aplicar] [periodo]
      Escribe PROGRAMACION#<malla> para que el manager cree un horario nuevo. Por defecto simula.
  bash operar-emisiones-cedidas.sh <dev|qa|prd> vigilante <estado|N|apagado> [simular|aplicar]
      estado: muestra el vigilante de las 3 filas EXTRACCION de Emisiones en cnf-mallas (solo lectura).
      N: revisiones_sin_avance = N (cada revision dura segundos_entre_revisiones; por defecto 60 s).
      apagado: habilitado = false. Por defecto simula.
  bash operar-emisiones-cedidas.sh <dev|qa|prd> vigilante cedidas <estado|N|apagado> [simular|aplicar]
      Lo mismo sobre MALLA#PRIMAS_CEDIDAS/EXTRACCION (config.control_extraccion.vigilante_actividad).
      N: habilitado = true y revisiones_sin_avance = N. apagado: habilitado = false. Por defecto simula.
  bash operar-emisiones-cedidas.sh <dev|qa|prd> vigilante permiso
      Solo lectura en Oracle. Sesion de Glue con el rol, la red y la conexion de Cedidas: prueba con el usuario del secreto
      la consulta del vigilante (V$SESSION, V$SQL, V$SESSION_LONGOPS) y borra la sesion. Costo: G.1X x2 unos minutos.
  bash operar-emisiones-cedidas.sh <dev|qa|prd> revertir <archivo de respaldo .json>
      Vuelve a escribir el item del respaldo tal cual estaba. Pide escribir SI.
TXT
  exit 1
}

[ $# -ge 2 ] || uso
AMBIENTE=$1
ACCION=$2
shift 2
case "$AMBIENTE" in dev|qa|prd) ;; *) uso ;; esac
MARCA=$(date -u +%Y%m%dT%H%M%SZ)
CUENTA=$(aws sts get-caller-identity --query Account --output text 2>/dev/null)
[[ "$CUENTA" =~ ^[0-9]{12}$ ]] || { echo "No se pudo leer la cuenta (credenciales de CloudShell): recargar la consola"; exit 1; }
MASCARA="s/(^|[^0-9])${CUENTA}([^0-9]|$)/\\1************\\2/g"

ejecuciones_y_jobs() {
  local E=$1 S=$2 D=$3 desde=$4 filtro=$5
  {
    echo "== 2b. Ejecuciones de Emisiones y Cedidas desde $desde: pasos, fallos y log completo de cada job"
    python3 - "$E" "$S" "$D" "$filtro" <<'EOF'
import json, re, sys
from datetime import datetime, timezone
import boto3
E, desde_ms, D, filtro = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
sfn, glue, logs = boto3.client("stepfunctions"), boto3.client("glue"), boto3.client("logs")
desde = datetime.fromtimestamp(desde_ms / 1000, timezone.utc)
MALLAS = {k: v for k, v in {"emisiones": "EMISIONES", "primas-cedidas": "PRIMAS_CEDIDAS"}.items() if not filtro or k == filtro}

def bajar_stream(archivo, grupo, stream):
    n, token = 0, None
    while True:
        pedido = dict(logGroupName=grupo, logStreamName=stream, startFromHead=True, limit=10000)
        if token:
            pedido["nextToken"] = token
        r = logs.get_log_events(**pedido)
        for e in r["events"]:
            archivo.write(f"{grupo.split('/')[-1]} {e['timestamp']}\t{e['message'].rstrip()}\n")
        n += len(r["events"])
        if r["nextForwardToken"] == token:
            return n
        token = r["nextForwardToken"]

def streams(grupo, prefijo):
    try:
        return [s["logStreamName"] for p in logs.get_paginator("describe_log_streams").paginate(logGroupName=grupo, logStreamNamePrefix=prefijo) for s in p["logStreams"]]
    except logs.exceptions.ResourceNotFoundException:
        return []

def procesar(x, corto, malla, vistos):
    if x["executionArn"] in vistos:
        return
    vistos.add(x["executionArn"])
    print(f"\n-- ejecucion {x['name']} | {x['status']} | inicio {x['startDate']:%Y-%m-%d %H:%M:%S} UTC | fin {x.get('stopDate') or '-'}")
    detalle = sfn.describe_execution(executionArn=x["executionArn"])
    historia = [e for p in sfn.get_paginator("get_execution_history").paginate(executionArn=x["executionArn"]) for e in p["events"]]
    with open(f"{D}/logs/{corto}-{x['name']}-historia.json", "w", encoding="utf-8") as f:
        json.dump({"ejecucion": detalle, "historia": historia}, f, default=str, indent=1)
    if detalle.get("error") or detalle.get("cause"):
        print(f"   error: {detalle.get('error')} | causa: {str(detalle.get('cause'))[:3000]}")
    for e in historia:
        tipo = e["type"]
        if tipo.endswith("StateEntered"):
            print(f"   {e['timestamp']:%H:%M:%S} entra  {e['stateEnteredEventDetails']['name']}")
        elif tipo.endswith("Failed") or tipo.endswith("TimedOut") or tipo.endswith("Aborted"):
            det = next((v for k, v in e.items() if k.endswith("EventDetails")), {}) or {}
            print(f"   {e['timestamp']:%H:%M:%S} {tipo} | {det.get('error')} | {str(det.get('cause'))[:2500]}")
    texto = json.dumps(historia, default=str)
    ids = set(re.findall(r"jr_[0-9a-f]{64}", texto))
    jobs = set()
    for e in historia:
        par = (e.get("taskScheduledEventDetails") or {}).get("parameters")
        if par:
            jobs.update(re.findall(r'"JobName"\s*:\s*"([^"]+)"', par))
    print(f"   jobs lanzados: {', '.join(sorted(jobs)) or '-'} | runs: {len(ids)}")
    for job in sorted(jobs):
        runs = [r for p in glue.get_paginator("get_job_runs").paginate(JobName=job, PaginationConfig={"MaxItems": 50}) for r in p["JobRuns"] if r["Id"] in ids]
        for r in runs:
            run = r["Id"]
            print(f"   ---- {job} {run[:16]} | {r['JobRunState']} | {r.get('StartedOn')} | {r.get('ExecutionTime')} s | {r.get('WorkerType')} x{r.get('NumberOfWorkers')} | DPUSeconds {r.get('DPUSeconds')}")
            if r.get("ErrorMessage"):
                print(f"        error: {r['ErrorMessage'][:3000]}")
            with open(f"{D}/logs/{corto}-{job}-{run[:16]}-run.json", "w", encoding="utf-8") as f:
                json.dump(r, f, default=str, indent=1)
            destino = f"{D}/logs/{corto}-{job}-{run[:16]}.txt"
            total = 0
            with open(destino, "w", encoding="utf-8") as archivo:
                for grupo, prefijo in (("/aws-glue/jobs/output", f"eventos/{malla}/{job}/{run}"), ("/aws-glue/jobs/output", run), ("/aws-glue/jobs/error", run), ("/aws-glue/jobs/logs-v2", run)):
                    for s in streams(grupo, prefijo):
                        total += bajar_stream(archivo, grupo, s)
            print(f"        log: {total} lineas en {destino.split('/')[-1]}", flush=True)
            eventos, errores = {}, []
            with open(destino, encoding="utf-8") as archivo:
                for linea in archivo:
                    m = re.search(r'"evento": ?"([A-Z_]+)"', linea)
                    if m:
                        eventos[m.group(1)] = eventos.get(m.group(1), 0) + 1
                        if re.search(r'ERROR|ADVERTENCIA|CANCELADA|REINTENTO|AGOTADOS|SIN_SESION|NO_UBICADA', m.group(1)):
                            errores.append(linea[:900].rstrip())
                    elif re.search(r'ORA-[0-9]+|Traceback|Caused by|AccessDenied|EntityNotFound|cancelled', linea) and len(errores) < 80:
                        errores.append(linea[:700].rstrip())
            if eventos:
                print("        eventos: " + ", ".join(f"{k} {v}" for k, v in sorted(eventos.items(), key=lambda i: -i[1])))
            for linea in errores[:60]:
                print(f"        ! {linea}")
    propia = x["executionArn"].split(":execution:")[1].split(":")[0]
    for hija in sorted(set(re.findall(r"arn:aws:states:[a-z0-9-]+:[0-9]{12}:execution:[A-Za-z0-9_.-]+:[A-Za-z0-9_.-]+", texto))):
        if hija.split(":execution:")[1].split(":")[0] != propia and hija not in vistos:
            print(f"\n   >> ejecucion hija de {x['name']}")
            procesar(sfn.describe_execution(executionArn=hija), corto, malla, vistos)

for corto, malla in MALLAS.items():
    nombre = f"niif-{E}-{corto}"
    arns = [m["stateMachineArn"] for p in sfn.get_paginator("list_state_machines").paginate() for m in p["stateMachines"] if m["name"] == nombre]
    print(f"\n######## {nombre}")
    if not arns:
        print("  FALTA  no existe la Step Function")
        continue
    ejecuciones = []
    for p in sfn.get_paginator("list_executions").paginate(stateMachineArn=arns[0]):
        for x in p["executions"]:
            if x["startDate"] >= desde:
                ejecuciones.append(x)
        if p["executions"] and p["executions"][-1]["startDate"] < desde:
            break
    if not ejecuciones:
        print(f"  SIN EJECUCIONES desde {desde:%Y-%m-%dT%H:%M}Z")
    for x in reversed(ejecuciones):
        procesar(x, corto, malla, set())
EOF
  } 2>&1 | sed -E "$MASCARA" | tee "$D/02b-ejecuciones-y-jobs.txt"
}

validar() {
  local desde=${1:-2026-12-23T18:00}
  local E=$AMBIENTE
  local D=~/val-$E-$MARCA
  mkdir -p "$D/dynamo" "$D/s3" "$D/logs"
  local S
  S=$(date -d "${desde}:00-05:00" +%s000)
  echo "Validacion de solo lectura | ambiente $E | desde $desde (Bogota) | carpeta $D"

  {
    echo "== 0. Identidad"
    aws sts get-caller-identity --query Arn --output text | awk -F/ '{print "rol " $(NF-1)}'
  } 2>&1 | sed -E "$MASCARA" | tee "$D/00-identidad.txt"

  {
    echo "== 1. Causa de la ultima ejecucion de Emisiones"
    J=niif-$E-extraccion-estandar-emisiones
    aws glue get-job-runs --job-name $J --max-results 5 --query 'JobRuns[].[Id,JobRunState,StartedOn,CompletedOn,ExecutionTime,Attempt,WorkerType,NumberOfWorkers,DPUSeconds]' --output text
    echo "-- mensaje de error"
    aws glue get-job-runs --job-name $J --max-results 3 --query 'JobRuns[].[Id,ErrorMessage]' --output text | cut -c1-3000
    echo "-- argumentos de la ultima ejecucion"
    aws glue get-job-runs --job-name $J --max-results 1 --query 'JobRuns[0].Arguments' --output json | cut -c1-3000
    ARN=$(aws stepfunctions list-state-machines --query "stateMachines[?name=='niif-$E-emisiones'].stateMachineArn" --output text)
    echo "-- ultimas ejecuciones de niif-$E-emisiones"
    aws stepfunctions list-executions --state-machine-arn "$ARN" --max-results 5 --query 'executions[].[name,status,startDate,stopDate]' --output text
    EX=$(aws stepfunctions list-executions --state-machine-arn "$ARN" --max-results 1 --query 'executions[0].executionArn' --output text)
    echo "-- historia de la ultima ejecucion"
    aws stepfunctions get-execution-history --execution-arn "$EX" --query 'events[].[timestamp,type,stateEnteredEventDetails.name,taskFailedEventDetails.error,taskFailedEventDetails.cause]' --output text | cut -c1-4000
    aws stepfunctions get-execution-history --execution-arn "$EX" --output json > "$D/logs/step-function-emisiones-historia.json"
    aws stepfunctions describe-execution --execution-arn "$EX" --output json > "$D/logs/step-function-emisiones-ejecucion.json"
    aws glue get-job-runs --job-name $J --max-results 5 --output json > "$D/logs/extraccion-emisiones-job-runs.json"
    GL=$(aws stepfunctions describe-state-machine --state-machine-arn "$ARN" --query 'loggingConfiguration.destinations[0].cloudWatchLogsLogGroup.logGroupArn' --output text | sed -E 's/^arn:aws:logs:[^:]+:[^:]+:log-group://; s/:\*$//')
    if [ -n "$GL" ] && [ "$GL" != "None" ]; then
      INI=$(aws stepfunctions describe-execution --execution-arn "$EX" --query 'startDate' --output text)
      aws logs filter-log-events --log-group-name "$GL" --start-time "$(date -d "$INI" +%s000)" --query 'events[].[timestamp,message]' --output text > "$D/logs/step-function-emisiones-cloudwatch.txt" 2>&1
      echo "-- log de la Step Function ($GL): $(wc -l < "$D/logs/step-function-emisiones-cloudwatch.txt") lineas"
    fi
  } 2>&1 | sed -E "$MASCARA" | tee "$D/01-causa-emisiones.txt"

  {
    echo "== 2. Observabilidad de la extraccion de Emisiones (Oracle, reintentos, vigilante, V\$, sesiones, errores)"
    J=niif-$E-extraccion-estandar-emisiones
    R=$(aws glue get-job-runs --job-name $J --max-results 1 --query 'JobRuns[0].Id' --output text)
    F=$D/logs/extraccion-emisiones-$R.txt
    python3 - "$R" "$F" "$J" <<'EOF'
import sys
import boto3
run, destino, job = sys.argv[1], sys.argv[2], sys.argv[3]
logs = boto3.client("logs")
prefijos = {"/aws-glue/jobs/output": [f"eventos/EMISIONES/{job}/{run}", run], "/aws-glue/jobs/logs-v2": [run], "/aws-glue/jobs/error": [run]}
with open(destino, "w", encoding="utf-8") as archivo:
    for grupo, lista in prefijos.items():
        try:
            streams = [s["logStreamName"] for prefijo in lista for p in logs.get_paginator("describe_log_streams").paginate(logGroupName=grupo, logStreamNamePrefix=prefijo) for s in p["logStreams"]]
        except logs.exceptions.ResourceNotFoundException:
            continue
        print(f"{grupo}: {len(streams)} streams", file=sys.stderr, flush=True)
        for stream in streams:
            n, token = 0, None
            while True:
                pedido = dict(logGroupName=grupo, logStreamName=stream, startFromHead=True, limit=10000)
                if token:
                    pedido["nextToken"] = token
                respuesta = logs.get_log_events(**pedido)
                for evento in respuesta["events"]:
                    archivo.write(f"{grupo.split('/')[-1]} {evento['timestamp']}\t{evento['message'].rstrip()}\n")
                n += len(respuesta["events"])
                if respuesta["nextForwardToken"] == token:
                    break
                token = respuesta["nextForwardToken"]
            print(f"  {stream}: {n} lineas", file=sys.stderr, flush=True)
EOF
    echo "run $R | lineas de log: $(wc -l < "$F")"
    echo "-- eventos por nombre"
    grep -oE '"evento": ?"[A-Z_]+"' "$F" | sort | uniq -c | sort -rn
    echo "-- tablas canceladas por el vigilante"
    grep 'TABLA_CANCELADA_POR_VIGILANTE' "$F" | cut -c1-900 | head -20
    echo "-- Oracle, reintentos, vigilante, sesiones y concurrencia"
    grep -E 'CONEXION_ORACLE|REINTENTO|AGOTADOS|RECUPERADA|SESION|VIGILAN|SIN_VIGILANCIA|CONCURRENCIA|EJECUCION_ID_RESUELTO|CASO_EXTRACCION_OK|EMISIONES_EXTRACCION_OK' "$F" | cut -c1-900 | head -150
    echo "-- tablas terminadas por caso"
    grep '"TABLA_FIN"' "$F" | grep -oE '"caso(_uso)?": ?"[a-z_]+"' | sort | uniq -c
    echo "-- ultimos 25 eventos"
    grep '"evento"' "$F" | sort -k2,2n | tail -25 | cut -c1-600
    echo "-- errores de Oracle, Spark y Python"
    grep -nE 'ORA-[0-9]+|Exception|Traceback|Caused by|cancelled|AccessDenied' "$F" | cut -c1-700 | head -60
  } 2>&1 | sed -E "$MASCARA" | tee "$D/02-observabilidad-extraccion.txt"

  ejecuciones_y_jobs "$E" "$S" "$D" "$desde" ""

  {
    echo "== 3. Configuradora y programador desde $desde"
    for F in niif-$E-configuration-general niif-$E-manager-configuration; do
      echo "-- $F"
      aws lambda get-function-configuration --function-name $F --query '[LastModified,CodeSha256,Runtime,Timeout]' --output text
      aws logs filter-log-events --log-group-name /aws/lambda/$F --start-time "$S" --query 'events[].[timestamp,message]' --output text > "$D/logs/$F.txt" 2>&1
      echo "lineas: $(wc -l < "$D/logs/$F.txt") | invocaciones: $(grep -c 'START RequestId' "$D/logs/$F.txt")"
      grep -nE 'ERROR|Error|Exception|Traceback|FALLA|fallo|Faltan|codigoMalla|periodo' "$D/logs/$F.txt" | cut -c1-600 | head -40
    done
  } 2>&1 | sed -E "$MASCARA" | tee "$D/03-configuradora-programador.txt"

  {
    echo "== 4. Conexiones de Glue (solo nombres) y las que adjuntan los jobs"
    aws glue get-connections --hide-password --query 'ConnectionList[].[Name,ConnectionType]' --output text
    for J in niif-$E-extraccion-estandar-emisiones niif-$E-extraccion-primas-cedidas niif-$E-extraccion-estandar-primas-cedidas; do
      echo "-- $J"
      aws glue get-job --job-name $J --query 'Job.[Role,Connections.Connections,WorkerType,NumberOfWorkers,Timeout,GlueVersion]' --output text 2>&1 | head -5
    done
  } 2>&1 | sed -E "$MASCARA" | tee "$D/04-conexiones.txt"

  {
    echo "== 5. cnf-mallas, programaciones y horarios tal como estan"
    for M in PCR_VIDA GENERALES SATELITES PRIMAS_CEDIDAS; do
      aws dynamodb query --table-name niif-$E-cnf-mallas --key-condition-expression 'PK = :p' --expression-attribute-values "{\":p\":{\"S\":\"MALLA#$M\"}}" --output json > "$D/dynamo/cnf-mallas-$M.json"
    done
    for M in EMISIONES PRIMAS_CEDIDAS; do
      aws dynamodb get-item --table-name niif-$E-prg-programaciones --key "{\"PK\":{\"S\":\"PROGRAMACION#$M\"},\"SK\":{\"S\":\"METADATA\"}}" --output json > "$D/dynamo/prg-programaciones-$M.json"
    done
    python3 - "$D" <<'EOF'
import json, glob, os, sys
from boto3.dynamodb.types import TypeDeserializer
t = TypeDeserializer()
D = sys.argv[1]
def plano(i): return {k: t.deserialize(v) for k, v in i.items()}
def conexion(i):
    for ruta in (("fuente",), ("config", "fuente"), ("config", "conexion")):
        n = i
        for c in ruta: n = n.get(c, {}) if isinstance(n, dict) else {}
        if isinstance(n, dict) and n.get("connection_name"): return ".".join(ruta) + "=" + n["connection_name"]
    return "-"
for f in sorted(glob.glob(f"{D}/dynamo/cnf-mallas-*.json")):
    items = [plano(i) for i in json.load(open(f))["Items"]]
    print("--", os.path.basename(f), len(items), "filas")
    for i in items:
        cfg = i.get("config") or {}
        ctl = i.get("controlExtraccion") or cfg.get("control_extraccion") or {}
        vig = ctl.get("vigilante_actividad", "(por defecto)") if ctl else "-"
        print("  ", i["SK"], "| actualizado", i.get("fechaActualizacion", "-"), "| version", i.get("version", cfg.get("version", "-")), "|", conexion(i),
              "| max_sesiones_oracle", ctl.get("max_sesiones_oracle", "-") if ctl else "-", "| vigilante", json.dumps(vig, default=str))
for f in sorted(glob.glob(f"{D}/dynamo/prg-programaciones-*.json")):
    i = plano(json.load(open(f)).get("Item", {}))
    print("--", os.path.basename(f), {k: str(i.get(k)) for k in ("activo", "codigoMalla", "periodoNegocio", "scheduleName", "scheduleExpression", "scheduleTimezone", "scheduleEstado", "fechaActualizacion")})
EOF
    echo "-- horarios"
    for N in $(aws scheduler list-schedules --group-name niif-$E-programacion-configuradores --query 'Schedules[].Name' --output text); do
      aws scheduler get-schedule --group-name niif-$E-programacion-configuradores --name "$N" --query '[Name,State,ScheduleExpression,ScheduleExpressionTimezone,Target.Input]' --output text
    done
  } 2>&1 | sed -E "$MASCARA" | tee "$D/05-cnf-mallas-programacion.txt"

  {
    echo "== 6. Configuracion publicada en S3 y contratos parametros_extraccion"
    for C in pcr-vida generales satelites primas-cedidas; do
      echo "-- s3://niif-$E-assets/$C/"
      aws s3 ls "s3://niif-$E-assets/$C/" | grep '\.json'
      aws s3 cp "s3://niif-$E-assets/$C/" "$D/s3/$C/" --recursive --exclude '*' --include 'config_*.json' --include 'parametros_extraccion*.json' --only-show-errors
    done
    python3 - "$D" <<'EOF'
import json, glob, sys
D = sys.argv[1]
for f in sorted(glob.glob(f"{D}/s3/*/*.json")):
    nombre = f.split("/s3/")[1]
    try: d = json.load(open(f))
    except Exception as e: print(nombre, "no es JSON", e); continue
    if "parametros_extraccion" in nombre:
        print(nombre, "| estado", d.get("estado"), "| lote", d.get("lote_cargue_id"), "| id", d.get("id_ejecucion"), "| periodo", d.get("periodo_negocio"), "| tablas", len(d.get("datasets_extraidos") or []))
    elif "config_extraccion" in nombre:
        f2 = d.get("fuente") or d.get("conexion") or {}
        ctl = d.get("control_extraccion") or {}
        print(nombre, "| conexion", f2.get("connection_name"), "| id", d.get("id_ejecucion"), "| periodo", d.get("periodo_negocio"), "| lote", d.get("lote_cargue_id"), "| vigilante", json.dumps(ctl.get("vigilante_actividad", "(por defecto)")))
EOF
  } 2>&1 | sed -E "$MASCARA" | tee "$D/06-s3-publicado.txt"

  {
    echo "== 7. Lotes del periodo 202606 en Bronce"
    for B in niif/ACSELE/acsele_alfa niif/primas_cedidas/acsele_alfa; do
      echo "-- s3://alfa-datalake-$E-bronce/$B/"
      for T in $(aws s3 ls "s3://alfa-datalake-$E-bronce/$B/" | awk '/PRE/{print $2}'); do
        L=$(aws s3 ls "s3://alfa-datalake-$E-bronce/$B/${T}periodo_negocio=202606/" 2>/dev/null | awk '/PRE/{print $2}' | tr '\n' ' ')
        [ -n "$L" ] && echo "  $T $L"
      done
    done
  } 2>&1 | sed -E "$MASCARA" | tee "$D/07-lotes-bronce.txt"

  {
    echo "== 8. Cedidas: Step Function y jobs"
    ARN=$(aws stepfunctions list-state-machines --query "stateMachines[?name=='niif-$E-primas-cedidas'].stateMachineArn" --output text)
    aws stepfunctions list-executions --state-machine-arn "$ARN" --max-results 5 --query 'executions[].[name,status,startDate,stopDate]' --output text
    for J in $(aws stepfunctions describe-state-machine --state-machine-arn "$ARN" --query definition --output text | grep -oE '"JobName" *: *"[^"]+"' | cut -d'"' -f4 | sort -u); do
      echo "-- $J"
      aws glue get-job-runs --job-name "$J" --max-results 2 --query 'JobRuns[].[Id,JobRunState,StartedOn,ExecutionTime,ErrorMessage]' --output text 2>&1 | cut -c1-800
    done
  } 2>&1 | sed -E "$MASCARA" | tee "$D/08-cedidas.txt"

  find "$D/logs" -type f -exec sed -i -E "$MASCARA" {} +
  find "$D/dynamo" "$D/s3" -type f -exec sed -i -E "$MASCARA" {} +
  (cd ~ && zip -qr "$(basename "$D").zip" "$(basename "$D")")
  echo
  echo "== 9. Todo junto: ~/$(basename "$D").zip (Actions > Download file)"
  ULTIMO_ZIP=~/$(basename "$D").zip
}

logemisiones() {
  if [ $# -gt 0 ]; then
    echo "logemisiones no recibe fecha: solo baja los logs. Para programar: bash operar-emisiones-cedidas.sh $AMBIENTE reprogramar EMISIONES <AAAA-MM-DDTHH:MM>"
    exit 1
  fi
  echo "######## Bajar todo el log de la ultima ejecucion de Emisiones (solo lectura; no programa nada)"
  ULTIMO_ZIP=""
  validar
  if [ -z "$ULTIMO_ZIP" ] || [ ! -s "$ULTIMO_ZIP" ]; then
    echo "  FALTA  no quedo el zip con los logs"
    exit 1
  fi
  echo "  OK     logs guardados en $ULTIMO_ZIP ($(du -h "$ULTIMO_ZIP" | cut -f1)). Descargarlo (Actions > Download file)."
}

logcedidas() {
  local desde=${1:-2026-12-24T12:00}
  local D=~/logcedidas-$AMBIENTE-$MARCA
  mkdir -p "$D/logs"
  local S
  S=$(date -d "${desde}:00-05:00" +%s000) || { echo "Fecha invalida: AAAA-MM-DDTHH:MM (Bogota)"; exit 1; }
  echo "######## Solo lectura | ambiente $AMBIENTE | Cedidas desde $desde (Bogota), con sus Step Functions hijas | carpeta $D"
  ejecuciones_y_jobs "$AMBIENTE" "$S" "$D" "$desde" primas-cedidas
  find "$D/logs" -type f -exec sed -i -E "$MASCARA" {} +
  (cd ~ && zip -qr "$(basename "$D").zip" "$(basename "$D")")
  echo
  echo "  OK     ~/$(basename "$D").zip ($(du -h ~/"$(basename "$D").zip" | cut -f1)). Descargarlo (Actions > Download file)."
}

reprogramar() {
  [ $# -ge 2 ] || uso
  python3 - "$AMBIENTE" "$1" "$2" "${3:-simular}" "${4:-202606}" "$HOME" <<'EOF'
import json, sys, time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import boto3

ENV, MALLA, FECHA, MODO, PERIODO, BASE = sys.argv[1:7]
ZONA = "America/Bogota"
TABLA = f"niif-{ENV}-prg-programaciones"
GRUPO = f"niif-{ENV}-programacion-configuradores"
if MALLA not in ("EMISIONES", "PRIMAS_CEDIDAS") or MODO not in ("simular", "aplicar"):
    sys.exit("Malla EMISIONES o PRIMAS_CEDIDAS y modo simular o aplicar")
cliente = boto3.client("dynamodb")
tabla = boto3.resource("dynamodb").Table(TABLA)
horarios = boto3.client("scheduler")
ahora = datetime.now(ZoneInfo(ZONA))
inicio = datetime.strptime(FECHA, "%Y-%m-%dT%H:%M").replace(tzinfo=ZoneInfo(ZONA))
print(f"Hora actual en Bogota {ahora:%Y-%m-%d %H:%M} | {MALLA} -> {FECHA} | periodo {PERIODO} | modo {MODO}")
if inicio <= ahora:
    sys.exit("  FALTA  la fecha tiene que ser futura (hora de Bogota)")
valores = {
    "codigoMalla": MALLA,
    "activo": True,
    "periodoNegocio": PERIODO,
    "scheduleExpression": f"at({FECHA}:00)",
    "scheduleTimezone": ZONA,
    "scheduleState": "ENABLED",
    "scheduleName": f"niif-{ENV}-{MALLA.lower().replace('_', '-')}-{PERIODO}-{inicio:%Y%m%d-%H%M}",
}
llave = {"PK": f"PROGRAMACION#{MALLA}", "SK": "METADATA"}
crudo = cliente.get_item(TableName=TABLA, Key={k: {"S": v} for k, v in llave.items()}, ConsistentRead=True).get("Item")
if not crudo:
    sys.exit(f"  FALTA  PROGRAMACION#{MALLA} no existe en {TABLA}")
item = tabla.get_item(Key=llave, ConsistentRead=True)["Item"]
for campo, valor in valores.items():
    if item.get(campo) != valor:
        print(f"  {campo}: {json.dumps(item.get(campo), default=str)} -> {json.dumps(valor)}")
quitar = [k for k in ("idEjecucion", "loteCargueId") if k in item]
for campo in quitar:
    print(f"  {campo}: {item[campo]} -> (se quita)")
print(f"  scheduleEstado: {item.get('scheduleEstado')} -> PENDIENTE")
futuros = []
for pagina in horarios.get_paginator("list_schedules").paginate(GroupName=GRUPO):
    for resumen in pagina.get("Schedules", []):
        h = horarios.get_schedule(GroupName=GRUPO, Name=resumen["Name"])
        expresion = h.get("ScheduleExpression", "")
        cuando = None
        if expresion.startswith("at("):
            cuando = datetime.strptime(expresion[3:-1], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=ZoneInfo(h.get("ScheduleExpressionTimezone") or "UTC"))
        es_de_la_malla = MALLA.lower().replace("_", "-") in h["Name"]
        print(f"  horario {h['Name']}: {h.get('State')} {expresion} {h.get('ScheduleExpressionTimezone')}" + ("  (ya paso)" if cuando and cuando <= ahora else ""))
        if es_de_la_malla and h.get("State") == "ENABLED" and h["Name"] != valores["scheduleName"] and (cuando is None or cuando > ahora):
            futuros.append(h["Name"])
        if MALLA == "EMISIONES" and "primas-cedidas" in h["Name"] and cuando and cuando > ahora and (cuando - inicio).total_seconds() < 4 * 3600:
            print(f"  AVISO  Cedidas ({h['Name']}) arranca antes o menos de 4 h despues de la nueva hora de Emisiones; Cedidas necesita los contratos de Emisiones (reprogramarla con: reprogramar PRIMAS_CEDIDAS <fecha>)")
if futuros:
    sys.exit(f"  FALTA  {MALLA} ya tiene otro horario futuro activo {futuros}: la malla se ejecutaria dos veces")
if MODO == "simular":
    sys.exit("  Simulacion: no se escribio nada. Para escribir, repetir con 'aplicar'.")
respaldo = f"{BASE}/respaldo-prg-programaciones-{ENV}-{MALLA.lower()}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json"
with open(respaldo, "w", encoding="utf-8") as archivo:
    json.dump({"tabla": TABLA, "item": crudo}, archivo, indent=1, ensure_ascii=False)
nombres = {f"#{k}": k for k in list(valores) + quitar + ["scheduleEstado"]}
expresion = "SET " + ", ".join([f"#{k} = :{k}" for k in valores] + ["#scheduleEstado = :pendiente"])
if quitar:
    expresion += " REMOVE " + ", ".join(f"#{k}" for k in quitar)
tabla.update_item(Key=llave, UpdateExpression=expresion, ConditionExpression="attribute_exists(PK)", ExpressionAttributeNames=nombres,
                  ExpressionAttributeValues={**{f":{k}": v for k, v in valores.items()}, ":pendiente": "PENDIENTE"})
print(f"  Escrito PROGRAMACION#{MALLA} | respaldo {respaldo}")
estado, horario = None, None
for _ in range(24):
    time.sleep(5)
    estado = tabla.get_item(Key=llave, ConsistentRead=True)["Item"].get("scheduleEstado")
    try:
        horario = horarios.get_schedule(GroupName=GRUPO, Name=valores["scheduleName"])
    except horarios.exceptions.ResourceNotFoundException:
        horario = None
    if estado == "PROGRAMADO" and horario:
        break
print(f"  {'OK    ' if estado == 'PROGRAMADO' else 'FALTA '} scheduleEstado {estado}")
if horario:
    print(f"  {'OK    ' if horario.get('State') == 'ENABLED' else 'FALTA '} horario {horario['Name']} {horario.get('State')} {horario.get('ScheduleExpression')} {horario.get('ScheduleExpressionTimezone')}")
    print(f"         Input {horario.get('Target', {}).get('Input')}")
else:
    print(f"  FALTA  no aparecio el horario {valores['scheduleName']} en {GRUPO}")
EOF
}

vigilante() {
  [ $# -ge 1 ] || uso
  if [ "$1" = "permiso" ]; then permiso_vigilante; return; fi
  if [ "$1" = "cedidas" ]; then shift; vigilante_cedidas "$@"; return; fi
  python3 - "$AMBIENTE" "$1" "${2:-simular}" "$HOME" <<'EOF'
import json, sys
from datetime import datetime, timezone
import boto3
from boto3.dynamodb.types import TypeDeserializer, TypeSerializer

ENV, VALOR, MODO, BASE = sys.argv[1:5]
TABLA = f"niif-{ENV}-cnf-mallas"
CASOS = ("PCR_VIDA", "GENERALES", "SATELITES")
cliente = boto3.client("dynamodb")
t, s = TypeDeserializer(), TypeSerializer()
if VALOR != "estado" and MODO not in ("simular", "aplicar"):
    sys.exit("Modo simular o aplicar")
if VALOR not in ("estado", "apagado") and not (VALOR.isdigit() and int(VALOR) >= 1):
    sys.exit("Valor: estado, apagado o un entero >= 1 (revisiones_sin_avance)")
filas = {}
for caso in CASOS:
    llave = {"PK": {"S": f"MALLA#{caso}"}, "SK": {"S": "EXTRACCION"}}
    crudo = cliente.get_item(TableName=TABLA, Key=llave, ConsistentRead=True).get("Item")
    if not crudo or "controlExtraccion" not in crudo:
        sys.exit(f"  FALTA  MALLA#{caso}/EXTRACCION no existe o no tiene controlExtraccion")
    control = t.deserialize(crudo["controlExtraccion"])
    actual = control.get("vigilante_actividad", {})
    nuevo = dict(actual)
    if VALOR == "apagado":
        nuevo["habilitado"] = False
    elif VALOR != "estado":
        nuevo["revisiones_sin_avance"] = int(VALOR)
    filas[caso] = (llave, crudo, actual, nuevo)
    print(f"  MALLA#{caso}/EXTRACCION vigilante_actividad: {json.dumps(actual, default=str) if actual else '(sin la clave: habilitado, 60 s x 5 revisiones)'}" + ("" if VALOR == "estado" else f" -> {json.dumps(nuevo, default=str)}"))
if VALOR == "estado":
    sys.exit(0)
print("  El job usa: habilitado solo si los 3 casos lo tienen; revisiones_sin_avance = la mayor de los 3 (activity_settings.execution_watch).")
print("  La configuradora copia controlExtraccion al JSON de S3 cuando arranca la malla: el cambio vale para la proxima ejecucion.")
if MODO == "simular":
    sys.exit("  Simulacion: no se escribio nada. Para escribir, repetir con 'aplicar'.")
for caso, (llave, crudo, actual, nuevo) in filas.items():
    respaldo = f"{BASE}/respaldo-cnf-mallas-{ENV}-{caso.lower()}-extraccion-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json"
    with open(respaldo, "w", encoding="utf-8") as archivo:
        json.dump({"tabla": TABLA, "item": crudo}, archivo, indent=1, ensure_ascii=False)
    cliente.update_item(TableName=TABLA, Key=llave, UpdateExpression="SET #c.#v = :v",
                        ConditionExpression="attribute_exists(#c)",
                        ExpressionAttributeNames={"#c": "controlExtraccion", "#v": "vigilante_actividad"},
                        ExpressionAttributeValues={":v": s.serialize(nuevo)})
    escrito = t.deserialize(cliente.get_item(TableName=TABLA, Key=llave, ConsistentRead=True)["Item"]["controlExtraccion"]).get("vigilante_actividad")
    print(f"  {'OK    ' if escrito == nuevo else 'FALTA '} MALLA#{caso}/EXTRACCION -> {json.dumps(escrito, default=str)} | respaldo {respaldo}")
EOF
}

vigilante_cedidas() {
  [ $# -ge 1 ] || uso
  python3 - "$AMBIENTE" "$1" "${2:-simular}" "$HOME" <<'EOF'
import json, sys
from datetime import datetime, timezone
import boto3
from boto3.dynamodb.types import TypeDeserializer, TypeSerializer

ENV, VALOR, MODO, BASE = sys.argv[1:5]
TABLA = f"niif-{ENV}-cnf-mallas"
llave = {"PK": {"S": "MALLA#PRIMAS_CEDIDAS"}, "SK": {"S": "EXTRACCION"}}
cliente = boto3.client("dynamodb")
t, s = TypeDeserializer(), TypeSerializer()
if VALOR != "estado" and MODO not in ("simular", "aplicar"):
    sys.exit("Modo simular o aplicar")
if VALOR not in ("estado", "apagado") and not (VALOR.isdigit() and int(VALOR) >= 1):
    sys.exit("Valor: estado, apagado o un entero >= 1 (revisiones_sin_avance, prende el vigilante)")
crudo = cliente.get_item(TableName=TABLA, Key=llave, ConsistentRead=True).get("Item")
if not crudo or "config" not in crudo:
    sys.exit("  FALTA  MALLA#PRIMAS_CEDIDAS/EXTRACCION no existe o no tiene config")
config = t.deserialize(crudo["config"])
if "control_extraccion" not in config:
    sys.exit("  FALTA  MALLA#PRIMAS_CEDIDAS/EXTRACCION no tiene config.control_extraccion")
actual = config["control_extraccion"].get("vigilante_actividad", {})
nuevo = dict(actual)
if VALOR == "apagado":
    nuevo["habilitado"] = False
elif VALOR != "estado":
    nuevo["habilitado"] = True
    nuevo["revisiones_sin_avance"] = int(VALOR)
print(f"  MALLA#PRIMAS_CEDIDAS/EXTRACCION vigilante_actividad: {json.dumps(actual, default=str) if actual else '(sin la clave)'}"
      + ("" if VALOR == "estado" else f" -> {json.dumps(nuevo, default=str)}"))
if VALOR == "estado":
    sys.exit(0)
print("  La configuradora publica config completo en S3 cuando arranca la malla: el cambio vale para la proxima ejecucion.")
print("  El repo de DynamoDB no cambia: la siguiente carga por el pipeline deja el valor del repo.")
if MODO == "simular":
    sys.exit("  Simulacion: no se escribio nada. Para escribir, repetir con 'aplicar'.")
respaldo = f"{BASE}/respaldo-cnf-mallas-{ENV}-primas_cedidas-extraccion-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json"
with open(respaldo, "w", encoding="utf-8") as archivo:
    json.dump({"tabla": TABLA, "item": crudo}, archivo, indent=1, ensure_ascii=False)
cliente.update_item(TableName=TABLA, Key=llave, UpdateExpression="SET #c.#ce.#v = :v",
                    ConditionExpression="attribute_exists(#c.#ce)",
                    ExpressionAttributeNames={"#c": "config", "#ce": "control_extraccion", "#v": "vigilante_actividad"},
                    ExpressionAttributeValues={":v": s.serialize(nuevo)})
escrito = t.deserialize(cliente.get_item(TableName=TABLA, Key=llave, ConsistentRead=True)["Item"]["config"])["control_extraccion"].get("vigilante_actividad")
print(f"  {'OK    ' if escrito == nuevo else 'FALTA '} MALLA#PRIMAS_CEDIDAS/EXTRACCION -> {json.dumps(escrito, default=str)} | respaldo {respaldo}")
EOF
}

permiso_vigilante() {
  local JOB="niif-$AMBIENTE-extraccion-estandar-primas-cedidas" ROLE RED GV CONN VIG ST LIMITE
  local DIR="$HOME/vigilante-$AMBIENTE-$MARCA"
  mkdir -p "$DIR"
  (
  SID=""
  trap 'if [ -n "$SID" ]; then aws glue delete-session --id "$SID" >/dev/null 2>&1 && echo "Sesion $SID borrada"; fi' EXIT
  echo "######## Solo lectura en Oracle | ambiente $AMBIENTE | permiso del vigilante | $(TZ=America/Bogota date '+%Y-%m-%d %H:%M') Bogota"
  ROLE=$(aws glue get-job --job-name "$JOB" --query 'Job.Role' --output text) || { echo "  FALTA  no existe el job $JOB"; exit 1; }
  RED=$(aws glue get-job --job-name "$JOB" --query 'Job.Connections.Connections[0]' --output text)
  GV=$(aws glue get-job --job-name "$JOB" --query 'Job.GlueVersion' --output text)
  CONN=$(aws dynamodb get-item --table-name "niif-$AMBIENTE-cnf-mallas" \
    --key '{"PK":{"S":"MALLA#PRIMAS_CEDIDAS"},"SK":{"S":"EXTRACCION"}}' \
    --query 'Item.config.M.fuente.M.connection_name.S' --output text)
  [[ "$CONN" == *connection* ]] || { echo "  FALTA  no se pudo leer config.fuente.connection_name de MALLA#PRIMAS_CEDIDAS/EXTRACCION"; exit 1; }
  VIG=$(aws dynamodb get-item --table-name "niif-$AMBIENTE-cnf-mallas" \
    --key '{"PK":{"S":"MALLA#PRIMAS_CEDIDAS"},"SK":{"S":"EXTRACCION"}}' \
    --query 'Item.config.M.control_extraccion.M.vigilante_actividad.M.[habilitado.BOOL,vigilar_sesion_oracle.BOOL,vistas_globales_oracle.BOOL,revisiones_sin_avance.N]' --output text)
  echo "Job de referencia: $JOB | Glue $GV | red adjunta: $RED"
  echo "Conexion de Oracle de cnf-mallas: $CONN"
  echo "Vigilante de Cedidas en cnf-mallas (habilitado, vigilar_sesion_oracle, vistas_globales_oracle, revisiones_sin_avance): $VIG"
  cat > "$DIR/prueba.py" <<'PY'
from pyspark.context import SparkContext
from awsglue.context import GlueContext
import re
sc = SparkContext.getOrCreate(); gc = GlueContext(sc); jvm = sc._jvm
c = gc.extract_jdbc_conf("__CONN__"); url = c.get("fullUrl") or c["url"]
jvm.java.lang.Class.forName("oracle.jdbc.OracleDriver")
PROGRAMA = "NIIF-VIGILANTE"
VISTAS = ("V$SESSION", "V$SQL", "V$SESSION_LONGOPS")
CONSULTA_VIGILANTE = (
    "SELECT s.STATUS, s.WAIT_CLASS, s.EVENT, s.SQL_ID, "
    "TRUNC((SYSDATE - s.LOGON_TIME) * 1440) AS MINUTOS_CONECTADA, "
    "NVL((SELECT SUM(q.ROWS_PROCESSED) FROM V$SQL q WHERE q.SQL_ID = s.SQL_ID "
    "AND q.CHILD_NUMBER = s.SQL_CHILD_NUMBER), 0) AS FILAS, "
    "NVL((SELECT SUM(l.SOFAR) FROM V$SESSION_LONGOPS l WHERE l.SID = s.SID "
    "AND l.SERIAL# = s.SERIAL#), 0) AS AVANCE "
    "FROM V$SESSION s WHERE s.PROGRAM = ?"
)

def codigos(error):
    return ",".join(sorted(set(re.findall(r"ORA-\d{5}", str(error))))) or type(error).__name__

def filas(cn, sql):
    rs = cn.createStatement().executeQuery(sql)
    n = rs.getMetaData().getColumnCount()
    salida = []
    while rs.next():
        salida.append(tuple(rs.getString(i + 1) for i in range(n)))
    return salida

p = jvm.java.util.Properties()
p.setProperty("user", c["user"]); p.setProperty("password", c["password"])
p.setProperty("v$session.program", PROGRAMA)
p.setProperty("oracle.net.CONNECT_TIMEOUT", "10000"); p.setProperty("oracle.jdbc.ReadTimeout", "30000")
cn = jvm.oracle.jdbc.OracleDriver().connect(url, p)
fallas = 0
print("USUARIO|%s" % filas(cn, "SELECT USER FROM DUAL")[0][0], flush=True)
for vista in VISTAS:
    try:
        filas(cn, "SELECT COUNT(*) FROM %s WHERE ROWNUM = 1" % vista)
        print("VISTA|%s|OK" % vista, flush=True)
    except Exception as e:
        fallas += 1
        print("VISTA|%s|FALTA|%s" % (vista, codigos(e)), flush=True)
try:
    for t, priv, grantor in filas(cn, "SELECT table_name, privilege, grantor FROM user_tab_privs "
                                      "WHERE table_name IN ('V_$SESSION','V_$SQL','V_$SESSION_LONGOPS') ORDER BY 1"):
        print("PERMISO_DIRECTO|%s|%s|%s" % (t, priv, grantor), flush=True)
except Exception as e:
    print("PERMISO_DIRECTO|no se pudo leer|%s" % codigos(e), flush=True)
try:
    st = cn.prepareStatement(CONSULTA_VIGILANTE); st.setQueryTimeout(20); st.setString(1, PROGRAMA)
    rs = st.executeQuery(); vistas_sesion = 0
    while rs.next():
        vistas_sesion += 1
        print("SESION_VISTA|status=%s|wait_class=%s|minutos=%s|filas=%s|avance=%s" % (
            rs.getString("STATUS"), rs.getString("WAIT_CLASS"), rs.getString("MINUTOS_CONECTADA"),
            rs.getString("FILAS"), rs.getString("AVANCE")), flush=True)
    print("CONSULTA_VIGILANTE|%s|sesiones con PROGRAM=%s: %d" % ("OK" if vistas_sesion > 0 else "FALTA", PROGRAMA, vistas_sesion), flush=True)
    if vistas_sesion == 0:
        fallas += 1
except Exception as e:
    fallas += 1
    print("CONSULTA_VIGILANTE|FALTA|%s" % codigos(e), flush=True)
cn.close()
print("RESULTADO|%s" % ("OK: el vigilante puede vigilar Oracle" if fallas == 0 else "FALTA: el vigilante se apagaria solo (%d fallas)" % fallas), flush=True)
PY
  sed -i "s|__CONN__|$CONN|" "$DIR/prueba.py"
  SID="validar-vigilante-$AMBIENTE-$(date +%s)"
  aws glue create-session --id "$SID" --role "$ROLE" --glue-version "$GV" --worker-type G.1X --number-of-workers 2 \
    --idle-timeout 15 --command Name=glueetl,PythonVersion=3 --connections Connections="$RED" \
    --query 'Session.Status' --output text || { echo "  FALTA  no se pudo crear la sesion de Glue"; SID=""; exit 1; }
  LIMITE=$(( $(date +%s) + 600 ))
  until [ "$(aws glue get-session --id "$SID" --query 'Session.Status' --output text)" = "READY" ]; do
    [ "$(date +%s)" -gt "$LIMITE" ] && { echo "  FALTA  la sesion no quedo lista en 10 minutos"; exit 1; }
    sleep 10
  done
  echo "Sesion lista: $SID"
  ST=$(aws glue run-statement --session-id "$SID" --code "file://$DIR/prueba.py" --query Id --output text)
  LIMITE=$(( $(date +%s) + 600 ))
  until [[ "$(aws glue get-statement --session-id "$SID" --id "$ST" --query 'Statement.State' --output text)" =~ AVAILABLE|ERROR|CANCELLED ]]; do
    [ "$(date +%s)" -gt "$LIMITE" ] && { echo "  FALTA  la prueba no termino en 10 minutos"; break; }
    sleep 10
  done
  aws glue get-statement --session-id "$SID" --id "$ST" --query 'Statement.Output.[Data.TextPlain,ErrorValue]' --output text \
    | sed -E 's/(password|pwd)=[^;& ]+/\1=***/Ig' | sed -E 's/\tNone$//'
  ) 2>&1 | sed -E "$MASCARA" | tee "$DIR/salida.txt"
  echo "Salida guardada en $DIR/salida.txt"
}

revertir() {
  [ $# -ge 1 ] || uso
  [ -f "$1" ] || { echo "No existe $1"; exit 1; }
  python3 - "$AMBIENTE" "$1" <<'EOF'
import json, sys
import boto3
ENV, ARCHIVO = sys.argv[1:3]
datos = json.load(open(ARCHIVO, encoding="utf-8"))
tabla, item = datos["tabla"], datos["item"]
if f"niif-{ENV}-" not in tabla:
    sys.exit(f"El respaldo es de {tabla}, no del ambiente {ENV}")
print(f"Se va a escribir en {tabla} el item {item['PK']['S']} / {item['SK']['S']} tal como esta en {ARCHIVO}")
print("Escriba SI para continuar: ", end="", flush=True)
if open("/dev/tty", encoding="utf-8").readline().strip() != "SI":
    sys.exit("Cancelado: no se escribio nada")
boto3.client("dynamodb").put_item(TableName=tabla, Item=item)
print("Escrito. Si es una programacion, el manager vuelve a procesarla solo si scheduleEstado es PENDIENTE.")
EOF
}

case "$ACCION" in
  validar) validar "$@" ;;
  logemisiones|logemociones) logemisiones "$@" ;;
  logcedidas) logcedidas "$@" ;;
  reprogramar) reprogramar "$@" ;;
  vigilante) vigilante "$@" ;;
  revertir) revertir "$@" ;;
  *) uso ;;
esac
