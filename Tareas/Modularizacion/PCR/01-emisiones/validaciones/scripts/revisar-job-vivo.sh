#!/usr/bin/env bash
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

AMBIENTE="${1:-}"
JR="${2:-}"
HORAS="${3:-12}"
if [[ "$AMBIENTE" != "dev" && "$AMBIENTE" != "qa" ]] || [[ "$JR" != jr_* ]]; then
  echo "Uso: bash revisar-job-vivo.sh dev|qa jr_<id> [horas_atras]"
  exit 1
fi

python3 - "$AMBIENTE" "$JR" "$HORAS" <<'PY'
import sys
from datetime import datetime, timedelta, timezone

import boto3
from botocore.exceptions import ClientError

AMBIENTE, JR, HORAS = sys.argv[1], sys.argv[2], int(sys.argv[3])
REGION = "us-east-1"
BOGOTA = timezone(timedelta(hours=-5))
JOB = "niif-%s-extraccion-estandar-emisiones" % AMBIENTE
METRICAS = (
    "glue.driver.aggregate.recordsRead",
    "glue.driver.aggregate.bytesRead",
    "glue.driver.aggregate.numCompletedTasks",
    "glue.driver.aggregate.numFailedTasks",
    "glue.driver.ExecutorAllocationManager.executors.numberAllExecutors",
    "glue.ALL.system.cpuSystemLoad",
    "glue.driver.system.cpuSystemLoad",
    "glue.ALL.jvm.heap.usage",
)
glue, cw, logs = (boto3.client(n, region_name=REGION) for n in ("glue", "cloudwatch", "logs"))


def hora(valor):
    if isinstance(valor, (int, float)):
        valor = datetime.fromtimestamp(valor / 1000, timezone.utc)
    return valor.astimezone(BOGOTA).strftime("%m-%d %H:%M")


def titulo(texto):
    print("\n" + "=" * 90 + "\n" + texto + "\n" + "=" * 90)


run = glue.get_job_run(JobName=JOB, RunId=JR)["JobRun"]
definicion = glue.get_job(JobName=JOB)["Job"]
args = {**definicion.get("DefaultArguments", {}), **run.get("Arguments", {})}
ahora = datetime.now(timezone.utc)
titulo("JOB %s %s" % (JR, run["JobRunState"]))
print("Inicio %s | lleva %.1f h | workers %s x %s" % (
    hora(run["StartedOn"]), (ahora - run["StartedOn"]).total_seconds() / 3600, run.get("NumberOfWorkers"), run.get("WorkerType")))
for clave in ("--enable-metrics", "--enable-observability-metrics", "--enable-continuous-cloudwatch-log", "--enable-spark-ui"):
    print("  %-38s %s" % (clave, args.get(clave, "NO")))

titulo("1. METRICAS DE SPARK EN CLOUDWATCH (cada 15 min, ultimas %d h)" % HORAS)
disponibles = {}
for pagina in cw.get_paginator("list_metrics").paginate(Namespace="Glue", Dimensions=[{"Name": "JobRunId", "Value": JR}]):
    for m in pagina["Metrics"]:
        disponibles.setdefault(m["MetricName"], m["Dimensions"])
if not disponibles:
    print("No hay metricas de este job. El job no tiene --enable-metrics: usar los puntos 2 y 3.")
consultas, nombres = [], {}
for n, nombre in enumerate(m for m in METRICAS if m in disponibles):
    ident = "m%d" % n
    nombres[ident] = nombre
    consultas.append({"Id": ident, "MetricStat": {"Metric": {"Namespace": "Glue", "MetricName": nombre, "Dimensions": disponibles[nombre]},
                                                   "Period": 900, "Stat": "Maximum"}})
if consultas:
    datos = cw.get_metric_data(MetricDataQueries=consultas, StartTime=ahora - timedelta(hours=HORAS), EndTime=ahora)["MetricDataResults"]
    for d in datos:
        puntos = sorted(zip(d["Timestamps"], d["Values"]))
        print("\n  %s" % nombres[d["Id"]])
        if not puntos:
            print("    sin datos")
        for t, v in puntos[-48:]:
            print("    %s  %s" % (hora(t), "{:,.2f}".format(v)))
    print("\n  Como leerlo: si recordsRead y bytesRead no suben y el CPU esta cerca de 0, Spark espera a Oracle.")
    print("  Si suben, Oracle si entrega filas y la tabla avanza lento.")

titulo("2. ULTIMAS LINEAS DE SPARK DEL DRIVER (%s)" % "/aws-glue/jobs/error")
try:
    eventos = logs.get_log_events(logGroupName="/aws-glue/jobs/error", logStreamName=JR, startFromHead=False, limit=40)["events"]
    utiles = [e for e in eventos if any(p in e["message"] for p in ("task", "Task", "Stage", "stage", "JDBC", "jdbc", "ORA-", "Exception", "Executor"))]
    for e in (utiles or eventos)[-25:]:
        print("  %s %s" % (hora(e["timestamp"]), e["message"].strip()[:260]))
    if eventos:
        print("\n  Ultima linea hace %.0f min." % ((ahora.timestamp() * 1000 - eventos[-1]["timestamp"]) / 60000))
except ClientError as error:
    print("  No se pudo leer: %s" % error.response["Error"]["Code"])

titulo("3. ACTIVIDAD DE LOS EJECUTORES (logs continuos, ultimos 30 min)")
grupo = "/aws-glue/jobs/logs-v2"
try:
    streams = logs.describe_log_streams(logGroupName=grupo, logStreamNamePrefix=JR, orderBy="LogStreamName")["logStreams"]
    if not streams:
        print("  Sin logs continuos para este job.")
    for s in streams:
        ultimo = s.get("lastEventTimestamp")
        print("  %-80s ultimo evento %s" % (s["logStreamName"][-80:], hora(ultimo) if ultimo else "-"))
    if streams:
        print("\n  Si ningun ejecutor escribe hace horas y hay una tarea abierta, la tarea esta bloqueada esperando a Oracle.")
except ClientError as error:
    print("  No se pudo leer %s: %s" % (grupo, error.response["Error"]["Code"]))
PY
