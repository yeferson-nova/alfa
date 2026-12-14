#!/usr/bin/env bash
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

JOB="${1:?uso: diag-ejecucion-pegada.sh <job> <job_run_id>}"
RUN="${2:?uso: diag-ejecucion-pegada.sh <job> <job_run_id>}"
SALIDA="diag-pegada-$(date -u +%Y%m%dT%H%M%SZ).txt"
GRUPOS=(/aws-glue/jobs/output /aws-glue/jobs/error)

consultar() {
  local titulo="$1" grupo="$2" consulta="$3" inicio fin id estado
  inicio=$(aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --query 'JobRun.StartedOn' --output text)
  fin=$(aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --query 'JobRun.CompletedOn' --output text)
  id=$(aws logs start-query --log-group-name "$grupo" \
        --start-time "$(date -d "$inicio" +%s)" --end-time "$(( $(date -d "$fin" +%s) + 600 ))" \
        --query-string "$consulta" --query queryId --output text)
  estado=Running
  while [ "$estado" = Running ] || [ "$estado" = Scheduled ]; do
    sleep 3
    estado=$(aws logs get-query-results --query-id "$id" --query status --output text)
  done
  echo "===== $titulo ($grupo, $estado) ====="
  aws logs get-query-results --query-id "$id" --query 'results[*][*].value' --output text
  echo
}

{
  echo "===== 1. Ejecución ====="
  aws glue get-job-run --job-name "$JOB" --run-id "$RUN" \
    --query 'JobRun.{estado:JobRunState,inicio:StartedOn,fin:CompletedOn,segundos:ExecutionTime,timeout:Timeout,dpu_h:DPUSeconds,error:ErrorMessage}' --output json
  echo
  echo "===== 2. Argumentos de resiliencia y plan (sin secretos) ====="
  aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --query 'JobRun.Arguments' --output json \
    | grep -i -E 'RUTA_CONFIG|EJECUCION_ID|extra-py-files|minutos|intentos' || true
  echo

  consultar "3. Eventos por tipo" /aws-glue/jobs/output \
    "fields evento | filter @logStream like /$RUN/ and ispresent(evento) | stats count(*) as n, min(@timestamp) as primero, max(@timestamp) as ultimo by evento | sort ultimo desc"

  consultar "4. Propiedades JDBC con que arrancó" /aws-glue/jobs/output \
    "fields @timestamp, @message | filter @logStream like /$RUN/ and @message like /minutos_sin_datos_oracle/ | sort @timestamp asc | limit 5"

  consultar "5. Reintentos y pérdidas de conexión con Oracle" /aws-glue/jobs/output \
    "fields @timestamp, evento, caso, fase, tabla_relativa | filter @logStream like /$RUN/ and (evento like /REINTENTO|RECUPERADA|AGOTADOS|ERROR/) | sort @timestamp asc | limit 100"

  consultar "6. Último latido por tabla (tabla en curso al detenerse)" /aws-glue/jobs/output \
    "fields @timestamp, caso, fase, tabla_relativa, @message | filter @logStream like /$RUN/ and @message like /EN_CURSO/ | stats max(@timestamp) as ultimo, count(*) as latidos by caso, fase, tabla_relativa | sort ultimo desc | limit 30"

  consultar "7. Tablas terminadas: última hora de fin" /aws-glue/jobs/output \
    "fields @timestamp, evento, caso, fase, tabla_relativa | filter @logStream like /$RUN/ and evento like /FIN/ | sort @timestamp desc | limit 30"

  consultar "8. Últimos 60 eventos del job" /aws-glue/jobs/output \
    "fields @timestamp, @message | filter @logStream like /$RUN/ | sort @timestamp desc | limit 60"

  consultar "9. Últimas 60 líneas de error del driver y ejecutores (Spark, JDBC)" /aws-glue/jobs/error \
    "fields @timestamp, @logStream, @message | filter @logStream like /$RUN/ and (@message like /(?i)(exception|timeout|timed out|ORA-|SQLRecoverable|Lost executor|stage|Killed|OutOfMemory)/) | sort @timestamp desc | limit 60"
} 2>&1 | sed -E -e 's#(https?://[^ ]*X-Amz-[^ ]*)#<url-firmada-omitida>#g' \
             -e 's#[[:space:]]Cq[A-Za-z0-9+/=]{40,}$##' \
             -e 's#[0-9]{1,3}(\.[0-9]{1,3}){3}#<ip-omitida>#g' | tee "$SALIDA"

echo "Archivo: $SALIDA"
