#!/usr/bin/env bash
# Mide por partes (bloques WITH y consulta final) la SQL de una tabla de PCR Vida en una sesion de Glue de DEV.
# Crea la sesion, carga probar-sql-pcr-vida.py, lanza el lote sin supervision y sale.
# El resultado queda en S3 (carpeta temporal del job); la sesion se apaga sola 15 min despues de terminar.
# Uso: bash medir-por-partes-dev.sh [TABLA] [hints]
#      bash medir-por-partes-dev.sh STPO_POLICYPARTICIPATIONDCO
#      bash medir-por-partes-dev.sh STPO_POLICYPARTICIPATIONDCO hints
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

TABLA=${1:-STPO_POLICYPARTICIPATIONDCO}
HINTS=False
[ "${2:-}" = "hints" ] && HINTS=True
MEDIDOR=$HOME/probar-sql-pcr-vida.py
JOB=niif-dev-extraccion-estandar-emisiones
IDS=$HOME/prueba_sql.ids
LIMITE_MINUTOS=60
INACTIVIDAD_MINUTOS=15

[ -f "$MEDIDOR" ] || { echo "Falta $MEDIDOR: subelo con Acciones -> Cargar archivo"; exit 1; }

ROLE=$(aws glue get-job --job-name $JOB --query 'Job.Role' --output text)
CONN=$(aws glue get-job --job-name $JOB --query 'Job.Connections.Connections[0]' --output text)
TEMP=$(aws glue get-job --job-name $JOB --query 'Job.DefaultArguments."--TempDir"' --output text)
[[ "$TEMP" == s3://* ]] || { echo "El job no tiene --TempDir: no hay donde guardar el resultado"; exit 1; }

SID=prueba-sql-$(date +%s)
DESTINO=${TEMP%/}/pruebas-sql/partes-${TABLA,,}-$(date -u +%Y%m%dT%H%M).txt
printf 'SID=%s\nDESTINO=%s\n' "$SID" "$DESTINO" > "$IDS"

apagar() {
  aws glue stop-session --id "$SID" >/dev/null 2>&1 || true
  aws glue delete-session --id "$SID" >/dev/null 2>&1 || true
  echo "Sesion $SID apagada"
}

echo "Creando sesion $SID"
aws glue create-session --id "$SID" --role "$ROLE" --glue-version 4.0 --worker-type G.1X --number-of-workers 3 \
  --idle-timeout $INACTIVIDAD_MINUTOS --command Name=glueetl,PythonVersion=3 --connections Connections="$CONN" \
  --query 'Session.Status' --output text

for _ in $(seq 1 60); do
  ESTADO=$(aws glue get-session --id "$SID" --query 'Session.Status' --output text)
  [ "$ESTADO" = "READY" ] && break
  [[ "$ESTADO" =~ ^(FAILED|TIMEOUT|STOPPED)$ ]] && { echo "La sesion quedo en $ESTADO"; apagar; exit 1; }
  sleep 10
done
[ "$ESTADO" = "READY" ] || { echo "La sesion no llego a READY en 10 min"; apagar; exit 1; }
echo "Sesion READY"

ST=$(aws glue run-statement --session-id "$SID" --code "$(cat "$MEDIDOR")" --query Id --output text)
until [[ "$(aws glue get-statement --session-id "$SID" --id "$ST" --query 'Statement.State' --output text)" =~ ^(AVAILABLE|ERROR|CANCELLED)$ ]]; do sleep 10; done
CARGA=$(aws glue get-statement --session-id "$SID" --id "$ST" --query 'Statement.Output.[Data.TextPlain,ErrorValue]' --output text)
echo "$CARGA"
grep -q "Listo para medir" <<< "$CARGA" || { echo "El medidor no cargo"; apagar; exit 1; }

PASOS="[dict(accion='medir_partes', caso='pcr_vida', nombre='$TABLA', hints=$HINTS)]"
ST=$(aws glue run-statement --session-id "$SID" --code "lote($PASOS, destino='$DESTINO', limite_minutos=$LIMITE_MINUTOS)" --query Id --output text)
echo "ST=$ST" >> "$IDS"
echo "Lote lanzado (statement $ST). Revisando en 60 s"
sleep 60

ESTADO=$(aws glue get-statement --session-id "$SID" --id "$ST" --query 'Statement.State' --output text)
aws s3 cp "$DESTINO" - 2>/dev/null || true
if [ "$ESTADO" != "RUNNING" ]; then
  aws glue get-statement --session-id "$SID" --id "$ST" --query 'Statement.Output.ErrorValue' --output text
  echo "El lote no quedo corriendo ($ESTADO)"
  apagar
  exit 1
fi

echo
echo "Lote corriendo. Cada parte se corta a los $LIMITE_MINUTOS min y la sesion se apaga sola $INACTIVIDAD_MINUTOS min despues de terminar."
echo "Para ver el resultado:"
echo "  source ~/prueba_sql.ids; aws s3 cp \$DESTINO -"
echo "Para borrar la sesion al final:"
echo "  source ~/prueba_sql.ids; aws glue delete-session --id \$SID"
