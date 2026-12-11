#!/usr/bin/env bash
set -uo pipefail

AMBIENTE="${1:-qa}"
EJECUCION_ID="${2:?Uso: bash continuar-emisiones-silver.sh qa <EJECUCION_ID de la Step Function> [lote esperado]}"
LOTE_ESPERADO="${3:-}"
CASOS="${CASOS:-pcr_vida generales satelites}"
REGION="${AWS_REGION:-us-east-1}"
ASSETS="s3://niif-${AMBIENTE}-assets"
SILVER="s3://alfa-datalake-${AMBIENTE}-silver/niif"
CRAWLER_BRONZE="niif-${AMBIENTE}-crawler-bronze"
CRAWLER_SILVER="niif-${AMBIENTE}-crawler-silver"
JOB_VALIDACION="niif-${AMBIENTE}-val-tecnica-emisiones"
JOB_REMEDIACION="niif-${AMBIENTE}-remediacion-estandar"
CARPETA_LOG="$HOME/continuar-emisiones-${AMBIENTE}-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$CARPETA_LOG"

hora() { TZ=America/Bogota date '+%Y-%m-%d %H:%M:%S'; }
avisar() { echo "[$(hora)] $*" | tee -a "$CARPETA_LOG/avance.txt"; }

carpeta_de() { case "$1" in pcr_vida) echo "pcr-vida" ;; *) echo "$1" ;; esac; }
job_silver_de() { case "$1" in pcr_vida) echo "niif-${AMBIENTE}-silver-vida" ;; *) echo "niif-${AMBIENTE}-silver-$1" ;; esac; }

revisar_parametros() {
  local fallo=0 caso carpeta lote
  for caso in pcr_vida generales satelites; do
    carpeta=$(carpeta_de "$caso")
    lote=$(aws s3 cp "$ASSETS/$carpeta/parametros_extraccion.json" - --region "$REGION" 2>/dev/null \
      | python3 -c "import json,sys; d=json.load(sys.stdin); print(d.get('lote_cargue_id'), d.get('estado_extraccion'), len(d.get('datasets_extraidos', [])))" 2>/dev/null)
    if [ -z "$lote" ]; then
      avisar "parametros_extraccion.json de $caso: NO EXISTE o no se pudo leer"
      fallo=1
      continue
    fi
    avisar "parametros_extraccion.json de $caso: lote estado tablas = $lote"
    if [ -n "$LOTE_ESPERADO" ] && [ "${lote%% *}" != "$LOTE_ESPERADO" ]; then
      avisar "  el lote de $caso no es $LOTE_ESPERADO"
      fallo=1
    fi
  done
  return $fallo
}

esperar_crawler() {
  local nombre="$1" estado resultado
  aws glue start-crawler --name "$nombre" --region "$REGION" >/dev/null || { avisar "no arranco el crawler $nombre"; return 1; }
  avisar "crawler $nombre lanzado"
  sleep 30
  while true; do
    estado=$(aws glue get-crawler --name "$nombre" --region "$REGION" --query 'Crawler.State' --output text)
    [ "$estado" = "READY" ] && break
    sleep 30
  done
  resultado=$(aws glue get-crawler --name "$nombre" --region "$REGION" --query 'Crawler.LastCrawl.[Status,ErrorMessage]' --output text)
  avisar "crawler $nombre termino: $resultado"
  [ "${resultado%%[[:space:]]*}" = "SUCCEEDED" ]
}

esperar_job() {
  local job="$1" argumentos="$2" run estado detalle
  run=$(aws glue start-job-run --job-name "$job" --arguments "$argumentos" --region "$REGION" --query JobRunId --output text) \
    || { avisar "no arranco $job"; return 1; }
  avisar "$job lanzado: $run"
  while true; do
    sleep 60
    estado=$(aws glue get-job-run --job-name "$job" --run-id "$run" --region "$REGION" --query 'JobRun.JobRunState' --output text)
    case "$estado" in
      SUCCEEDED) break ;;
      FAILED|ERROR|TIMEOUT|STOPPED)
        detalle=$(aws glue get-job-run --job-name "$job" --run-id "$run" --region "$REGION" --query 'JobRun.[ExecutionTime,ErrorMessage]' --output text)
        avisar "$job $run termino en $estado: $detalle"
        return 1 ;;
    esac
  done
  detalle=$(aws glue get-job-run --job-name "$job" --run-id "$run" --region "$REGION" --query 'JobRun.ExecutionTime' --output text)
  avisar "$job $run SUCCEEDED en $detalle s"
}

rama() {
  local caso="$1" carpeta args_val args_rem args_silver
  carpeta=$(carpeta_de "$caso")
  args_val=$(printf '{"--RUTA_CONFIG_VALIDACION":"%s","--EJECUCION_ID":"%s"}' \
    "$ASSETS/$carpeta/config_val_tec_$caso.json" "$EJECUCION_ID")
  args_rem=$(printf '{"--RUTA_CONFIG_REMEDIACION":"%s","--RUTA_ORIGEN_REMEDIACION":"%s","--RUTA_DESTINO_REMEDIACION":"%s","--RUTA_PARAMETROS_EXTRACCION":"%s","--EJECUCION_ID":"%s"}' \
    "$ASSETS/$carpeta/config_remediacion_$caso.json" \
    "$SILVER/t_data_domain/$caso/validacion_tecnica_$caso/" \
    "$SILVER/remediacion/$caso/" \
    "$ASSETS/$carpeta/parametros_extraccion.json" "$EJECUCION_ID")
  if [ "$caso" = "generales" ]; then
    args_silver=$(printf '{"--RUTA_PARAMETROS_EXTRACCION":"%s","--S3_SLV_PREP_PATH":"%s","--CAPA_ENTRADA":"SILVER","--RUTA_CONFIG_SCD":"%s","--EJECUCION_ID":"%s"}' \
      "$ASSETS/$carpeta/parametros_extraccion.json" "$SILVER/preparacion_emisiones/$caso" "$ASSETS/$carpeta/config_scd_$caso.json" "$EJECUCION_ID")
  else
    args_silver=$(printf '{"--RUTA_PARAMETROS_EXTRACCION":"%s","--S3_SLV_PREP_PATH":"%s","--CAPA_ENTRADA":"SILVER","--EJECUCION_ID":"%s"}' \
      "$ASSETS/$carpeta/parametros_extraccion.json" "$SILVER/preparacion_emisiones/$caso" "$EJECUCION_ID")
  fi
  avisar "rama $caso: inicia"
  esperar_job "$JOB_VALIDACION" "$args_val" || { avisar "rama $caso: FALLO en validacion tecnica"; return 1; }
  esperar_job "$JOB_REMEDIACION" "$args_rem" || { avisar "rama $caso: FALLO en remediacion"; return 1; }
  esperar_job "$(job_silver_de "$caso")" "$args_silver" || { avisar "rama $caso: FALLO en preparacion Silver"; return 1; }
  avisar "rama $caso: OK"
}

avisar "Continuar Emisiones despues de la extraccion | ambiente $AMBIENTE | casos $CASOS | EJECUCION_ID $EJECUCION_ID | log en $CARPETA_LOG"
revisar_parametros || { avisar "Se detiene: falta o no coincide parametros_extraccion.json"; exit 1; }
if [ "${SIN_CRAWLER_BRONZE:-0}" = "1" ]; then
  avisar "crawler $CRAWLER_BRONZE omitido (SIN_CRAWLER_BRONZE=1)"
else
  esperar_crawler "$CRAWLER_BRONZE" || { avisar "Se detiene: fallo el crawler de Bronce"; exit 1; }
fi

declare -A PID
for caso in $CASOS; do
  rama "$caso" &
  PID[$caso]=$!
  sleep 5
done
fallidas=""
for caso in $CASOS; do
  wait "${PID[$caso]}" || fallidas="$fallidas $caso"
done
if [ -n "$fallidas" ]; then
  avisar "Se detiene: fallaron las ramas:$fallidas (no se lanza el crawler de Silver)"
  exit 1
fi

esperar_crawler "$CRAWLER_SILVER" || { avisar "Se detiene: fallo el crawler de Silver"; exit 1; }
avisar "Silver de Emisiones listo. Siguiente: niif-${AMBIENTE}-preparacion-reutilizables-emisiones y luego Cedidas"
