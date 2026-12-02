#!/usr/bin/env bash
# Comprueba en DEV qué tablas de Oracle puede leer el usuario del job de extracción de Emisiones.
# Usa el mismo job, rol y conexión. No lee filas, no escribe en Bronce y no muestra la clave.
# Uso en CloudShell: bash probar-permisos-oracle-dev.sh
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

JOB=niif-dev-extraccion-estandar-emisiones
CONEXION=datalake-dev-acsele-sop-connection
SCRIPT_S3=s3://niif-dev-assets/glue-resources/pcr-emisiones/pruebas-manuales/probar_permisos_oracle.py
GRUPO=/aws-glue/jobs/output
TMP=$(mktemp -d)

ACTIVAS=$(aws glue get-job-runs --job-name "$JOB" --max-items 20 --output json |
  python3 -c 'import json,sys; print(sum(r["JobRunState"] in ("STARTING","RUNNING","STOPPING","WAITING") for r in json.load(sys.stdin)["JobRuns"]))')
if [ "$ACTIVAS" != "0" ]; then
  echo "El job tiene $ACTIVAS ejecución activa. No se lanza la prueba."
  exit 1
fi

cat > "$TMP/probar_permisos_oracle.py" <<'PY'
import re
import sys

import boto3
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession

from emissions_extraction.adapters.outbound.glue_connection import GlueConnectionResolver

OBLIGATORIAS = """
AGREGATEDINSURANCEOBJECT AGREGATEDPOLICY AGREGATEDRISKUNIT ANULAR ASEGURADOVIDA CANCELARHOGAR
CANCELARPYS CANCELARVIDAAP COBERTURA CONTEXTOPERATION COVERAGEDCO DIRECCION EVENTDCO EVENTTYPE
INSURANCEOBJECTDCO OAFUTUROPROTEGIDO OAINCTERRDEUDORES OAMIHOGARSEGURO OAPRACTISEGURO
OAPRACTISEGUROPLUS OASALVAFACTURA OAVDEUDORES OAVIDAAP OPENITEM OPENITEMREFERENCE
PARTICIPACIONINTERMEDIARIOS PERSONANATURAL POACCPERSONALES POLICYDCO POMIHOGARSEGURO POPRACTISEGURO
POPROTECCIONFINANCIERA POPROTECCIONSALUD POPROTECCIONVIDA POVDEUDORES POVIDAAP PREAGREEMENT
PREPOLICY PREPRODUCT PRERISKUNITS PRETHIRDPARTY PRODUCT PROPERTY RISKUNITDCO STAG_AGREEMENTVERSION
STPO_INSOBJPARTICIPATION STPO_INSOBJPARTICIPATIONDCO STPO_POLICYPARTICIPATION
STPO_POLICYPARTICIPATIONDCO STPO_RUPARTICIPATION STPO_RUPARTICIPATIONDCO STPS_AGREEMENTSTATICDAT
STPS_RELATIONAGREEMENTPOLICY STRI_REINSURANCEKIND STTE_THIRDPARTY STTE_THIRDPARTYADDRESSBOOK
STTS_ROLE THIRDPARTYMOVEMENTPOLICY THIRDPARTYROLE UAADETAIL URINCTERRDEUDORES URMIHOGARSEGURO
URPRACTISEGURO URSALVAFACTURA URVDEUDORES
""".split()
OPCIONALES = """
OAEXEQUIASTRADICIONAL OAMASCOTAS OAPETLOVER PODECENAL POMASCOTAS POPETLOVER URDECENAL
UREXEQUIASTRADICIONAL URMASCOTAS URPETLOVER URPROTECCIONFINANCIERA URPROTECCIONSALUD
URPROTECCIONVIDA
""".split()

args = getResolvedOptions(sys.argv, ["JOB_NAME", "CONEXION"])
spark = SparkSession.builder.getOrCreate()
opciones = GlueConnectionResolver(
    boto3.client("glue"), lambda: boto3.client("secretsmanager")
).jdbc_options(args["CONEXION"])

conteo = {"OBLIGATORIA": [0, 0], "OPCIONAL": [0, 0]}
completa = True
for tipo, tabla in [("OBLIGATORIA", t) for t in OBLIGATORIAS] + [("OPCIONAL", t) for t in OPCIONALES]:
    try:
        spark.read.format("jdbc").options(**opciones).option("dbtable", "ACSELE_ALFA." + tabla).load()
        conteo[tipo][0] += 1
        print(f"PRUEBA|OK|{tipo}|{tabla}", flush=True)
    except Exception as error:
        codigo = re.search(r"ORA-\d{5}", str(error))
        codigo = codigo.group(0) if codigo else type(error).__name__
        conteo[tipo][1] += 1
        print(f"PRUEBA|FALLA|{tipo}|{tabla}|{codigo}", flush=True)
        if codigo != "ORA-00942":
            completa = False
            break
for tipo, (bien, mal) in conteo.items():
    print(f"PRUEBA|RESUMEN|{tipo}|se pueden leer {bien}|fallan {mal}", flush=True)
print("PRUEBA|FIN|" + ("COMPLETA" if completa else "DETENIDA POR OTRO ERROR"), flush=True)
PY

trap 'aws s3 rm "$SCRIPT_S3" --only-show-errors || true; rm -rf "$TMP"' EXIT
aws s3 cp "$TMP/probar_permisos_oracle.py" "$SCRIPT_S3" --only-show-errors

JR=$(aws glue start-job-run --job-name "$JOB" --worker-type G.1X --number-of-workers 2 --timeout 15 \
  --arguments "{\"--scriptLocation\":\"$SCRIPT_S3\",\"--CONEXION\":\"$CONEXION\"}" \
  --query JobRunId --output text)
echo "Prueba lanzada: $JR"

while true; do
  ESTADO=$(aws glue get-job-run --job-name "$JOB" --run-id "$JR" --query JobRun.JobRunState --output text)
  echo "$(date +%H:%M:%S) $ESTADO"
  case "$ESTADO" in SUCCEEDED|FAILED|STOPPED|TIMEOUT|ERROR|EXPIRED) break ;; esac
  sleep 15
done

if [ "$ESTADO" != "SUCCEEDED" ]; then
  aws glue get-job-run --job-name "$JOB" --run-id "$JR" --query JobRun.ErrorMessage --output text
fi

for _ in 1 2 3 4 5 6; do
  aws logs get-log-events --log-group-name "$GRUPO" --log-stream-name "$JR" --start-from-head \
    --query 'events[].message' --output json > "$TMP/log.json" 2>/dev/null || echo '[]' > "$TMP/log.json"
  grep -q 'PRUEBA|FIN' "$TMP/log.json" && break
  sleep 10
done
python3 - "$TMP/log.json" <<'PY'
import json
import sys

lineas = [l for m in json.load(open(sys.argv[1])) or [] for l in m.splitlines() if l.startswith("PRUEBA|")]
print("\n".join(l for l in lineas if not l.startswith("PRUEBA|OK")) or "No se encontraron líneas de la prueba en el log.")
PY
