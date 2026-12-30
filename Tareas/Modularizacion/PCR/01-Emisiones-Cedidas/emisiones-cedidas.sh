#!/usr/bin/env bash
# Emisiones y Primas Cedidas en DEV, QA o PRD: despliegue, correcciones conocidas, programacion, estado y logs.
# Se ejecuta en CloudShell de la cuenta del ambiente. Ver la ayuda con: bash emisiones-cedidas.sh
set -uo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"

uso() {
  cat <<'TXT'
Uso: bash emisiones-cedidas.sh <dev|qa|prd> <comando> [opciones]   (todas las fechas en hora de Bogota)

Antes de ejecutar las mallas
  validar [--periodo AAAAMM --emisiones AAAA-MM-DDTHH:MM --cedidas AAAA-MM-DDTHH:MM]
      Solo lectura. Despliegue completo (IaC, jobs, codigo, Step Functions, permisos, cnf-mallas, tipos de datos),
      control de periodo de los Gold, programacion y estado de las ultimas ejecuciones. Junta todo en un zip.
  preparar [simular|aplicar] [--periodo AAAAMM --emisiones AAAA-MM-DDTHH:MM --cedidas AAAA-MM-DDTHH:MM]
           [--vaciar-gold] [--sin-programar]
      Valida y, si el despliegue y cnf-mallas estan bien, corrige lo conocido: lotes de Cedidas en la ruta anterior
      y en el Bronce propio, Pymes, Gold con tipos incompatibles o con el mismo periodo (solo con --vaciar-gold)
      y deja programadas Emisiones y Cedidas. Por defecto simula; aplicar escribe con respaldo.
      En prd, sin opciones: periodo 202606, Emisiones 2026-12-23T22:00 y Cedidas 2026-12-24T19:00.
  verificar        Solo lectura. Solo el despliegue.
  esquemas         Solo lectura. Tipos del Silver y del Gold de los 4 casos en el catalogo.
  querytimeout [60]  (dev, qa) Prueba del tope por consulta de Oracle en una sesion de Glue (solo DUAL).
  vigentes         (dev) Tiempo de cada consulta de vigentes de Satelites con un solo lote.

Durante y despues de una ejecucion
  estado           Solo lectura. Como van las ultimas ejecuciones de Emisiones y Cedidas.
  flujo            Solo lectura. Contrato de Emisiones, READY de reutilizables, Bronce, remediacion, Silver y Gold.
  todo [60]        verificar y flujo (y querytimeout fuera de prd).
  ejecucion [desde AAAA-MM-DDTHH:MM]
                   Solo lectura. Causa, observabilidad, configuradora, cnf-mallas y logs de la ultima ejecucion, en un zip.
  logemisiones     Solo lectura. Todo el log de la ultima ejecucion de Emisiones, en un zip.
  logcedidas [desde AAAA-MM-DDTHH:MM]
                   Solo lectura. Historia, fallos y log de cada job de Cedidas y de sus Step Functions hijas, en un zip.

Correcciones (por defecto simulan; aplicar guarda respaldo y escribe)
  reparar <accion> [simular|aplicar]
      lote-cedidas | lotes-propios-cedidas | parametros-cedidas | contrato-emisiones | contrato-cedidas | pymes
      gold <pcr_vida|generales|satelites|primas_cedidas>          respalda y vacia el Gold del caso
      gold-revertir <caso>                                        devuelve el ultimo respaldo de 'gold <caso>'
      cedidas <datos|crawler-bronze|validacion|remediacion|silver|crawler-silver|gold|crawler-gold>
                                                                  completa la ultima ejecucion fallida de Cedidas
  completar <estado|remediacion|silver|crawler|gold>   (dev) termina la ultima ejecucion fallida de Emisiones
  reprogramar <EMISIONES|PRIMAS_CEDIDAS> <AAAA-MM-DDTHH:MM> [simular|aplicar] [periodo]
  vigilante <estado|N|apagado> [simular|aplicar]            Emisiones; N = minutos_sin_avance
  vigilante cedidas <estado|N|apagado> [simular|aplicar]    Primas Cedidas; N = minutos_sin_avance
  vigilante permiso                                         Solo lectura en Oracle: permisos del vigilante
  vigilante medir <cedidas|emisiones> [ID de la ejecucion]  Solo lectura. Ultima ejecucion (o la dada), terminada o en curso:
      fases, arranque del vigilante, estados y mayor tiempo sin avance por tabla frente a la ventana,
      cancelaciones, reintentos, cierres verificados y errores. logcedidas y logemisiones lo incluyen.
  revertir <archivo de respaldo .json>                      vuelve a escribir el item del respaldo (pide SI)

cnf-mallas no se carga con este script: DevOps lo carga por el pipeline de db-datalake-niif-upload-dynamo.
No imprime cuentas, URL firmadas, claves ni correos.
TXT
  exit 1
}

seccion_verificar() {
AMBIENTE="${1:-}"
MODO="${2:-verificar}"
TOPE="${3:-60}"
case "$AMBIENTE" in
  dev|qa|prd) ;;
  *) echo "uso: bash emisiones-cedidas.sh <dev|qa|prd> [verificar | estado | flujo | esquemas | querytimeout [tope] | vigentes | todo [tope] | completar <paso> | reparar <accion> [simular|aplicar]]"; exit 1 ;;
esac
case "$MODO" in
  verificar|estado|flujo|esquemas|todo) ;;
  querytimeout)
    [ "$AMBIENTE" != "prd" ] || { echo "querytimeout abre una sesion de Glue contra Oracle: no se usa en prd"; exit 1; } ;;
  vigentes)
    FILA="$PWD/cnf-mallas-dev/filas/32-satelites-extraccion.json"
    [ "$AMBIENTE" = "dev" ] || { echo "vigentes solo se usa en dev"; exit 1; }
    grep -q X.MENOR "$FILA" 2>/dev/null || { echo "Falta la version nueva de $FILA"; exit 1; } ;;
  completar)
    [ "$AMBIENTE" = "dev" ] || { echo "completar solo se usa en dev"; exit 1; }
    PASO="${3:-}"
    TOPE=60
    case "$PASO" in
      estado|remediacion|silver|crawler|gold) ;;
      *) echo "uso: bash emisiones-cedidas.sh dev completar <estado | remediacion | silver | crawler | gold>"; exit 1 ;;
    esac ;;
  reparar)
    ACCION="${3:-}"
    ACCION_MODO="${4:-simular}"
    TOPE=60
    case "$ACCION" in
      lote-cedidas|lotes-propios-cedidas|parametros-cedidas|contrato-emisiones|contrato-cedidas|pymes) ;;
      gold|gold-revertir)
        CASO="${4:-}"
        ACCION_MODO="${5:-simular}"
        case "$CASO" in
          pcr_vida|generales|satelites|primas_cedidas) ACCION="$ACCION:$CASO" ;;
          *) echo "uso: bash emisiones-cedidas.sh <dev|qa|prd> reparar $ACCION <pcr_vida | generales | satelites | primas_cedidas> [simular|aplicar]"; exit 1 ;;
        esac ;;
      cedidas)
        PASO="${4:-}"
        ACCION_MODO="${5:-simular}"
        case "$PASO" in
          datos|crawler-bronze|validacion|remediacion|silver|crawler-silver|gold|crawler-gold) ACCION="cedidas:$PASO" ;;
          *) echo "uso: bash emisiones-cedidas.sh <dev|qa|prd> reparar cedidas <datos | crawler-bronze | validacion | remediacion | silver | crawler-silver | gold | crawler-gold> [simular|aplicar]"; exit 1 ;;
        esac ;;
      *) echo "uso: bash emisiones-cedidas.sh <dev|qa|prd> reparar <lote-cedidas | lotes-propios-cedidas | parametros-cedidas | contrato-emisiones | contrato-cedidas | pymes | gold <caso> | gold-revertir <caso>> [simular|aplicar]"; exit 1 ;;
    esac
    case "$ACCION_MODO" in
      simular|aplicar) ;;
      *) echo "el ultimo parametro debe ser simular o aplicar"; exit 1 ;;
    esac ;;
  *) echo "modo desconocido: $MODO (verificar | estado | flujo | esquemas | querytimeout [tope] | vigentes | todo [tope] | completar <paso> | reparar <accion> [simular|aplicar])"; exit 1 ;;
esac
[[ "$TOPE" =~ ^[0-9]+$ ]] && [ "$TOPE" -ge 30 ] || { echo "El tope debe ser un entero de 30 segundos o mas"; exit 1; }
if ! aws glue get-job --job-name "niif-$AMBIENTE-extraccion-estandar-emisiones" --query 'Job.Name' --output text >/dev/null 2>&1; then
  echo "No existe niif-$AMBIENTE-extraccion-estandar-emisiones en esta cuenta: este CloudShell no es del ambiente $AMBIENTE"
  exit 1
fi
OUT="$PWD/verificar-despliegue-${AMBIENTE}-${MODO}-$(date +%Y%m%d-%H%M%S).txt"
DIR=$(mktemp -d)
SID=""

limpiar() {
  if [ -n "$SID" ]; then
    aws glue stop-session --id "$SID" >/dev/null 2>&1 || true
    aws glue delete-session --id "$SID" >/dev/null 2>&1 && echo "Sesion $SID borrada" || true
  fi
  rm -rf "$DIR"
}
trap limpiar EXIT
exec > >(sed -u -E 's/(^|[^0-9])[0-9]{12}([^0-9]|$)/\1************\2/g' | tee "$OUT") 2>&1

verificar_py() {
python3 - "$1" "$AMBIENTE" <<'EOF'
import hashlib, io, json, re, sys, urllib.request, zipfile
from pathlib import Path
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from botocore.config import Config
import boto3
from boto3.dynamodb.conditions import Key

MODO = sys.argv[1]
ENV = sys.argv[2]
ASSETS = f"niif-{ENV}-assets"
MARCA_COMUN = "_niif_error_clasificado"
SILVER_COMO_M1 = ["tipo_asegurado_principal", "conceptos_admitidos", "MISSING_INSURED"]
VENTANA_SILVER_VIEJA = "def _within_window"
HUELLA_VIEJA = "hashlib.sha1("
JOBS = [
    ("EMISIONES", f"niif-{ENV}-extraccion-estandar-emisiones", "emissions_extraction", ["EJECUCION_ID_RESUELTO", "KEY_PROBE_IDLE_SECONDS", "NIIF17/Extraccion", "UNIVERSO_VIGENTE_CARGADO", "VIGENTES_AGREGADAS", "def key_statements", "def key_sessions", "ADVERTENCIA_EXTRACCION_DETENIDA", "segundos_pausa_reintento_oracle"]),
    ("EMISIONES y CEDIDAS", f"niif-{ENV}-val-tecnica-emisiones", "emissions_validation", ["EJECUCION_ID_RESUELTO", "NIIF17/ValidacionTecnica"]),
    ("EMISIONES", f"niif-{ENV}-silver-vida", "emissions_silver", ["EJECUCION_ID_RESUELTO", "NIIF17/PreparacionSilver", "def control_uri", "def intermediary_vat"] + SILVER_COMO_M1),
    ("EMISIONES", f"niif-{ENV}-silver-generales", "emissions_silver", ["EJECUCION_ID_RESUELTO", "NIIF17/PreparacionSilver", "def control_uri", "def intermediary_vat"] + SILVER_COMO_M1),
    ("EMISIONES", f"niif-{ENV}-silver-satelites", "emissions_silver", ["EJECUCION_ID_RESUELTO", "NIIF17/PreparacionSilver", "def control_uri", "def intermediary_vat"] + SILVER_COMO_M1),
    ("CEDIDAS", f"niif-{ENV}-preparacion-reutilizables-emisiones", "reusables_preparation", ["estado_preparacion_silver", "ruta_silver_preparada", "NIIF17/Reutilizables"]),
    ("CEDIDAS", f"niif-{ENV}-extraccion-estandar-primas-cedidas", "ceded_extraction", ['SUPPORTED_CONTRACT_VERSION = "4.0"', "max_sesiones_oracle", "segundos_pausa_reintento_oracle"]),
    ("CEDIDAS", f"niif-{ENV}-silver-primas-cedidas", "ceded_silver", ["NIIF17/SilverPrimasCedidas"]),
    ("ESTANDAR", f"niif-{ENV}-remediacion-estandar", "standard_remediation", ["NIIF17/RemediacionEstandar", "REASON_FINDINGS"]),
    ("ESTANDAR", f"niif-{ENV}-scd", "standard_scd", ["NIIF17/GoldScd", "ADVERTENCIA_ENTRADA_SILVER_VACIA", "name.lower(): (name, data_type)"]),
    ("ESTANDAR", f"niif-{ENV}-val-tecnica", "standard_validation", ["NIIF17/ValidacionTecnica", "ARCHIVOS_ILEGIBLES"]),
]
JOBS_ESTANDAR = [j[1] for j in JOBS if j[0] == "ESTANDAR"]
MAQUINAS = {
    "EMISIONES": f"niif-{ENV}-emisiones",
    "CEDIDAS": f"niif-{ENV}-primas-cedidas",
    "CEDIDAS_EXTRACCION": f"niif-{ENV}-extraccion-primas-cedidas",
}
CASOS_EMISIONES = {"pcr_vida": "pcr-vida", "generales": "generales", "satelites": "satelites"}
SILVER_ESPERADO = {
    "PreparacionSilver_PCR_VIDA": f"s3://{ASSETS}/pcr-vida/config_silver_pcr_vida.json",
    "PreparacionSilver_GENERALES": f"s3://{ASSETS}/generales/config_silver_generales.json",
    "PreparacionSilver_SATELITES": f"s3://{ASSETS}/satelites/config_silver_satelites.json",
}
TABLAS_IVA = {"OPENITEM", "OPENITEMREFERENCE", "UAADETAIL", "PROPERTY", "STCA_DOCTYPE", "STST_SYSTEMPROPERTY"}
MALLAS_EMISIONES = {"pcr_vida": "PCR_VIDA", "generales": "GENERALES", "satelites": "SATELITES"}
PYMES = "55139"
CEDIDAS_PK = "MALLA#PRIMAS_CEDIDAS"
CEDIDAS_SKS = ("EXTRACCION", "PREPARACION_REUTILIZABLES", "SILVER", "VALIDACION", "REMEDIACION", "SCD")
CEDIDAS_VERSIONES = {"EXTRACCION": "4.0", "PREPARACION_REUTILIZABLES": "2.0", "SILVER": "3.0"}
CEDIDAS_PARAMETROS = f"s3://{ASSETS}/primas-cedidas/parametros_extraccion.json"
ESTADO_SILVER_EMISIONES = "SUCCESS"
CAMPOS_CONTRATO = ("periodo_negocio", "lote_cargue_id", "id_ejecucion", "estado_preparacion_silver", "datasets_extraidos")
MALLAS_CNF = ("MALLA#PCR_VIDA", "MALLA#GENERALES", "MALLA#SATELITES", "MALLA#EMISIONES", CEDIDAS_PK)
PATRON_AMBIENTE = re.compile(r"(?:niif|datalake|alfa)[-_](dev|qa|prd|prod)(?=[-_/.]|$)|[-_](dev|qa|prd|prod)-assets|/(dev|qa|prd|prod)/", re.I)
PERMISOS_BRONCE_CEDIDAS = {
    f"niif-{ENV}-extraccion-estandar-primas-cedidas": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
    f"niif-{ENV}-val-tecnica-emisiones": ["s3:GetObject"],
    f"niif-{ENV}-remediacion-estandar": ["s3:GetObject"],
    f"niif-{ENV}-silver-primas-cedidas": ["s3:GetObject"],
}
FECHA_HUELLAS = "2026-12-30"
HUELLAS_PAQUETES = {
    "extraccion-estandar-emisiones": ("c3024d671e8ad3e3", 45, "730acac771fe22d6", 35),
    "val-tecnica-emisiones": ("06a7e80c96d0fc80", 21, "730acac771fe22d6", 35),
    "silver-vida": ("1bda8bf08be0ea36", 34, "81304db7705a5166", 30),
    "silver-generales": ("1bda8bf08be0ea36", 34, "81304db7705a5166", 30),
    "silver-satelites": ("1bda8bf08be0ea36", 34, "81304db7705a5166", 30),
    "preparacion-reutilizables-emisiones": ("b1164a22d6f08a9e", 24, "730acac771fe22d6", 35),
    "extraccion-estandar-primas-cedidas": ("56eb49cb0b692cb6", 39, "730acac771fe22d6", 35),
    "silver-primas-cedidas": ("12ed4d5119ee7f45", 22, "730acac771fe22d6", 35),
    "remediacion-estandar": ("c4f82dbd0287b2a6", 23, "730acac771fe22d6", 35),
    "scd": ("efb26e4470b7eaeb", 27, "730acac771fe22d6", 35),
    "val-tecnica": ("88be8f7ae00a71ac", 24, "730acac771fe22d6", 35),
}
HUELLAS_SCRIPTS = {
    "extraccion_estandar_emisiones.py": "afd594b05c6ba1f9",
    "validacion_tecnica_emisiones.py": "c0e101fc5feec3c9",
    "silver_generales.py": "3cfb2b80e0b9dcd5",
    "silver_satelites.py": "028e112a2275ee71",
    "silver_vida.py": "f470753b00f4d67b",
    "extraccion_estandar_cedidas.py": "369f9ba024e6034f",
    "reutilizables_emisiones.py": "dcfe032d9e17f2db",
    "validacion_tecnica_cedidas.py": "81e0f64a4e39bcce",
    "silver_primas_cedidas.py": "47666122b132fe4e",
    "remediacion_estandar.py": "1226737eb2147d2c",
    "scd.py": "f685900b656c4c7b",
    "validacion_tecnica.py": "4e5bf1512a9d4041",
}
CONFIGURADORA = f"niif-{ENV}-configuration-general"
HUELLAS_CONFIGURADORA = {"niif_configuration": ("d96e65aa668e5228", 31), "niif_glue_common": ("730acac771fe22d6", 35)}
HUELLAS_CNF = {
    ("MALLA#PCR_VIDA", "CICLO#001"): {"nucleoComun": "5d71455215e825d0", "ciclos": "f4909f2319b4eeed", "__quitar": ["universos"]},
    ("MALLA#PCR_VIDA", "EXTRACCION"): {"controlExtraccion": "ff38ece60da44a2d"},
    ("MALLA#GENERALES", "CICLO#001"): {"nucleoComun": "97f6fd3b3403a068", "ciclos": "0b86b54abbcf5f71", "__quitar": ["ajuste_rrc_iva_comision", "universos"]},
    ("MALLA#GENERALES", "EXTRACCION"): {"controlExtraccion": "168db5f1f1b59097"},
    ("MALLA#GENERALES", "SCD"): {"columnasCambio": "f0b9cb7e3e581b50"},
    ("MALLA#SATELITES", "CICLO#001"): {"nucleoComun": "5d71455215e825d0", "ciclos": "fae6292577fbabd3", "__quitar": ["ajuste_rrc_iva_comision", "universos"]},
    ("MALLA#SATELITES", "EXTRACCION"): {"controlExtraccion": "9fea066fe8dbd95a"},
    ("MALLA#PRIMAS_CEDIDAS", "EXTRACCION"): {"config": "e257dd712ec378c2"},
    ("MALLA#PRIMAS_CEDIDAS", "PREPARACION_REUTILIZABLES"): {"tipoRegistro": "5918449c5a103c96", "activo": "b5bea41b6c623f7c",
                                                           "archivoActivoUri": "4c67b496a25fa29b", "config": "c5bbe9a9d6d38a03"},
    ("MALLA#PRIMAS_CEDIDAS", "SILVER"): {"config": "fa5f6e1e514fe67b"},
    ("MALLA#PRIMAS_CEDIDAS", "VALIDACION"): {"config": "1fd315f58a9c4c58"},
    ("MALLA#PRIMAS_CEDIDAS", "SCD"): {"config": "e56c0b2d9897cf81"},
}
HUELLA_CARGADOR_CNF = "31550abe205cc696"
IDENTIFICADOR_DANADO = re.compile(r"[A-Z0-9]{2,}(?:dev|qa|prd|prod)[A-Z0-9]{2,}")
COLUMNAS_CON_AMBIENTE = ("RUD_ISINHERITE{env}ENT", "IOD_ISINHERITE{env}ENT", "COD_ISINHERITE{env}ENT", "DOCUMENTOIDENTIDAD{env}ALUE")
AMBIENTE_ACEPTADO = {m for n in COLUMNAS_CON_AMBIENTE for m in IDENTIFICADOR_DANADO.findall(n.replace("{env}", ENV))}
ARGUMENTOS_OBLIGATORIOS = {
    "PreparacionSilver_PCR_VIDA": ["--RUTA_CONFIG_SILVER", "--RUTA_PARAMETROS_EXTRACCION"],
    "PreparacionSilver_GENERALES": ["--RUTA_CONFIG_SILVER", "--RUTA_CONFIG_SCD", "--RUTA_PARAMETROS_EXTRACCION"],
    "PreparacionSilver_SATELITES": ["--RUTA_CONFIG_SILVER", "--RUTA_PARAMETROS_EXTRACCION"],
    "Remediacion_PCR_VIDA": ["--RUTA_CONFIG_REMEDIACION", "--RUTA_PARAMETROS_EXTRACCION"],
    "Remediacion_GENERALES": ["--RUTA_CONFIG_REMEDIACION", "--RUTA_PARAMETROS_EXTRACCION"],
    "Remediacion_SATELITES": ["--RUTA_CONFIG_REMEDIACION", "--RUTA_PARAMETROS_EXTRACCION"],
    "GoldSCD_PCR_VIDA": ["--RUTA_CONFIG_SCD", "--RUTA_PARAMETROS_EXTRACCION"],
    "GoldSCD_GENERALES": ["--RUTA_CONFIG_SCD", "--RUTA_PARAMETROS_EXTRACCION"],
    "GoldSCD_SATELITES": ["--RUTA_CONFIG_SCD", "--RUTA_PARAMETROS_EXTRACCION"],
    "ValidacionTecnica": ["--RUTA_CONFIG_VALIDACION"],
    "Remediacion": ["--RUTA_ORIGEN_REMEDIACION", "--RUTA_DESTINO_REMEDIACION", "--RUTA_PARAMETROS_EXTRACCION"],
    "PreparacionSilver": ["--RUTA_CONFIG", "--RUTA_PARAMETROS_EXTRACCION"],
    "GoldSCD": ["--RUTA_CONFIG_SCD", "--RUTA_PARAMETROS_EXTRACCION"],
}
CARPETA_VIEJA_PCR_VIDA = f"s3://{ASSETS}/pcr_vida/"
CASOS_GOLD = {
    "pcr_vida": ("EMISIONES", "GoldSCD_PCR_VIDA", f"s3://{ASSETS}/pcr-vida/parametros_extraccion.json"),
    "generales": ("EMISIONES", "GoldSCD_GENERALES", f"s3://{ASSETS}/generales/parametros_extraccion.json"),
    "satelites": ("EMISIONES", "GoldSCD_SATELITES", f"s3://{ASSETS}/satelites/parametros_extraccion.json"),
    "primas_cedidas": ("CEDIDAS", "GoldSCD", f"s3://{ASSETS}/primas-cedidas/parametros_extraccion.json"),
}
COLUMNAS_TECNICAS_SCD = ("FEC_INI_VIG_REG", "FEC_FIN_VIG_REG", "VRS_REG", "ACT_REG", "HASH")
RANGO_ENTERO = {"tinyint": 1, "smallint": 2, "int": 3, "bigint": 4}
DIGITOS_ENTERO = {"tinyint": 3, "smallint": 5, "int": 10, "bigint": 20}
RANGO_FLOTANTE = {"float": 1, "double": 2}
EXACTO_EN_DOUBLE = {"tinyint", "smallint", "int", "float"}
FECHA_ESQUEMAS = "2026-12-21"
ESQUEMAS_SILVER = {"generales":{"agente":"string","ano_construcion_edificio":"string","asegurado":"string","caso_uso":"string","ciudad_inmueble":"string","ciudad_tom":"string","cod_ciudad_inmueble":"string","cod_departamento_inmueble":"string","cod_divipol_municipio":"string","cod_tipo_estructura_bien":"string","cod_unidad_negocio":"string","cod_zona_sismica":"string","codigo_compania":"string","codigo_producto":"string","codigo_ramo":"string","codigo_sucursal":"string","comision_intermediario_inc":"decimal(37,8)","comision_intermediario_terr":"decimal(37,8)","comision_neta_alfa":"decimal(37,8)","comision_neta_vida":"decimal(37,8)","comision_tarjetacr":"decimal(37,8)","comision_tarjetacr_vida":"decimal(37,8)","comision_total_interincter":"decimal(37,8)","compania":"string","contrib_bomberos_hogar":"decimal(37,8)","contrib_bomberos_incendio":"decimal(37,8)","contrib_bomberos_terremoto":"decimal(37,8)","costo_recaudacion":"decimal(37,8)","costo_recaudacion_inc":"decimal(37,8)","costo_recaudacion_respcivil":"decimal(37,8)","costo_recaudacion_terr":"decimal(37,8)","costo_recaudacion_vida":"decimal(37,8)","departamento_inmueble":"string","departamento_tom":"string","descripcion_evento":"string","detalle_mascota":"string","direccion_inmueble":"string","direcion_tom":"string","edad_mascota":"string","email_tomador":"string","estado_acuerdo":"string","estado_poliza":"string","fecha_final_pol":"timestamp","fecha_final_proyecto":"string","fecha_final_ur":"timestamp","fecha_incial_pol":"timestamp","fecha_inicial_proyecto":"string","fecha_inicial_ur":"timestamp","fecha_proceso":"timestamp","fechaemision":"timestamp","fechafin_acuerdo":"string","fechaini_acuerdo":"string","frecuencia_pago":"string","genero_mascota":"string","id_ejecucion":"string","idacuerdo":"decimal(19,0)","identif_asegurado":"string","identifica_pagador_maestro":"string","identificacion_empleador":"string","identificacion_pagador":"string","identificacion_tomador":"string","idpoliza":"decimal(19,0)","idproducto":"decimal(19,0)","informacion_pagador_maestro":"string","iva_comision_intermediario":"decimal(38,10)","iva_costo_recaudacion":"decimal(37,8)","iva_costo_recaudacion_vida":"decimal(37,8)","iva_costo_recaudo_inc":"decimal(37,8)","iva_costo_recaudo_provinc":"decimal(37,8)","iva_costo_recaudo_provterr":"decimal(37,8)","iva_costo_recaudo_rescivil":"decimal(37,8)","iva_costo_recaudo_terr":"decimal(37,8)","iva_prima_anulada_mascotas":"decimal(37,8)","iva_prima_asistencia":"decimal(37,8)","iva_prima_bancaseg":"decimal(37,8)","iva_prima_incendio":"decimal(37,8)","iva_prima_provincendio":"decimal(37,8)","iva_prima_provrespcivil":"decimal(37,8)","iva_prima_provterremoto":"decimal(37,8)","iva_prima_repcivil":"decimal(37,8)","iva_prima_responsabilidad":"decimal(37,8)","iva_prima_sustraccion":"decimal(37,8)","iva_prima_terremoto":"decimal(37,8)","iva_prima_total":"decimal(37,8)","linea_credito":"string","lote_cargue_id":"bigint","moneda_acuerdo":"string","nombre_acuerdo":"string","nombre_edificio":"string","nombre_empleador":"string","nombre_mascota":"string","nro_operacion":"decimal(19,0)","nro_operacion_factura":"string","nro_operacion_pol":"decimal(19,0)","nro_poliza":"string","numero_credito":"string","numero_pisos":"string","numero_poliza_matriz":"string","origen_dato":"string","pagador":"string","periodo_fechaemision":"string","periodo_gracia":"string","periodo_negocio":"string","porc_comis_reaseguro":"string","porc_comis_reaseguro_vda":"string","porc_comis_recaudo":"string","prima":"decimal(37,8)","prima_asistencia":"decimal(37,8)","prima_incendio":"decimal(37,8)","prima_respcivil":"decimal(37,8)","prima_responsabilidad":"decimal(37,8)","prima_sustraccion":"decimal(37,8)","prima_terremoto":"decimal(37,8)","prima_vida":"decimal(37,8)","producto":"string","ramo":"string","raza_mascota":"string","sucursal":"string","suma_asegurada_periodo":"decimal(37,8)","telefono_tomador":"string","tipo_estructura_bien":"string","tipo_identif_asegurado":"string","tipo_inmueble":"string","tipo_mascota":"string","tipo_poliza":"string","tipo_produccion":"string","tomador":"string","unidad_negocio":"string","unidad_riesgo":"string","valor_anticipo":"string","valor_comision_reaseguro":"string","valor_comision_reaseguro_vda":"string","valor_neto_reaseguro":"decimal(37,8)","valor_neto_reaseguro_vida":"decimal(37,8)","vigencia_tecnica":"string"},"pcr_vida":{"acuerdo":"string","agente":"string","agreement_dcoid":"decimal(19,0)","asegurado":"string","caso_uso":"string","ciudad_asegurado":"string","cod_ciudad":"string","cod_departamento":"string","codigo_ciudad":"string","codigo_compania":"string","codigo_departamento":"string","codigo_divipola_municipio":"string","codigo_producto":"decimal(38,0)","codigo_ramo":"string","codigo_sucursal":"string","codigo_unidad_negocio":"string","comision":"decimal(38,10)","compania":"string","costo_recaudo":"decimal(38,10)","departamento_asegurado":"string","desc_ciudad":"string","desc_departamento":"string","descripcion_evento":"string","direccion_aseguado":"string","direccion_asegurado":"string","edad_aseguado":"string","edad_asegurado":"string","estado_poliza":"decimal(10,0)","evento_policydco":"string","factor_vida":"string","fecha_desembolso":"string","fecha_emision":"timestamp","fecha_final_pol":"timestamp","fecha_final_ur":"timestamp","fecha_incial_pol":"timestamp","fecha_inicial_pol":"timestamp","fecha_inicial_ur":"timestamp","fecha_nacer_asegurado":"string","fecha_nacimiento_asegurado":"string","fecha_proceso":"timestamp","fechafin_acuerdo":"timestamp","fechaini_acuerdo":"timestamp","frecuencia_pago":"string","id_ejecucion":"string","id_evento_dco":"decimal(19,0)","id_prepoliza":"decimal(19,0)","id_tipo_evento":"decimal(19,0)","idacuerdo":"decimal(19,0)","identificacion_asegurado":"string","identificacion_tomador":"string","idpoliza":"decimal(19,0)","idproducto":"decimal(19,0)","iva_costo_recaudo":"decimal(38,10)","linea_credito":"string","linea_credito_nego":"string","lote_cargue_id":"bigint","moneda_acuerdo":"string","nombre_acuerdo":"string","nro_operacion":"decimal(19,0)","nro_poliza":"string","numero_credito":"string","pagador_maestro":"string","periodo_negocio":"string","periodo_operacion":"string","pidentaseg":"string","pnomaseg":"string","prepolicy_pk":"decimal(38,0)","prepolicy_static":"decimal(38,0)","prima":"decimal(38,10)","producto":"string","producto_del_acuerdo":"string","ptipidentaseg":"string","ramo":"string","risk_dcoid":"decimal(19,0)","rsa_policyid":"decimal(19,0)","sucursal":"string","tipo_identificacion_asegurado":"string","tipo_poliza":"string","tipo_produccion":"string","tomador":"string","unidad_negocio":"string","unidad_riesgo":"decimal(19,0)","valor_asegurado":"decimal(38,10)"},"primas_cedidas":{"cod_acuerdo":"decimal(19,0)","cod_clase_reasegurador":"string","cod_compania":"string","cod_componente":"decimal(19,0)","cod_contrato":"decimal(19,0)","cod_frecuencia_pago":"string","cod_linea_credito":"string","cod_moneda":"string","cod_producto":"string","cod_ramo_contable":"string","cod_ramo_tecnico":"string","cod_sucursal":"string","cod_tipo_poliza":"string","cod_tipo_produccion":"string","cod_unidad_negocio":"string","comision_reaseguro":"decimal(38,10)","comision_reaseguro_cp":"decimal(38,10)","comision_reaseguro_ex":"decimal(38,10)","comision_reaseguro_fc":"decimal(38,10)","des_acuerdo":"string","des_clase_reasegurador":"string","des_contrato":"string","des_frecuencia_pago":"string","des_linea_credito":"string","des_moneda":"string","des_tipo_poliza":"string","des_tipo_produccion":"string","des_unidad_negocio":"string","fe_fin_acuerdo":"timestamp","fe_inicio_acuerdo":"timestamp","fe_operacion":"timestamp","fecha_preparacion":"timestamp","id_ejecucion":"string","libre_prima_cedida":"decimal(38,10)","libre_prima_cedida_cp":"decimal(38,10)","libre_prima_cedida_ex":"decimal(38,10)","libre_prima_cedida_fc":"decimal(38,10)","lote_cargue_id":"string","nom_compania":"string","nom_producto":"string","nom_ramo_contable":"string","nom_ramo_tecnico":"string","nom_sucursal":"string","nom_tercero":"string","num_documento_tercero":"string","operacion":"decimal(19,0)","periodo_negocio":"string","poliza_matriz":"string","porcentaje_participacion":"decimal(5,4)","pr_operacion":"int","prima_cedida":"decimal(38,10)","prima_cedida_cp":"decimal(38,10)","prima_cedida_ex":"decimal(38,10)","prima_cedida_fc":"decimal(38,10)","reinsuranceoperationdetailid":"decimal(19,0)","retencion_fuente":"decimal(38,10)","retencion_fuente_cp":"decimal(38,10)","retencion_fuente_ex":"decimal(38,10)","retencion_fuente_fc":"decimal(38,10)","tipo_contrato":"string","tipo_documento_tercero":"string","universo":"string","valor_asegurado_cp":"decimal(24,2)","valor_asegurado_ex":"decimal(24,2)","valor_asegurado_fc":"decimal(24,2)","valor_asegurado_re":"decimal(24,2)","valor_deposito_interes":"decimal(38,10)","valor_deposito_interes_cp":"decimal(38,10)","valor_deposito_interes_ex":"decimal(38,10)","valor_deposito_interes_fc":"decimal(38,10)","valor_deposito_retenido":"decimal(38,10)","valor_deposito_retenido_cp":"decimal(38,10)","valor_deposito_retenido_ex":"decimal(38,10)","valor_deposito_retenido_fc":"decimal(38,10)"},"satelites":{"agente":"string","asegurado":"string","calidad_fuentes":"string","campana":"string","canal_venta":"string","caso_uso":"string","ciudad_asegurado":"string","ciudad_tom":"string","cod_campana":"string","cod_nombre_campana":"string","codigo_compania":"string","codigo_mes_gas":"string","codigo_producto":"string","codigo_ramo":"string","codigo_ramo_contable":"string","codigo_sucursal":"string","codigo_venta":"string","comision_agente":"decimal(38,8)","comision_neta_alfa":"decimal(38,8)","comision_tarjetacr":"decimal(38,8)","compania":"string","costo_recaudacion":"decimal(38,8)","departamento_tom":"string","desc_movimiento":"string","descrip_producto":"string","descrip_venta":"string","descripcion_evento":"string","dire_asegurado":"string","direcion_tom":"string","divipol_asegurado":"string","divipol_tom":"string","dpto_asegurado":"string","dpto_smartflex":"string","edad_mascota":"string","email_asegurado":"string","email_tomador":"string","estado_acuerdo":"string","estado_civil":"string","estado_final_pol":"string","estado_poliza":"string","fecha_efectiva_cancelanu":"string","fecha_final_pol":"timestamp","fecha_final_ur":"timestamp","fecha_incial_pol":"timestamp","fecha_inicial_ur":"timestamp","fecha_mov_cancelanul":"string","fecha_nacer_aseg":"string","fecha_proceso":"timestamp","fechaemision":"timestamp","fechafin_acuerdo":"string","fechaini_acuerdo":"string","frecuencia_pago":"string","gastos_expedicion":"decimal(38,8)","genero":"string","genero_asegurado":"string","genero_mascota":"string","hijos":"string","idacuerdo":"decimal(19,0)","ident_asegurado":"string","identif_asegurado":"string","identificacion_tomador":"string","idpoliza":"decimal(19,0)","idproducto":"decimal(19,0)","informacion_pagador_maestro":"string","iva_comis_age":"decimal(38,10)","iva_costo_recaudacion":"decimal(38,8)","iva_prima":"decimal(38,8)","job_run_id":"string","linea_credito":"string","llave_integral_prod":"string","localida_smartflex":"string","moneda_acuerdo":"string","monto_asegurado":"decimal(38,8)","motivo_cancelanul":"string","motivocancelacion":"string","nombre_acuerdo":"string","nombre_campana":"string","nombre_mascota":"string","nombre_mascota_dos_exequias":"string","nro_operacion":"decimal(19,0)","nro_operacion_pol":"decimal(19,0)","nro_poliza":"string","numero_contrato":"string","numero_credito":"string","numero_pol_gas":"string","numero_poliza_matriz":"string","origen_dato":"string","periodo_emision":"string","periodo_negocio":"string","plan_gasera":"string","porc_comis_agente":"string","porc_comis_reaseguro":"string","porc_comis_recaudo":"string","porc_part_agente":"string","prima":"decimal(38,8)","prima_anual":"decimal(38,8)","prima_mensual":"decimal(38,8)","primera_vig_dsd_pol":"timestamp","producto":"string","producto_del_acuerdo":"string","promotor":"string","ramo":"string","ramo_contable":"string","raza_mascota":"string","retefte_agente":"decimal(38,10)","reteica_agente":"decimal(38,10)","retiva_agente":"decimal(38,10)","sponsor":"string","sucursal":"string","suma_aseg_exeq_aux_repatria":"decimal(38,8)","suma_aseg_exeq_muerte":"decimal(38,8)","suma_asegurada_periodo":"decimal(38,8)","tel_asegurado":"string","telefono_tomador":"string","tip_ident_asegurado":"string","tipo_asegurado":"string","tipo_mascota":"string","tipo_mascota_dos_exequias":"string","tipo_negocio":"string","tipo_poliza":"string","tipo_produccion":"string","tomador":"string","unidad_negocio":"string","unidad_riesgo":"string","valor_comision_reaseguro":"decimal(38,10)","valor_comision_reaseguro_ap":"decimal(38,8)","valor_comision_reaseguro_exe":"decimal(38,8)","valor_neto_reaseguro_":"decimal(38,8)","vigencia_tecnica":"string","vlr_asegurado_aux_repatriacion":"decimal(38,8)"}}
JOBS_ESCRIBEN_PARAMETROS = {f"niif-{ENV}-{j}" for j in ("val-tecnica-emisiones", "remediacion-estandar", "scd", "silver-vida", "silver-generales", "silver-satelites", "silver-primas-cedidas")}
BRONCE_CEDIDAS_ANTERIOR = f"s3://alfa-datalake-{ENV}-bronce/niif/ACSELE/acsele_alfa"
PARAMETROS_CEDIDAS = f"s3://{ASSETS}/primas-cedidas/parametros_extraccion.json"
ERRORES_CONOCIDOS = [
    ("PRD 26-nov: el horario llamaba a una lambda que no existe", ["CONFIGURADORES_JSON", "CONFIGURADOR_GENERAL", "puede invocar", ": llama a "]),
    ("PRD: ambiente 'prod' en vez de 'prd' en la configuradora", ["ambientes sin 'prod'"]),
    ("DEV 27-nov: ModuleNotFoundError por job sin --extra-py-files", ["tiene --extra-py-files"]),
    ("DEV 9-dic: LAUNCH ERROR por script o paquete que no existe", ["no se pudo leer el script", "el script publicado importa", "el rol puede leer el script"]),
    ("DEV 18-dic: modulos.zip sin un paquete o con codigo viejo", ["el paquete trae", "igual al codigo esperado"]),
    ("Glue reserva JOB_RUN_ID", ["JOB_RUN_ID"]),
    ("QA 11-dic: IVA/RRC a medias (6 tablas que la extraccion no bajaba)", ["6 tablas del IVA", "iva_"]),
    ("QA 11-dic: reemplazo de ambiente que dano nombres de columnas (RUD_ISINHERITEqaENT)", ["nombres de columnas sin danar"]),
    ("QA 11-dic y DEV 21-dic: parametros_extraccion.json de Emisiones con un lote viejo", ["los 3 contratos de Emisiones"]),
    ("QA 11-dic: la remediacion descartaba tablas REUSED / lotes ausentes", ["standard_remediation igual"]),
    ("QA 11-dic: reutilizables sin permiso de escritura y leyendo rutas que nadie escribe", ["reutilizables"]),
    ("DEV 7-dic: el firewall corta Oracle a los 60 min (sonda) y tope de sesiones", ["/EXTRACCION: igual a la configuracion entregada", "max_sesiones_oracle"]),
    ("DEV 20-dic: extraccion de Cedidas cortada por el tiempo maximo", ["tiempo maximo"]),
    ("DEV 20-dic: Bronce compartido Emisiones/Cedidas (Conflicting directory structures)", ["Bronce separado", "Bronce: la extraccion escribe", "sin lotes de Cedidas"]),
    ("QA 23-dic: dos lotes en el Bronce propio de Cedidas (Conflicting directory structures en la remediacion)", ["Bronce propio de Cedidas"]),
    ("DEV 21-dic: parametros de Cedidas con rutas de la base anterior", ["parametros_extraccion.json de Cedidas"]),
    ("DEV 21-dic: cnf-mallas con la ruta anterior y S3 con la nueva", ["igual a la configuracion entregada", "valor por valor", "no es igual a cnf-mallas"]),
    ("DEV 21-dic: permisos de los roles sobre la base nueva de Cedidas", ["permisos: "]),
    ("IaC: --EJECUCION_ID y el ID de la ejecucion en todas las tareas", ["--EJECUCION_ID", "idEjecucion", "ejecucionId"]),
    ("IaC: argumentos obligatorios de cada tarea (QA: Silver Generales sin --RUTA_CONFIG_SCD)", ["argumentos obligatorios"]),
    ("IaC: los roles pueden leer y escribir las rutas que reciben", ["puede leer y escribir"]),
    ("QA 23-dic: validacion tecnica de Cedidas sin s3:GetObject sobre parametros_extraccion.json (ruta dentro de su configuracion)", ["rutas de su configuracion"]),
    ("IaC: JSON de configuracion que reciben las tareas", ["es JSON valido"]),
    ("Pymes (55139) no entra en esta entrega", ["Pymes"]),
    ("Crawler de Bronce sin la base de Cedidas", ["crawler-bronze cubre"]),
    ("Contrato de extraccion de Cedidas 4.0 ('fuente')", ["usa 'fuente'", "version 4.0"]),
    ("Conexion a Oracle de los jobs", ["conexion "]),
    ("Ejecuciones en paralelo por encima del limite del job", ["veces en paralelo"]),
    ("DEV 27-nov: dos programadores leen el stream de programaciones", ["stream de niif-"]),
    ("DEV: LAUNCH ERROR Invalid input to --conf", ["--conf"]),
    ("Metricas NIIF17/* en los roles", ["PutMetricData"]),
    ("La configuradora puede publicar los JSON de Cedidas", ["configuradora puede"]),
    ("Carpeta vieja pcr_vida/ en assets", ["carpeta vieja pcr_vida/"]),
    ("DEV 19-dic y QA 21-dic: Gold con tipos incompatibles con el Silver nuevo (ESQUEMA_INCOMPATIBLE)", ["tipos compatibles con el Gold"]),
    ("DEV 19-dic: el Silver no trae llaves o columnas de cambio del SCD", ["llaves y columnas de cambio"]),
    ("Catalogo de Gold desactualizado frente a los archivos", ["el catalogo de", "no tiene archivos; el SCD"]),
]
FUERA_DEL_SCRIPT = [
    "Redrive no relanza el paso fallido: completar Cedidas con 'reparar cedidas <paso>'",
    "Alguien sube a mano versiones viejas de los JSON: se ve en 'los 3 contratos de Emisiones' y en 'parametros_extraccion.json de Cedidas'",
    "Freno del SCD (mas del 20 % apagado): se ve al ejecutar en el paso GoldSCD",
    "La DBA corta sesiones de Oracle de mas de 2 h y el permiso SELECT sobre V$SESSION: se ven en los logs de la extraccion",
]
TIEMPO_MAXIMO_EXTRACCION = 2880
JOBS_EXTRACCION = (f"niif-{ENV}-extraccion-estandar-emisiones", f"niif-{ENV}-extraccion-estandar-primas-cedidas")
GRUPO_HORARIOS = f"niif-{ENV}-programacion-configuradores"
MANAGER_PROGRAMACION = f"niif-{ENV}-manager-configuration"
ROL_HORARIOS = f"niif-{ENV}-scheduler-configuradores-role"
MALLAS_PROGRAMADAS = ("EMISIONES", "PRIMAS_CEDIDAS")

fallas, avisos, registro = [], [], []
s3 = boto3.client("s3")
glue = boto3.client("glue")
iam = boto3.client("iam", config=Config(retries={"max_attempts": 10, "mode": "adaptive"}))
sfn = boto3.client("stepfunctions")
logs = boto3.client("logs")
lam = boto3.client("lambda")
horarios = boto3.client("scheduler")
ddb = boto3.resource("dynamodb")
cuenta = boto3.client("sts").get_caller_identity()["Account"]


def resultado(ok, texto):
    print(("  OK     " if ok else "  FALTA  ") + texto)
    registro.append(("OK" if ok else "FALTA", texto))
    if not ok:
        fallas.append(texto)
    return ok


def aviso(texto):
    print("  AVISO  " + texto)
    registro.append(("AVISO", texto))
    avisos.append(texto)


roles_de_jobs, decisiones_vistas, json_revisados = {}, {}, set()


def arn_de_rol(job):
    if job not in roles_de_jobs:
        rol = glue.get_job(JobName=job)["Job"]["Role"]
        roles_de_jobs[job] = rol if rol.startswith("arn:") else iam.get_role(RoleName=rol.split("/")[-1])["Role"]["Arn"]
    return roles_de_jobs[job]


def permitido(arn, accion, uri, carpeta=False):
    bucket, key = partes(uri)
    key = key.rstrip("/") + "/" if carpeta else key
    clave = (arn, accion, bucket, key)
    if clave not in decisiones_vistas:
        if accion == "s3:ListBucket":
            obtenida = decisiones(arn, [accion], f"arn:aws:s3:::{bucket}", key)
        else:
            obtenida = decisiones(arn, [accion], f"arn:aws:s3:::{bucket}/{key}{'prueba.parquet' if carpeta else ''}")
        decisiones_vistas[clave] = obtenida.get(accion)
    return decisiones_vistas[clave] == "allowed"


RUTAS_DE_ESCRITURA = ("salida", "destino", "control", "intermedi", "trazabilidad")
RUTAS_DE_LECTURA_Y_ESCRITURA = ("ruta_gold", "ruta_respaldo", "bronze_base", "bronze_comun")


def rutas_en(nodo, camino=""):
    if isinstance(nodo, dict):
        for clave, valor in nodo.items():
            yield from rutas_en(valor, f"{camino}.{clave}" if camino else str(clave))
    elif isinstance(nodo, list):
        for valor in nodo:
            yield from rutas_en(valor, camino)
    elif isinstance(nodo, str) and nodo.startswith("s3://"):
        yield camino, nodo


def pedidos_de_configuracion(job, config):
    pedidos = set()
    for camino, uri in rutas_en(config):
        ruta = con_ambiente(uri).split("{", 1)[0]
        if len(ruta.split("/")) < 4:
            continue
        carpeta = not ruta.endswith(".json")
        clave = camino.lower()
        if ruta.endswith("parametros_extraccion.json"):
            pedidos.add(("s3:GetObject", ruta, False))
            if job in JOBS_ESCRIBEN_PARAMETROS:
                pedidos.add(("s3:PutObject", ruta, False))
        elif any(p in clave for p in RUTAS_DE_LECTURA_Y_ESCRITURA):
            pedidos.update({("s3:GetObject", ruta, carpeta), ("s3:PutObject", ruta, carpeta)})
        elif any(p in clave for p in RUTAS_DE_ESCRITURA):
            pedidos.add(("s3:PutObject", ruta, carpeta))
        else:
            pedidos.add(("s3:GetObject", ruta, carpeta))
    return sorted(pedidos)


def revisar_acceso(origen, arn, pedidos):
    negados = []
    try:
        for accion, uri, carpeta in pedidos:
            acciones = [accion, "s3:ListBucket"] if accion == "s3:GetObject" and carpeta else [accion]
            negados += [f"{a} {uri}" for a in acciones if not permitido(arn, a, uri, carpeta)]
    except Exception as error:
        codigo = getattr(error, "response", {}).get("Error", {}).get("Code", "")
        return resultado(False, f"{origen}: no se pudieron simular los permisos ({type(error).__name__} {codigo})")
    return resultado(not negados, f"{origen} ({arn.split('/')[-1]}) puede leer y escribir lo que recibe ({len(pedidos)} rutas)"
                     + (f" | negado {negados[:6]} (pedir el permiso en la IaC)" if negados else ""))


def danados(objeto):
    return sorted(set(IDENTIFICADOR_DANADO.findall(json.dumps(objeto, ensure_ascii=False))) - AMBIENTE_ACEPTADO)


def con_ambiente_aceptado(objeto):
    return sorted(set(IDENTIFICADOR_DANADO.findall(json.dumps(objeto, ensure_ascii=False))) & AMBIENTE_ACEPTADO)


def revisar_json_s3(origen, uri):
    if uri in json_revisados:
        return None
    json_revisados.add(uri)
    try:
        contenido = json_s3(uri)
    except Exception as error:
        resultado(False, f"{origen}: {uri} es JSON valido ({type(error).__name__})")
        return None
    resultado(True, f"{origen}: {uri} es JSON valido")
    revisar_ambiente(uri, contenido)
    malos = danados(contenido)
    resultado(not malos, f"{uri}: nombres de columnas sin danar por un reemplazo de ambiente" + (f" | {malos[:5]}" if malos else ""))
    aceptadas = con_ambiente_aceptado(contenido)
    if aceptadas:
        resultado(True, f"{uri}: columnas con el ambiente {ENV} como estan en Git con {{env}} {aceptadas}")
    return contenido


def conf_mal_formado(valor):
    partes_conf = [p.strip() for p in re.split(r"\s+--conf\s+", str(valor).strip()) if p.strip()]
    return [p for p in partes_conf if "=" not in p or p.startswith("-") or " " in p.split("=", 1)[0]]


def tipo_decimal(tipo):
    encontrado = re.fullmatch(r"decimal\((\d+),(\d+)\)", tipo)
    return (int(encontrado.group(1)), int(encontrado.group(2))) if encontrado else None


def amplia(origen, destino):
    if origen == destino:
        return True
    if origen in RANGO_ENTERO and destino in RANGO_ENTERO:
        return RANGO_ENTERO[origen] <= RANGO_ENTERO[destino]
    if origen in RANGO_FLOTANTE and destino in RANGO_FLOTANTE:
        return RANGO_FLOTANTE[origen] <= RANGO_FLOTANTE[destino]
    if destino == "double":
        return origen in EXACTO_EN_DOUBLE
    decimal_destino = tipo_decimal(destino)
    if decimal_destino is not None:
        precision, escala = decimal_destino
        if origen in DIGITOS_ENTERO:
            return precision - escala >= DIGITOS_ENTERO[origen]
        decimal_origen = tipo_decimal(origen)
        if decimal_origen is not None:
            return escala >= decimal_origen[1] and precision - escala >= decimal_origen[0] - decimal_origen[1]
        return False
    return origen == "date" and destino == "timestamp"


def columnas_de_datos(esquema):
    return {n.lower(): t.lower().replace(" ", "") for n, t in esquema.items() if n.upper() not in COLUMNAS_TECNICAS_SCD}


def comparar_tipos(silver, gold):
    s, g = columnas_de_datos(silver), columnas_de_datos(gold)
    incompatibles, ampliaciones = [], []
    for nombre in sorted(set(s) & set(g)):
        if s[nombre] == g[nombre]:
            continue
        if amplia(g[nombre], s[nombre]) or amplia(s[nombre], g[nombre]):
            ampliaciones.append(f"{nombre} {g[nombre]}->{s[nombre]}")
        else:
            incompatibles.append(f"{nombre}: Gold {g[nombre]}, Silver {s[nombre]}")
    return incompatibles, ampliaciones, sorted(set(s) - set(g)), sorted(set(g) - set(s))


tablas_por_base, fechas_tablas = {}, {}


def esquema_por_ruta(crawler, ruta):
    base = glue.get_crawler(Name=crawler)["Crawler"].get("DatabaseName", "")
    if base not in tablas_por_base:
        tablas_por_base[base] = [t for pagina in glue.get_paginator("get_tables").paginate(DatabaseName=base) for t in pagina["TableList"]]
    ruta = con_ambiente(ruta).rstrip("/")
    candidatas = [t for t in tablas_por_base[base] if (t.get("StorageDescriptor", {}).get("Location") or "").rstrip("/")
                  and (ruta == t["StorageDescriptor"]["Location"].rstrip("/") or ruta.startswith(t["StorageDescriptor"]["Location"].rstrip("/") + "/"))]
    if not candidatas:
        return None, None
    tabla = max(candidatas, key=lambda t: len(t["StorageDescriptor"]["Location"]))
    columnas = tabla["StorageDescriptor"].get("Columns", []) + tabla.get("PartitionKeys", [])
    fechas_tablas[f"{base}.{tabla['Name']}"] = tabla.get("UpdateTime")
    return f"{base}.{tabla['Name']}", {c["Name"]: c["Type"] for c in columnas}


def datos_scd(definiciones, caso):
    flujo_caso, tarea, parametros_uri = CASOS_GOLD[caso]
    if flujo_caso not in definiciones:
        return None, None, None
    _, estados = definiciones[flujo_caso]
    uri_config = con_ambiente(estados.get(tarea, {}).get("Parameters", {}).get("Arguments", {}).get("--RUTA_CONFIG_SCD", ""))
    config = json_s3(uri_config) if uri_config.startswith("s3://") else {}
    try:
        silver = con_ambiente(json_s3(parametros_uri).get("ruta_silver_preparada") or "")
    except Exception:
        silver = ""
    return config, con_ambiente((config.get("salida") or {}).get("ruta_gold", "")), silver


def revisar_tipos_gold(definiciones):
    print(f"\n== 9. Tipos del Silver contra el Gold de cada caso (regla del SCD; ESQUEMAS_SILVER del {FECHA_ESQUEMAS})")
    for caso in CASOS_GOLD:
        try:
            config, ruta_gold, ruta_silver = datos_scd(definiciones, caso)
            if config is None:
                continue
            llaves = config.get("llaves", {}).get("primaria", []) + config.get("llaves", {}).get("apertura", [])
            cambio = config.get("columnas_cambio", {}).get("normales", []) + config.get("columnas_cambio", {}).get("alerta", [])
            esperado = ESQUEMAS_SILVER.get(caso)
            tabla_silver, silver_catalogo = esquema_por_ruta(f"niif-{ENV}-crawler-silver", ruta_silver) if ruta_silver else (None, None)
            if not resultado(bool(esperado), f"{caso}: el script trae el esquema del Silver nuevo (ESQUEMAS_SILVER; se toma con 'dev esquemas')"):
                esperado = silver_catalogo or {}
            elif silver_catalogo is not None:
                inc_s, amp_s, sobran_s, faltan_s = comparar_tipos(silver_catalogo, esperado)
                if inc_s or amp_s or sobran_s or faltan_s:
                    aviso(f"{caso}: el Silver del catalogo ({tabla_silver}) no es el del codigo nuevo (todavia no se ejecuta con el codigo nuevo)"
                          f" | tipos {(inc_s + amp_s)[:4]} | sobran {sobran_s[:4]} | faltan {faltan_s[:4]}")
                else:
                    resultado(True, f"{caso}: el Silver del catalogo ({tabla_silver}) tiene los tipos del codigo nuevo")
            nombres = {n.lower() for n in esperado}
            faltan_llaves = [n for n in llaves + cambio if n.lower() not in nombres]
            resultado(bool(esperado) and not faltan_llaves, f"{caso}: el Silver trae las llaves y columnas de cambio del SCD ({len(llaves)} llaves, {len(cambio)} de cambio)"
                      + (f" | faltan {faltan_llaves[:6]}" if faltan_llaves else ""))
            tabla_gold, gold = esquema_por_ruta(f"niif-{ENV}-crawler-gold", ruta_gold)
            if gold is None:
                resultado(True, f"{caso}: sin Gold en el catalogo para {ruta_gold}; el SCD hace primera carga sin comparar tipos (tipos compatibles con el Gold)")
                continue
            ultimo_gold, fecha_tabla = ultimo_objeto(ruta_gold), fechas_tablas.get(tabla_gold)
            if ultimo_gold and fecha_tabla and ultimo_gold > fecha_tabla:
                aviso(f"{caso}: el catalogo de {tabla_gold} es del {fecha_tabla:%Y-%m-%d %H:%M} y el Gold tiene archivos del {ultimo_gold:%Y-%m-%d %H:%M}:"
                      f" el esquema puede estar desactualizado (ejecutar niif-{ENV}-crawler-gold y volver a verificar)")
            elif ultimo_gold is None:
                resultado(True, f"{caso}: el Gold {ruta_gold} no tiene archivos; el SCD hace primera carga (tipos compatibles con el Gold)")
                continue
            else:
                resultado(True, f"{caso}: el catalogo de {tabla_gold} esta al dia con los archivos del Gold")
            llaves_nuevas = [n for n in llaves if n.lower() in nombres and n.lower() not in {g.lower() for g in gold}]
            respaldo = config.get("politica_formato_anterior") or {}
            if llaves_nuevas and not faltan_llaves:
                if respaldo.get("reemplazar_con_respaldo"):
                    aviso(f"{caso}: el Gold {tabla_gold} tiene el formato anterior (sin {llaves_nuevas}); el SCD lo respalda en"
                          f" {con_ambiente(respaldo.get('ruta_respaldo', ''))} y lo carga de nuevo (tipos compatibles con el Gold)")
                else:
                    resultado(False, f"{caso}: el Gold {tabla_gold} no tiene las llaves {llaves_nuevas} y config_scd no trae politica_formato_anterior"
                              f" (ESQUEMA_INCOMPATIBLE; tipos compatibles con el Gold)")
                continue
            incompatibles, ampliaciones, nuevas, quitadas = comparar_tipos(esperado, gold)
            resultado(not incompatibles, f"{caso}: tipos compatibles con el Gold {tabla_gold}"
                      + (f" | ESQUEMA_INCOMPATIBLE en {len(incompatibles)} columnas {incompatibles[:6]}"
                         f" (reparar con: reparar gold {caso}, que respalda y vacia ese Gold; volver atras: reparar gold-revertir {caso})" if incompatibles else ""))
            if ampliaciones or nuevas or quitadas:
                aviso(f"{caso}: el SCD ajusta el Gold {tabla_gold} (ADVERTENCIA_ESQUEMA_CAMBIADO) | amplia {ampliaciones[:4]} | agrega {nuevas[:4]} | conserva sin dato {quitadas[:4]}")
        except Exception as error:
            codigo = getattr(error, "response", {}).get("Error", {}).get("Code", "")
            resultado(False, f"{caso}: tipos compatibles con el Gold: no se pudo revisar ({type(error).__name__} {codigo})")


def mostrar_esquemas():
    definiciones = {}
    for flujo_caso, nombre in MAQUINAS.items():
        datos = maquina(nombre)
        if datos:
            definiciones[flujo_caso] = (datos, estados_de(json.loads(datos["definition"])))
    salida = {}
    for caso in CASOS_GOLD:
        print(f"\n== {caso}")
        try:
            _, ruta_gold, ruta_silver = datos_scd(definiciones, caso)
            tabla_silver, silver = esquema_por_ruta(f"niif-{ENV}-crawler-silver", ruta_silver) if ruta_silver else (None, None)
            tabla_gold, gold = esquema_por_ruta(f"niif-{ENV}-crawler-gold", ruta_gold) if ruta_gold else (None, None)
            print(f"  Silver {ruta_silver} -> {tabla_silver} | {len(silver or {})} columnas")
            print(f"  Gold   {ruta_gold} -> {tabla_gold} | {len(gold or {})} columnas")
            if silver:
                salida[caso] = {n.lower(): t for n, t in silver.items()}
                if gold:
                    incompatibles, ampliaciones, nuevas, quitadas = comparar_tipos(silver, gold)
                    print(f"  incompatibles {incompatibles}\n  amplia {ampliaciones}\n  agrega {nuevas}\n  solo en Gold {quitadas}")
        except Exception as error:
            print(f"  no se pudo leer ({type(error).__name__})")
    print("\nESQUEMAS_SILVER = " + json.dumps(salida, sort_keys=True, separators=(",", ":")))


def errores_conocidos():
    print("\n== 10. Errores ya vistos en DEV, QA y PRD: revision que los cubre en esta ejecucion")
    for descripcion, patrones in ERRORES_CONOCIDOS:
        hallados = [estado for estado, texto in registro if any(p in texto for p in patrones)]
        if not hallados:
            print(f"  ??     {descripcion}: ninguna revision lo cubrio en esta ejecucion (revisar la salida)")
            continue
        en_falta = hallados.count("FALTA")
        print(f"  {'FALTA' if en_falta else 'OK   '}  {descripcion} ({len(hallados)} revisiones"
              + (f", {en_falta} en FALTA" if en_falta else "") + (f", {hallados.count('AVISO')} avisos" if "AVISO" in hallados else "") + ")")
    print("  No los puede revisar el script; se vigilan al ejecutar:")
    for texto in FUERA_DEL_SCRIPT:
        print(f"    - {texto}")


def con_ambiente(texto):
    return str(texto).replace("${env}", ENV).replace("{env}", ENV)


def partes(uri):
    bucket, _, key = uri[5:].partition("/")
    return bucket, key


def leer_s3(uri):
    bucket, key = partes(uri)
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def json_s3(uri):
    return json.loads(leer_s3(uri).decode("utf-8-sig"))


def existe(uri):
    bucket, key = partes(uri)
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False


def tiene_datos(uri):
    bucket, key = partes(uri)
    try:
        return s3.list_objects_v2(Bucket=bucket, Prefix=key.rstrip("/") + "/", MaxKeys=1).get("KeyCount", 0) > 0
    except Exception:
        return False


def ultimo_objeto(uri):
    bucket, key = partes(uri)
    ultimo = None
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=key.rstrip("/") + "/", PaginationConfig={"MaxItems": 5000}):
        for objeto in pagina.get("Contents", []):
            if ultimo is None or objeto["LastModified"] > ultimo:
                ultimo = objeto["LastModified"]
    return ultimo


def rutas_s3(objeto, encontradas=None):
    encontradas = [] if encontradas is None else encontradas
    if isinstance(objeto, dict):
        for valor in objeto.values():
            rutas_s3(valor, encontradas)
    elif isinstance(objeto, list):
        for valor in objeto:
            rutas_s3(valor, encontradas)
    elif isinstance(objeto, str) and objeto.startswith("s3://"):
        encontradas.append(objeto)
    return encontradas


def textos_zip(contenido):
    with zipfile.ZipFile(io.BytesIO(contenido)) as z:
        nombres = z.namelist()
        codigo = "\n".join(z.read(n).decode("utf-8", "ignore") for n in nombres if n.endswith(".py"))
    return nombres, codigo


def sin_crlf(datos):
    return datos.replace(b"\r\n", b"\n")


def huella(pares):
    calculo = hashlib.sha256()
    for nombre, datos in sorted(pares):
        calculo.update(nombre.encode() + b"\0" + sin_crlf(datos) + b"\0")
    return calculo.hexdigest()[:16], len(pares)


def archivos_de(contenido, carpeta):
    marca = f"{carpeta}/"
    pares = []
    with zipfile.ZipFile(io.BytesIO(contenido)) as z:
        for nombre in z.namelist():
            inicio = 0 if nombre.startswith(marca) else nombre.find("/" + marca) + 1
            if nombre.endswith(".py") and (nombre.startswith(marca) or inicio > 0):
                pares.append((nombre[inicio:], z.read(nombre)))
    return pares


def ambientes_en(objeto, ruta="", hallados=None):
    hallados = [] if hallados is None else hallados
    if isinstance(objeto, dict):
        for clave, valor in objeto.items():
            ambientes_en(valor, f"{ruta}.{clave}" if ruta else str(clave), hallados)
    elif isinstance(objeto, list):
        for posicion, valor in enumerate(objeto):
            ambientes_en(valor, f"{ruta}[{posicion}]", hallados)
    elif isinstance(objeto, str):
        for encontrado in PATRON_AMBIENTE.finditer(objeto):
            ambiente = next(g for g in encontrado.groups() if g).lower()
            if ambiente != ENV:
                hallados.append(f"{ruta or 'valor'}: {encontrado.group(0)}")
    return hallados


def revisar_ambiente(origen, objeto):
    hallados = ambientes_en(objeto)
    return resultado(not hallados, f"{origen}: solo nombra recursos de {ENV}" + (f" | de otro ambiente {hallados[:5]}" if hallados else ""))


def carpetas(bucket, prefijo):
    salida = []
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefijo, Delimiter="/"):
        salida += [p["Prefix"] for p in pagina.get("CommonPrefixes", [])]
    return salida


def lotes_de_cedidas(raiz):
    bucket, prefijo = partes(raiz)
    encontrados = []
    for periodo in carpetas(bucket, prefijo):
        for lote in carpetas(bucket, periodo):
            if s3.list_objects_v2(Bucket=bucket, Prefix=lote + "data/ventana_id=", MaxKeys=1).get("KeyCount", 0):
                encontrados.append(lote[len(prefijo):].rstrip("/"))
    return encontrados


def lotes_por_tabla(base, tablas):
    bucket, prefijo = partes(base.rstrip("/") + "/")
    salida = {}
    for tabla in tablas:
        for periodo in carpetas(bucket, f"{prefijo}{tabla}/"):
            for lote in carpetas(bucket, periodo):
                if s3.list_objects_v2(Bucket=bucket, Prefix=lote, MaxKeys=1).get("KeyCount", 0):
                    salida.setdefault(tabla, []).append(lote[len(prefijo) + len(tabla) + 1:].rstrip("/"))
    return salida


def decisiones(rol, acciones, recurso, prefijo=None):
    contexto = [{"ContextKeyName": "s3:prefix", "ContextKeyValues": [prefijo], "ContextKeyType": "string"}] if prefijo else []
    respuesta = iam.simulate_principal_policy(PolicySourceArn=rol, ActionNames=acciones, ResourceArns=[recurso], ContextEntries=contexto)
    return {e["EvalActionName"]: e["EvalDecision"] for e in respuesta["EvaluationResults"]}


def revisar_permisos_bronce(base, tablas):
    bucket, prefijo = partes(base.rstrip("/") + "/")
    lote = "periodo_negocio=000000/lote_cargue_id=0/data/"
    for job, acciones in PERMISOS_BRONCE_CEDIDAS.items():
        negadas = {}
        try:
            rol = glue.get_job(JobName=job)["Job"]["Role"]
            arn = rol if rol.startswith("arn:") else iam.get_role(RoleName=rol)["Role"]["Arn"]
            for tabla in sorted(tablas):
                obtenidas = decisiones(arn, acciones, f"arn:aws:s3:::{bucket}/{prefijo}{tabla}/{lote}ventana_id=0/prueba.parquet")
                obtenidas.update(decisiones(arn, ["s3:ListBucket"], f"arn:aws:s3:::{bucket}", f"{prefijo}{tabla}/{lote}"))
                for accion in (a for a, d in obtenidas.items() if d != "allowed"):
                    negadas.setdefault(accion, []).append(tabla)
        except Exception as error:
            codigo = getattr(error, "response", {}).get("Error", {}).get("Code", "")
            resultado(False, f"permisos de {job} sobre {base} ({type(error).__name__} {codigo})")
            continue
        detalle = {a: (t if len(t) < len(tablas) else "todas") for a, t in sorted(negadas.items())}
        resultado(bool(tablas) and not negadas,
                  f"permisos: {job} ({arn.split('/')[-1]}) puede {', '.join(sorted(acciones + ['s3:ListBucket']))} en {base}/<tabla>/{lote} ({len(tablas)} tablas)"
                  + (f" | negado {detalle} (pedir el permiso en la IaC)" if negadas else ""))


def numeros_normales(valor):
    if isinstance(valor, dict):
        return {k: numeros_normales(v) for k, v in valor.items()}
    if isinstance(valor, list):
        return [numeros_normales(v) for v in valor]
    if isinstance(valor, (Decimal, float)) and not isinstance(valor, bool):
        return int(valor) if valor == int(valor) else float(valor)
    return valor


def huella_campo(valor):
    texto = json.dumps(numeros_normales(valor), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(re.sub(rf"(?<=[-_/]){ENV}(?=[-_/])", "ENV", texto).encode()).hexdigest()[:16]


def valor_de_fila(fila, campo):
    valor = fila[campo]
    return json.loads(valor, parse_float=Decimal) if campo == "config" and isinstance(valor, str) else valor


def revisar_cnf_entregado(cnf):
    for (pk, sk), campos in HUELLAS_CNF.items():
        fila = cnf.get_item(Key={"PK": pk, "SK": sk}, ConsistentRead=True).get("Item")
        if not resultado(bool(fila), f"cnf-mallas {pk}/{sk} existe"):
            continue
        distintos = [campo for campo, esperada in campos.items() if campo != "__quitar"
                     and (campo not in fila or huella_campo(valor_de_fila(fila, campo)) != esperada)]
        sobran = [campo for campo in campos.get("__quitar", []) if campo in fila]
        resultado(not distintos and not sobran, f"cnf-mallas {pk}/{sk}: igual a la configuracion entregada"
                  + (f" | distinto {distintos}" if distintos else "") + (f" | sobran {sobran}" if sobran else ""))


def diferencias_json(antes, despues, ruta=""):
    if isinstance(antes, dict) and isinstance(despues, dict):
        for clave in sorted({*antes, *despues}):
            if clave not in antes or clave not in despues:
                yield f"{ruta}/{clave}"
            else:
                yield from diferencias_json(antes[clave], despues[clave], f"{ruta}/{clave}")
    elif isinstance(antes, list) and isinstance(despues, list) and len(antes) == len(despues):
        for posicion, (izquierda, derecha) in enumerate(zip(antes, despues)):
            yield from diferencias_json(izquierda, derecha, f"{ruta}[{posicion}]")
    elif antes != despues:
        yield ruta or "/"


def con_marcas_aws(valor):
    texto = json.dumps(numeros_normales(valor), ensure_ascii=False)
    region = boto3.session.Session().region_name or "us-east-1"
    return json.loads(texto.replace("{env}", ENV).replace("{region}", region).replace("{account_id}", cuenta))


def revisar_archivos_cnf():
    carpeta = Path.cwd() / f"cnf-mallas-{ENV}"
    print(f"\n== Archivos de cnf-mallas por cargar ({carpeta})")
    if not resultado((carpeta / "filas").is_dir(), f"existe {carpeta}/filas (descomprimir cnf-mallas-{ENV}.zip en esta carpeta)"):
        return
    cargador = carpeta / "cargar-cnf-mallas.py"
    if resultado(cargador.is_file(), "existe cargar-cnf-mallas.py"):
        texto = cargador.read_bytes().decode("utf-8").replace("\r\n", "\n")
        obtenida = hashlib.sha256(re.sub(rf"(?<=[-_/]){ENV}(?=[-_/])", "ENV", texto).encode()).hexdigest()[:16]
        resultado(obtenida == HUELLA_CARGADOR_CNF, f"cargar-cnf-mallas.py igual al entregado del {FECHA_HUELLAS} ({obtenida}; esperado {HUELLA_CARGADOR_CNF})")
    vistas = set()
    for archivo in sorted((carpeta / "filas").glob("*.json")):
        nombre = archivo.name
        try:
            datos = json.loads(archivo.read_text(encoding="utf-8"), parse_float=Decimal)
        except Exception as error:
            resultado(False, f"{nombre}: JSON valido ({type(error).__name__})")
            continue
        resultado(True, f"{nombre}: JSON valido")
        llave = (datos.get("PK"), datos.get("SK"))
        resultado(datos.get("tabla") == f"niif-{ENV}-cnf-mallas", f"{nombre}: tabla {datos.get('tabla')} (esperada niif-{ENV}-cnf-mallas)")
        esperado = HUELLAS_CNF.get(llave)
        if not resultado(esperado is not None and llave not in vistas, f"{nombre}: fila {llave[0]}/{llave[1]} es de la entrega y no se repite"):
            continue
        vistas.add(llave)
        revisar_ambiente(nombre, numeros_normales(datos))
        asignar = datos.get("asignar") or {}
        campos = {campo: huella for campo, huella in esperado.items() if campo != "__quitar"}
        distintos = sorted(campo for campo, huella in campos.items() if campo not in asignar or huella_campo(asignar[campo]) != huella)
        sobran = sorted(set(asignar) - set(campos))
        quitar_ok = sorted(datos.get("quitar") or []) == sorted(esperado.get("__quitar", []))
        resultado(not distintos and not sobran and quitar_ok, f"{nombre}: contenido igual al entregado del {FECHA_HUELLAS}"
                  + (f" | distinto {distintos}" if distintos else "") + (f" | sobran {sobran}" if sobran else "")
                  + ("" if quitar_ok else f" | quitar {datos.get('quitar')} (esperado {esperado.get('__quitar', [])})"))
    faltan = sorted(f"{pk}/{sk}" for pk, sk in set(HUELLAS_CNF) - vistas)
    resultado(not faltan, f"estan las {len(HUELLAS_CNF)} filas de la entrega" + (f" | faltan {faltan}" if faltan else ""))


def usos_en_paralelo(nodo, conteo=None):
    conteo = {} if conteo is None else conteo
    for estado in nodo.get("States", {}).values():
        if estado.get("Type") == "Parallel":
            por_job = {}
            for rama in estado.get("Branches", []):
                for job in jobs_en_definicion(rama):
                    por_job[job] = por_job.get(job, 0) + 1
            for job, veces in por_job.items():
                conteo[job] = max(conteo.get(job, 0), veces)
        if estado.get("Type") == "Map":
            interno = estado.get("ItemProcessor") or estado.get("Iterator") or {}
            for job in set(jobs_en_definicion(interno)):
                conteo[job] = max(conteo.get(job, 0), int(estado.get("MaxConcurrency") or 0) or 999)
        for rama in estado.get("Branches", []):
            usos_en_paralelo(rama, conteo)
    return conteo


def jobs_en_definicion(nodo):
    salida = []
    for estado in nodo.get("States", {}).values():
        if "glue:startJobRun" in str(estado.get("Resource", "")):
            salida.append((estado.get("Parameters", {}) or {}).get("JobName", ""))
        for rama in estado.get("Branches", []):
            salida += jobs_en_definicion(rama)
        for clave in ("ItemProcessor", "Iterator"):
            if clave in estado:
                salida += jobs_en_definicion(estado[clave])
    return salida


def revisar_conexion(nombre, origen):
    try:
        glue.get_connection(Name=nombre, HidePassword=True)
        resultado(True, f"conexion {nombre} existe ({origen})")
    except Exception as error:
        resultado(False, f"conexion {nombre} ({origen}) no existe o no se pudo leer ({type(error).__name__})")


def revisar_programacion():
    try:
        variables = lam.get_function_configuration(FunctionName=MANAGER_PROGRAMACION).get("Environment", {}).get("Variables", {})
        codigos = [c.strip() for c in variables.get("CODIGOS_MALLA", "").split(",") if c.strip()]
        for malla in MALLAS_PROGRAMADAS:
            resultado(malla in codigos, f"{MANAGER_PROGRAMACION}: CODIGOS_MALLA incluye {malla}")
        resultado(variables.get("CONFIGURADOR_GENERAL") == CONFIGURADORA, f"{MANAGER_PROGRAMACION}: CONFIGURADOR_GENERAL = {variables.get('CONFIGURADOR_GENERAL')} (esperado {CONFIGURADORA})")
        mapa = json.loads(variables.get("CONFIGURADORES_JSON") or "{}")
        otros = {m: mapa[m] for m in MALLAS_PROGRAMADAS if m in mapa and mapa[m] != CONFIGURADORA}
        resultado(not otros, f"{MANAGER_PROGRAMACION}: CONFIGURADORES_JSON no manda Emisiones ni Cedidas a otra lambda" + (f" | {otros}" if otros else ""))
    except Exception as error:
        resultado(False, f"{MANAGER_PROGRAMACION}: no se pudo leer ({type(error).__name__})")
    try:
        nombres = []
        for pagina in horarios.get_paginator("list_schedules").paginate(GroupName=GRUPO_HORARIOS):
            nombres += [h["Name"] for h in pagina.get("Schedules", [])]
        encontrados = {}
        for nombre in nombres:
            horario = horarios.get_schedule(GroupName=GRUPO_HORARIOS, Name=nombre)
            objetivo = horario.get("Target", {})
            try:
                entrada = json.loads(objetivo.get("Input") or "{}")
            except ValueError:
                entrada = {}
            malla = entrada.get("codigoMalla")
            if malla in MALLAS_PROGRAMADAS:
                encontrados.setdefault(malla, []).append((nombre, horario.get("State"), objetivo.get("Arn", "").split(":function:")[-1].split(":")[0]))
        for malla in MALLAS_PROGRAMADAS:
            for nombre, estado, funcion in encontrados.get(malla, []):
                print(f"  horario {nombre} | {malla} | {estado} | llama a {funcion}")
                resultado(funcion == CONFIGURADORA, f"horario {nombre} de {malla}: llama a {funcion} (esperado {CONFIGURADORA})")
            if not encontrados.get(malla):
                aviso(f"{malla}: sin horario en {GRUPO_HORARIOS} (se crea al programar la malla)")
    except Exception as error:
        resultado(False, f"horarios de {GRUPO_HORARIOS}: no se pudieron leer ({type(error).__name__})")
    try:
        rol = iam.get_role(RoleName=ROL_HORARIOS)["Role"]["Arn"]
        funcion = f"arn:aws:lambda:us-east-1:{cuenta}:function:{CONFIGURADORA}"
        decision = decisiones(rol, ["lambda:InvokeFunction"], funcion).get("lambda:InvokeFunction")
        resultado(decision == "allowed", f"{ROL_HORARIOS}: puede invocar {CONFIGURADORA} ({decision})")
    except Exception as error:
        resultado(False, f"{ROL_HORARIOS}: no se pudo revisar ({type(error).__name__})")


def config_de_fila(fila):
    config = fila.get("config")
    if isinstance(config, str):
        config = json.loads(config)
    return json.loads(json.dumps(config, default=str)) if config is not None else None


def maquina(nombre):
    try:
        return sfn.describe_state_machine(stateMachineArn=f"arn:aws:states:us-east-1:{cuenta}:stateMachine:{nombre}")
    except Exception as error:
        resultado(False, f"Step Function {nombre}: no se pudo leer ({type(error).__name__})")
        return None


def estados_de(definicion):
    estados = {}

    def recorrer(nodo):
        for nombre, estado in nodo.get("States", {}).items():
            estados[nombre] = estado
            for rama in estado.get("Branches", []):
                recorrer(rama)
            if "Iterator" in estado:
                recorrer(estado["Iterator"])
            if "ItemProcessor" in estado:
                recorrer(estado["ItemProcessor"])

    recorrer(definicion)
    return estados


def fases_iva(objeto, encontradas):
    if isinstance(objeto, dict):
        nombre = str(objeto.get("tabla") or objeto.get("nombre") or objeto.get("table") or "").upper().split(".")[-1]
        if nombre in TABLAS_IVA and "fase" in objeto:
            encontradas.setdefault(nombre, set()).add(int(objeto["fase"]))
        for valor in objeto.values():
            fases_iva(valor, encontradas)
    elif isinstance(objeto, list):
        for valor in objeto:
            fases_iva(valor, encontradas)
    return encontradas


def revisar_fases(origen, objeto):
    fases = fases_iva(objeto, {})
    faltan = sorted(TABLAS_IVA - set(fases))
    otras = {t: sorted(f) for t, f in fases.items() if f != {8}}
    resultado(not faltan and not otras, f"{origen}: 6 tablas del IVA en fase 8" + (f" | faltan {faltan}" if faltan else "") + (f" | otra fase {otras}" if otras else ""))


def revisar_silver_como_m1(uri, caso, config):
    if caso == "pcr-vida":
        resultado(bool(config.get("conceptos_admitidos")), f"{uri}: trae conceptos_admitidos")
        resultado(config.get("roles", {}).get("patron_asegurado") == "%Asegurado%", f"{uri}: patron_asegurado como M1")
    elif caso == "satelites":
        resultado(bool(config.get("tipo_asegurado_principal")), f"{uri}: trae tipo_asegurado_principal")
    else:
        grupos = {g.get("columna"): g for g in config.get("conceptos", [])}
        resultado(grupos.get("iva_prima_anulada_mascotas", {}).get("producto") == 54979, f"{uri}: trae iva_prima_anulada_mascotas para 54979")
        resultado("SAEDIFICIO" in config.get("suma_asegurada", {}).get("propiedades", []), f"{uri}: sumas aseguradas como M1")
        resultado("PRIMAEEYE" not in grupos.get("prima", {}).get("conceptos", []), f"{uri}: sin los conceptos de Pymes (no entra en esta entrega)")


def revisar_universo_vigente(cnf):
    bloques = []
    for caso, malla in MALLAS_EMISIONES.items():
        fila = cnf.get_item(Key={"PK": f"MALLA#{malla}", "SK": "EXTRACCION"}, ConsistentRead=True).get("Item") or {}
        bloque = json.loads(json.dumps((fila.get("controlExtraccion") or {}).get("universo_vigente") or {}, default=str))
        resultado(bloque.get("habilitado") is True and bool(bloque.get("consulta_sql")),
                  f"cnf-mallas MALLA#{malla}/EXTRACCION: universo_vigente habilitado y con consulta (se carga despues de desplegar el job)")
        bloques.append(json.dumps(bloque, sort_keys=True))
    satelites = (cnf.get_item(Key={"PK": "MALLA#SATELITES", "SK": "EXTRACCION"}).get("Item") or {}).get("controlExtraccion") or {}
    resultado(len(satelites.get("consultas_vigentes") or {}) >= 50,
              "cnf-mallas MALLA#SATELITES/EXTRACCION: consultas_vigentes por llave (se carga despues de desplegar el job)")
    resultado(len(set(bloques)) == 1, "cnf-mallas: universo_vigente igual en los 3 casos (si difiere, la extraccion se detiene)")


def config_cedidas(sk):
    fila = ddb.Table(f"niif-{ENV}-cnf-mallas").get_item(Key={"PK": CEDIDAS_PK, "SK": sk}, ConsistentRead=True).get("Item")
    if not fila:
        return None, None
    uri = con_ambiente(fila.get("archivoActivoUri", ""))
    try:
        return fila, json_s3(uri) if uri.startswith("s3://") else None
    except Exception:
        return fila, None


def verificar():
    print("== 1. IaC: jobs de Glue, paquetes y argumentos")
    roles = set()
    jobs_datos = {}
    conexiones = {}
    for flujo, job, paquete, marcas in JOBS:
        try:
            datos = glue.get_job(JobName=job)["Job"]
        except Exception as error:
            resultado(False, f"[{flujo}] {job}: no existe o no se pudo leer ({type(error).__name__})")
            continue
        roles.add(datos["Role"].split("/")[-1])
        jobs_datos[job] = datos
        for nombre_conexion in datos.get("Connections", {}).get("Connections", []):
            conexiones.setdefault(nombre_conexion, f"job {job}")
        if job in JOBS_EXTRACCION:
            resultado((datos.get("Timeout") or 0) >= TIEMPO_MAXIMO_EXTRACCION,
                      f"{job}: tiempo maximo {datos.get('Timeout')} min (minimo {TIEMPO_MAXIMO_EXTRACCION}; con 240 Cedidas se corta en 04C_PROPERTY)")
        argumentos = datos.get("DefaultArguments", {})
        script = datos["Command"]["ScriptLocation"]
        extra = argumentos.get("--extra-py-files", "")
        print(f"  [{flujo}] {job}\n    Glue {datos.get('GlueVersion')} | {datos.get('WorkerType')} x {datos.get('NumberOfWorkers')} | "
              f"tiempo maximo {datos.get('Timeout')} min | reintentos {datos.get('MaxRetries')} | modificado {datos.get('LastModifiedOn')}\n"
              f"    script: {script}\n    --extra-py-files: {extra or '(no tiene)'}\n    conexiones: {datos.get('Connections', {}).get('Connections', [])}")
        revisar_ambiente(f"{job} (script, argumentos y conexiones)",
                         {"script": script, "argumentos": argumentos, "conexiones": datos.get("Connections", {}).get("Connections", [])})
        try:
            fuente = leer_s3(script)
            resultado(paquete in fuente.decode("utf-8", "ignore"), f"{job}: el script publicado importa {paquete}")
            nombre_script = script.rsplit("/", 1)[-1]
            esperada = HUELLAS_SCRIPTS.get(nombre_script)
            obtenida = hashlib.sha256(sin_crlf(fuente)).hexdigest()[:16]
            if esperada:
                resultado(obtenida == esperada, f"{job}: script {nombre_script} igual al codigo esperado ({obtenida}; esperado {esperada})")
            else:
                aviso(f"{job}: el script {nombre_script} no esta en HUELLAS_SCRIPTS (huella {obtenida})")
        except Exception as error:
            resultado(False, f"{job}: no se pudo leer el script ({type(error).__name__})")
        if "--conf" in argumentos:
            malos_conf = conf_mal_formado(argumentos["--conf"])
            resultado(not malos_conf, f"{job}: --conf bien formado (si no, LAUNCH ERROR Invalid input to --conf)" + (f" | {malos_conf}" if malos_conf else ""))
        try:
            revisar_acceso(f"{job}: el rol puede leer el script y los paquetes", arn_de_rol(job),
                           [("s3:GetObject", u, False) for u in [script] + [u.strip() for u in extra.split(",") if u.strip()]])
        except Exception as error:
            resultado(False, f"{job}: el rol puede leer el script y los paquetes ({type(error).__name__})")
        if not resultado(bool(extra), f"{job}: tiene --extra-py-files (sin el, ModuleNotFoundError)"):
            continue
        propios, comunes = [], []
        for uri in [u.strip() for u in extra.split(",") if u.strip()]:
            try:
                cabecera = s3.head_object(Bucket=partes(uri)[0], Key=partes(uri)[1])
                contenido = leer_s3(uri)
                nombres, codigo = textos_zip(contenido)
                propios += archivos_de(contenido, paquete)
                comunes += archivos_de(contenido, "niif_glue_common")
            except Exception as error:
                resultado(False, f"{job}: no se pudo leer {uri} ({type(error).__name__})")
                continue
            print(f"    paquete {uri} | subido {cabecera['LastModified']} | {sorted({n.split('/')[0] for n in nombres if '/' in n})}")
            resultado(f"{paquete}/" in "\n".join(nombres), f"{job}: el paquete trae {paquete}")
            resultado(MARCA_COMUN in codigo, f"{job}: el paquete trae niif_glue_common con codigo, accion y detalle en el cierre fallido")
            resultado(not re.search(r"OPTIONAL_JOB_ARGS = \([^)]*JOB_RUN_ID", codigo), f"{job}: no pide JOB_RUN_ID, que Glue reserva")
            for marca in marcas:
                resultado(marca in codigo, f"{job}: el paquete trae '{marca}'")
            if paquete == "emissions_silver":
                resultado(VENTANA_SILVER_VIEJA not in codigo, f"{job}: conserva las operaciones vigentes de meses anteriores")
            if HUELLA_VIEJA in codigo:
                aviso(f"{job}: el paquete todavia usa SHA-1 (Sonar; no bloquea la ejecucion)")
        esperado = HUELLAS_PAQUETES.get(job[len(f"niif-{ENV}-"):])
        if esperado:
            h_paquete, n_paquete, h_comun, n_comun = esperado
            for carpeta, pares, h_esperada, n_esperado in ((paquete, propios, h_paquete, n_paquete), ("niif_glue_common", comunes, h_comun, n_comun)):
                h_obtenida, n_obtenido = huella(pares)
                resultado(h_obtenida == h_esperada,
                          f"{job}: {carpeta} igual al codigo esperado del {FECHA_HUELLAS} ({h_obtenida}, {n_obtenido} archivos; esperado {h_esperada}, {n_esperado})")

    con_conf = [j for j, d in jobs_datos.items() if "--conf" in d.get("DefaultArguments", {})]
    resultado(True, f"--conf revisado en {len(con_conf)} jobs que lo traen {con_conf}")

    print("\n== 2. IaC: Step Functions (tareas, jobs, lambdas, crawlers y argumentos fijos)")
    definiciones = {}
    for flujo, nombre in MAQUINAS.items():
        datos = maquina(nombre)
        if not datos:
            continue
        estados = estados_de(json.loads(datos["definition"]))
        definiciones[flujo] = (datos, estados)
        revisar_ambiente(f"Step Function {nombre}", json.loads(datos["definition"]))
        print(f"  {nombre} | modificada {datos.get('creationDate')} | {len(estados)} estados")
        for estado_nombre, estado in estados.items():
            recurso = str(estado.get("Resource", ""))
            parametros = estado.get("Parameters", {}) or {}
            if "glue:startJobRun" in recurso:
                job = parametros.get("JobName", "")
                try:
                    glue.get_job(JobName=job)
                    resultado(True, f"{nombre}/{estado_nombre}: job {job} existe")
                except Exception:
                    resultado(False, f"{nombre}/{estado_nombre}: job {job} no existe")
                argumentos_tarea = parametros.get("Arguments", {}) or {}
                obligatorios = ARGUMENTOS_OBLIGATORIOS.get(estado_nombre, [])
                if obligatorios:
                    faltan_args = [a for a in obligatorios if a not in argumentos_tarea and f"{a}.$" not in argumentos_tarea]
                    resultado(not faltan_args, f"{nombre}/{estado_nombre}: trae los argumentos obligatorios {obligatorios}" + (f" | faltan {faltan_args}" if faltan_args else ""))
                pedidos = []
                for clave, valor in argumentos_tarea.items():
                    if clave.endswith(".$") or not str(valor).startswith("s3://"):
                        continue
                    if str(valor).endswith(".json"):
                        if resultado(existe(valor), f"{nombre}/{estado_nombre}: {clave} = {valor} existe"):
                            revisar_json_s3(f"{nombre}/{estado_nombre} {clave}", valor)
                        pedidos.append(("s3:GetObject", valor, False))
                        if clave == "--RUTA_PARAMETROS_EXTRACCION" and job in JOBS_ESCRIBEN_PARAMETROS:
                            pedidos.append(("s3:PutObject", valor, False))
                    else:
                        if not tiene_datos(valor):
                            aviso(f"{nombre}/{estado_nombre}: {clave} = {valor} sin datos todavia (se llena al ejecutar)")
                        pedidos.append(("s3:PutObject" if "DESTINO" in clave else "s3:GetObject", valor, True))
                if pedidos:
                    try:
                        revisar_acceso(f"{nombre}/{estado_nombre}: el rol de {job}", arn_de_rol(job), pedidos)
                    except Exception as error:
                        resultado(False, f"{nombre}/{estado_nombre}: el rol de {job} puede leer y escribir lo que recibe ({type(error).__name__})")
                for clave, valor in argumentos_tarea.items():
                    if clave.endswith(".$") or not clave.startswith("--RUTA_CONFIG") or not str(valor).endswith(".json"):
                        continue
                    if clave == "--RUTA_CONFIG_SCD" and not job.endswith("-scd"):
                        continue
                    try:
                        internos = pedidos_de_configuracion(job, json_s3(valor))
                    except Exception as error:
                        resultado(False, f"{nombre}/{estado_nombre}: el rol de {job}, rutas de su configuracion {clave}: no se pudo leer ({type(error).__name__})")
                        continue
                    if internos:
                        try:
                            revisar_acceso(f"{nombre}/{estado_nombre}: el rol de {job}, rutas de su configuracion {clave}", arn_de_rol(job), internos)
                        except Exception as error:
                            resultado(False, f"{nombre}/{estado_nombre}: el rol de {job}, rutas de su configuracion {clave} ({type(error).__name__})")
            elif "lambda:invoke" in recurso:
                funcion = str(parametros.get("FunctionName", "")).split(":function:")[-1].split(":")[0]
                try:
                    lam.get_function_configuration(FunctionName=funcion)
                    resultado(True, f"{nombre}/{estado_nombre}: lambda {funcion} existe")
                except Exception:
                    resultado(False, f"{nombre}/{estado_nombre}: lambda {funcion} no existe")
            elif "startCrawler" in recurso:
                crawler = parametros.get("Name", "")
                try:
                    objetivos = glue.get_crawler(Name=crawler)["Crawler"]["Targets"].get("S3Targets", [])
                    resultado(True, f"{nombre}/{estado_nombre}: crawler {crawler} existe | rutas {[t.get('Path') for t in objetivos]}")
                    revisar_ambiente(f"crawler {crawler}", [t.get("Path") for t in objetivos])
                except Exception:
                    resultado(False, f"{nombre}/{estado_nombre}: crawler {crawler} no existe")
            elif "states:startExecution" in recurso:
                hija = str(parametros.get("StateMachineArn", "")).split(":stateMachine:")[-1]
                resultado(con_ambiente(hija) in MAQUINAS.values() or bool(maquina(con_ambiente(hija))), f"{nombre}/{estado_nombre}: Step Function {hija} existe")
        nivel = datos.get("loggingConfiguration", {}).get("level", "OFF")
        if nivel == "OFF":
            aviso(f"{nombre}: logs de la Step Function apagados (pedido a DevOps, no bloquea)")

    for flujo_maquina, (datos_maquina, _) in definiciones.items():
        for job, veces in usos_en_paralelo(json.loads(datos_maquina["definition"])).items():
            limite = (jobs_datos.get(job) or glue.get_job(JobName=job)["Job"]).get("ExecutionProperty", {}).get("MaxConcurrentRuns", 1)
            resultado(limite >= veces, f"{MAQUINAS[flujo_maquina]}: {job} corre {veces if veces < 999 else 'sin tope'} veces en paralelo y admite {limite}")
    if "EMISIONES" in definiciones:
        _, estados = definiciones["EMISIONES"]
        payload = estados.get("ConfigurarEmisiones", {}).get("Parameters", {}).get("Payload", {})
        resultado(payload.get("idEjecucion.$") == "$$.Execution.Name", "ConfigurarEmisiones: Payload con idEjecucion.$ = $$.Execution.Name (pedido a DevOps)")
        for tarea, ruta in SILVER_ESPERADO.items():
            argumentos = estados.get(tarea, {}).get("Parameters", {}).get("Arguments", {})
            resultado(argumentos.get("--RUTA_CONFIG_SILVER") == ruta, f"{tarea}: --RUTA_CONFIG_SILVER = {argumentos.get('--RUTA_CONFIG_SILVER')} (pedido a DevOps)")
        sin_id = [n for n, e in estados.items() if "glue:startJobRun" in str(e.get("Resource")) and e.get("Parameters", {}).get("Arguments", {}).get("--EJECUCION_ID.$") != "$$.Execution.Name"]
        resultado(not sin_id, f"{MAQUINAS['EMISIONES']}: todas las tareas de Glue con --EJECUCION_ID" + (f" | faltan {sin_id}" if sin_id else ""))
    if "CEDIDAS" in definiciones:
        _, estados = definiciones["CEDIDAS"]
        payload = estados.get("ConfigurarPrimasCedidas", {}).get("Parameters", {}).get("Payload", {})
        resultado(payload.get("ejecucionId.$") == "$$.Execution.Name", "ConfigurarPrimasCedidas: Payload con ejecucionId.$ = $$.Execution.Name (pedido a DevOps)")
    for flujo_id in ("CEDIDAS", "CEDIDAS_EXTRACCION"):
        if flujo_id in definiciones:
            _, estados = definiciones[flujo_id]
            tareas_glue = [n for n, e in estados.items() if "glue:startJobRun" in str(e.get("Resource"))]
            sin_id = [n for n in tareas_glue if "--EJECUCION_ID.$" not in (estados[n].get("Parameters", {}).get("Arguments", {}) or {})]
            resultado(bool(tareas_glue) and not sin_id, f"{MAQUINAS[flujo_id]}: las {len(tareas_glue)} tareas de Glue con --EJECUCION_ID (pedido a DevOps)"
                      + (f" | faltan {sin_id}" if sin_id else ""))

    print(f"\n  Mallas de {ENV.upper()} que usan los jobs estandar (un cambio en ellos las afecta a todas):")
    usos = {job: [] for job in JOBS_ESTANDAR}
    for pagina in sfn.get_paginator("list_state_machines").paginate():
        for item in pagina["stateMachines"]:
            if not item["name"].startswith(f"niif-{ENV}-"):
                continue
            try:
                texto = sfn.describe_state_machine(stateMachineArn=item["stateMachineArn"])["definition"]
            except Exception:
                continue
            for job in JOBS_ESTANDAR:
                if f'"{job}"' in texto:
                    usos[job].append(item["name"])
    for job, mallas in usos.items():
        print(f"    {job}: {len(mallas)} -> {sorted(mallas)}")

    print("\n== 3. Configuracion de Emisiones (S3 y cnf-mallas)")
    for caso in CASOS_EMISIONES.values():
        uri = f"s3://{ASSETS}/{caso}/config_silver_{caso.replace('-', '_')}.json"
        try:
            config = json_s3(uri)
            resultado(True, f"{uri} existe")
            revisar_ambiente(uri, config)
            revisar_silver_como_m1(uri, caso, config)
            if caso != "pcr-vida":
                resultado("iva_comision_intermediario" in config, f"{uri}: trae iva_comision_intermediario")
        except Exception as error:
            resultado(False, f"{uri} ({type(error).__name__})")
    try:
        texto = leer_s3(f"s3://{ASSETS}/emisiones/emisiones.json").decode("utf-8-sig")
        resultado("%,.0f" in texto and "%,.7f" not in texto, "emisiones/emisiones.json: resumen en pesos sin decimales (%,.0f)")
        resultado(not re.search(r"COALESCE\(\s*[\w.\"]+\s*,\s*7\s*\)|\)\s*,\s*7\s*\)", texto), "emisiones/emisiones.json: sin COALESCE ni ROUND con 7")
        resultado("ProteccionFinanciera" in texto, "emisiones/emisiones.json: incluye ProteccionFinanciera (55059)")
    except Exception as error:
        resultado(False, f"emisiones/emisiones.json ({type(error).__name__})")
    for caso in ("generales", "satelites"):
        uri = f"s3://{ASSETS}/{caso}/config_extraccion_{caso}.json"
        try:
            config = json_s3(uri)
            revisar_fases(uri, config)
            revisar_ambiente(uri, config)
        except Exception as error:
            resultado(False, f"{uri} ({type(error).__name__})")
    cnf = ddb.Table(f"niif-{ENV}-cnf-mallas")
    for pk in MALLAS_CNF:
        for fila in cnf.query(KeyConditionExpression=Key("PK").eq(pk), ConsistentRead=True).get("Items", []):
            revisar_ambiente(f"cnf-mallas {pk}/{fila.get('SK')}", json.loads(json.dumps(fila, default=str)))
    for malla in ("GENERALES", "SATELITES"):
        item = cnf.get_item(Key={"PK": f"MALLA#{malla}", "SK": "CICLO#001"}, ConsistentRead=True).get("Item")
        if resultado(bool(item), f"cnf-mallas MALLA#{malla}/CICLO#001 existe"):
            revisar_fases(f"cnf-mallas MALLA#{malla}/CICLO#001", json.loads(json.dumps(item, default=str)))

    revisar_universo_vigente(cnf)
    revisar_cnf_entregado(cnf)

    print("\n== 4. Configuracion de Primas Cedidas (cnf-mallas -> configuradora -> S3)")
    general = cnf.get_item(Key={"PK": CEDIDAS_PK, "SK": "GENERAL"}, ConsistentRead=True).get("Item") or {}
    resultado(bool(general.get("activo")), f"cnf-mallas {CEDIDAS_PK}/GENERAL activa")
    configs, uris_cedidas = {}, []
    for sk in CEDIDAS_SKS:
        fila, publicada = config_cedidas(sk)
        if not resultado(bool(fila), f"cnf-mallas {CEDIDAS_PK}/{sk} existe"):
            continue
        resultado(bool(fila.get("activo")), f"cnf-mallas {CEDIDAS_PK}/{sk} activa")
        en_cnf = config_de_fila(fila) or {}
        uri = con_ambiente(fila.get("archivoActivoUri", ""))
        version_cnf, version_s3 = en_cnf.get("version_contrato"), (publicada or {}).get("version_contrato")
        print(f"    {sk}: {uri} | version en cnf-mallas {version_cnf} | version publicada {version_s3}")
        resultado(publicada is not None, f"{sk}: el archivo publicado existe y es JSON valido")
        esperada = CEDIDAS_VERSIONES.get(sk)
        if esperada:
            resultado(version_cnf == esperada, f"{sk}: cnf-mallas tiene la version {esperada} (la configuradora publica lo de cnf-mallas)")
            resultado(version_s3 == esperada, f"{sk}: S3 tiene la version {esperada}")
        if publicada is not None and en_cnf:
            resultado(sorted(en_cnf) == sorted(publicada), f"{sk}: las claves publicadas en S3 son las de cnf-mallas")
            cambios = list(diferencias_json(con_marcas_aws(valor_de_fila(fila, "config")), numeros_normales(publicada)))
            if cambios:
                aviso(f"{sk}: el JSON publicado en S3 no es igual a cnf-mallas en {len(cambios)} valores {cambios[:5]}"
                      " (la configuradora lo publica al ejecutar la malla; despues de ejecutar debe quedar igual)")
            else:
                resultado(True, f"{sk}: el JSON publicado en S3 es igual a cnf-mallas (valor por valor)")
        configs[sk] = publicada or {}
        if uri.startswith("s3://"):
            uris_cedidas.append(uri)
        if publicada is not None:
            revisar_ambiente(f"{uri} (publicado)", publicada)
            malos = danados(publicada)
            resultado(not malos, f"{uri}: nombres de columnas sin danar por un reemplazo de ambiente" + (f" | {malos[:5]}" if malos else ""))
    extraccion = configs.get("EXTRACCION", {})
    resultado("fuente" in extraccion and "conexion" not in extraccion, "EXTRACCION: usa 'fuente' (contrato 4.0), no 'conexion'")
    print(f"    EXTRACCION: max_sesiones_oracle = {extraccion.get('control_extraccion', {}).get('max_sesiones_oracle', '(sin la clave: el job usa 9)')}")
    if extraccion.get("fuente", {}).get("connection_name"):
        conexiones.setdefault(extraccion["fuente"]["connection_name"], "configuracion de extraccion de Cedidas")
    for caso in CASOS_EMISIONES.values():
        try:
            nombre_conexion = json_s3(f"s3://{ASSETS}/{caso}/config_extraccion_{caso.replace('-', '_')}.json").get("fuente", {}).get("connection_name")
            if nombre_conexion:
                conexiones.setdefault(nombre_conexion, f"configuracion de extraccion de {caso}")
        except Exception as error:
            resultado(False, f"config_extraccion de {caso} ({type(error).__name__})")
    for nombre_conexion, origen in sorted(conexiones.items()):
        revisar_conexion(nombre_conexion, origen)

    print("\n== 5. Configuradora")
    try:
        funcion = lam.get_function(FunctionName=f"niif-{ENV}-configuration-general")
        print(f"  modificada: {funcion['Configuration']['LastModified']}")
        revisar_ambiente(f"niif-{ENV}-configuration-general (variables de entorno)", funcion["Configuration"].get("Environment", {}).get("Variables", {}))
        with urllib.request.urlopen(funcion["Code"]["Location"]) as respuesta:
            paquete_lambda = respuesta.read()
        _, codigo = textos_zip(paquete_lambda)
        for carpeta, (h_esperada, n_esperado) in HUELLAS_CONFIGURADORA.items():
            h_obtenida, n_obtenido = huella(archivos_de(paquete_lambda, carpeta))
            resultado(h_obtenida == h_esperada,
                      f"configuradora: {carpeta} igual al codigo esperado del {FECHA_HUELLAS} ({h_obtenida}, {n_obtenido} archivos; esperado {h_esperada}, {n_esperado})")
        resultado("idEjecucion invalido en el evento" in codigo, "configuradora Emisiones: usa el idEjecucion que llega en el evento")
        resultado("ejecucionId no se puede combinar con ejecutar=true" in codigo, "configuradora Cedidas: usa el ejecucionId que llega en el evento")
        if HUELLA_VIEJA in codigo:
            aviso("configuradora: todavia usa SHA-1 (Sonar; no bloquea la ejecucion)")
        resultado("'prod'" not in codigo and '"prod"' not in codigo, "configuradora: ambientes sin 'prod' (se usa 'prd')")
    except Exception as error:
        resultado(False, f"configuradora ({type(error).__name__})")

    try:
        rol_configuradora = lam.get_function_configuration(FunctionName=CONFIGURADORA)["Role"]
        revisar_acceso("configuradora puede publicar los JSON de Primas Cedidas y su parametros_extraccion.json", rol_configuradora,
                       [("s3:PutObject", u, False) for u in uris_cedidas + [PARAMETROS_CEDIDAS]])
        metricas = decisiones(rol_configuradora, ["cloudwatch:PutMetricData"], "*").get("cloudwatch:PutMetricData")
        if metricas != "allowed":
            aviso(f"configuradora: PutMetricData {metricas} (las metricas NIIF17/Configuracion no se publican; no falla)")
    except Exception as error:
        codigo = getattr(error, "response", {}).get("Error", {}).get("Code", "")
        resultado(False, f"configuradora puede publicar: no se pudo revisar ({type(error).__name__} {codigo})")

    print("\n== 6. Contrato y rutas entre componentes (configuracion publicada)")
    reutilizables = configs.get("PREPARACION_REUTILIZABLES", {})
    silver = configs.get("SILVER", {})
    contrato = reutilizables.get("contrato_emisiones", {})
    resultado(contrato.get("estado_silver_requerido") == ESTADO_SILVER_EMISIONES,
              f"reutilizables espera estado_silver_requerido={contrato.get('estado_silver_requerido')}; el Silver de Emisiones escribe {ESTADO_SILVER_EMISIONES}")
    for caso, carpeta in CASOS_EMISIONES.items():
        uri = con_ambiente(contrato.get("parametros_por_caso", {}).get(caso, ""))
        esperado = f"s3://{ASSETS}/{carpeta}/parametros_extraccion.json"
        resultado(uri == esperado, f"reutilizables lee el contrato de {caso} en {uri or '(no definido)'} (Emisiones lo escribe en {esperado})")
        resultado(existe(esperado), f"{esperado} existe (lo deja la ultima ejecucion de Emisiones)")
    salida_reutilizables = con_ambiente(reutilizables.get("salida", {}).get("ruta_base", "")).rstrip("/")
    for nombre, config in (("extraccion de Cedidas", extraccion), ("Silver de Cedidas", silver)):
        dependencia = con_ambiente(config.get("dependencia_emisiones", {}).get("ruta_base", ""))
        resultado(bool(salida_reutilizables) and dependencia.startswith(salida_reutilizables + "/"),
                  f"{nombre} lee reutilizables en {dependencia or '(no definido)'} (reutilizables escribe en {salida_reutilizables})")
    bronce_extraccion = con_ambiente(extraccion.get("salida", {}).get("ruta_base", "")).rstrip("/")
    bronce_silver = con_ambiente(silver.get("bronze", {}).get("ruta_base", "")).rstrip("/")
    resultado(bool(bronce_extraccion) and bronce_extraccion == bronce_silver,
              f"Bronce: la extraccion escribe en {bronce_extraccion} y el Silver de Cedidas lee de {bronce_silver}")
    tablas_cedidas = {t.lower() for t in extraccion.get("fuentes", {})}
    if bronce_extraccion.startswith("s3://") and bronce_extraccion != BRONCE_CEDIDAS_ANTERIOR and tablas_cedidas:
        propios = lotes_por_tabla(bronce_extraccion, sorted(tablas_cedidas))
        varios = {t: l for t, l in propios.items() if len(l) > 1}
        lotes_vistos = sorted({l for lista in propios.values() for l in lista})
        if varios:
            resultado(False, f"Bronce propio de Cedidas: {len(varios)} tablas con mas de un lote {dict(list(varios.items())[:5])}"
                      " (la remediacion de Cedidas falla con Conflicting directory structures; reparar con: reparar lotes-propios-cedidas)")
        elif propios:
            aviso(f"Bronce propio de Cedidas: {len(propios)} tablas con un lote de una ejecucion anterior {lotes_vistos[:5]}; la proxima"
                  " ejecucion reutiliza o agrega lotes y la remediacion puede fallar con Conflicting directory structures."
                  " preparar lo respalda y lo quita antes de programar (reparar lotes-propios-cedidas)")
        else:
            resultado(True, f"Bronce propio de Cedidas: sin lotes de ejecuciones anteriores en {len(tablas_cedidas)} tablas ({bronce_extraccion})")
    for caso, carpeta in CASOS_EMISIONES.items():
        try:
            contrato_caso = json_s3(f"s3://{ASSETS}/{carpeta}/parametros_extraccion.json")
            revisar_ambiente(f"s3://{ASSETS}/{carpeta}/parametros_extraccion.json", contrato_caso)
            origenes = [d.get("ruta_dataset_origen") or "" for d in contrato_caso.get("datasets_extraidos") or []]
        except Exception as error:
            resultado(False, f"Bronce separado de {caso}: no se pudo leer su parametros_extraccion.json ({type(error).__name__})")
            continue
        en_base = {o.split(bronce_extraccion + "/", 1)[1].split("/")[0].lower() for o in origenes if bronce_extraccion and o.startswith(bronce_extraccion + "/")}
        compartidas = sorted(en_base & tablas_cedidas)
        resultado(bool(bronce_extraccion) and bool(tablas_cedidas) and not compartidas,
                  f"Bronce separado: Cedidas ({bronce_extraccion}, {len(tablas_cedidas)} tablas) no escribe en las carpetas de {caso}"
                  + (f" | compartidas {compartidas}" if compartidas else ""))
        raices = sorted({r + "/" for r in (o.split("/periodo_negocio=")[0].rstrip("/") for o in origenes if o.startswith("s3://"))
                         if r.rsplit("/", 1)[-1].lower() in tablas_cedidas})
        mezcladas = {r.rstrip("/").rsplit("/", 1)[-1]: l for r in raices for l in [lotes_de_cedidas(r)] if l}
        resultado(not mezcladas, f"Bronce de {caso}: sin lotes de Cedidas (data/ventana_id=) en {len(raices)} tablas que tambien lee Cedidas"
                  + (f" | mezcladas {mezcladas} (la remediacion de Emisiones fallaria con Conflicting directory structures)" if mezcladas else ""))
    contratos = set()
    for carpeta in CASOS_EMISIONES.values():
        try:
            c_caso = json_s3(f"s3://{ASSETS}/{carpeta}/parametros_extraccion.json")
            contratos.add((str(c_caso.get("periodo_negocio")), str(c_caso.get("lote_cargue_id")), str(c_caso.get("id_ejecucion"))))
        except Exception:
            contratos.add(("sin contrato", carpeta, ""))
    resultado(len(contratos) == 1, "los 3 contratos de Emisiones son de la misma ejecucion (si no, reutilizables de Cedidas lee lotes viejos; reparar con: reparar contrato-emisiones)"
              + (f" | {sorted(contratos)}" if len(contratos) > 1 else ""))
    try:
        parametros_cedidas = json_s3(PARAMETROS_CEDIDAS)
        viejas = [r for r in rutas_s3(parametros_cedidas) if con_ambiente(r).startswith(BRONCE_CEDIDAS_ANTERIOR + "/")]
        if viejas:
            aviso(f"parametros_extraccion.json de Cedidas tiene {len(viejas)} rutas en {BRONCE_CEDIDAS_ANTERIOR} (la configuradora lo reescribe al ejecutar;"
                  " si Cedidas falla a mitad: reparar parametros-cedidas, o reparar contrato-cedidas si alguien subio una version vieja)")
        else:
            resultado(True, f"parametros_extraccion.json de Cedidas sin rutas en {BRONCE_CEDIDAS_ANTERIOR}")
    except Exception as error:
        aviso(f"parametros_extraccion.json de Cedidas: no se pudo leer ({type(error).__name__}; lo crea la primera ejecucion)")
    if salida_reutilizables.startswith("s3://"):
        try:
            revisar_acceso("reutilizables: el job", arn_de_rol(f"niif-{ENV}-preparacion-reutilizables-emisiones"),
                           [("s3:PutObject", salida_reutilizables, True)]
                           + [("s3:GetObject", f"s3://{ASSETS}/{c}/parametros_extraccion.json", False) for c in CASOS_EMISIONES.values()])
            for job_lector in (f"niif-{ENV}-extraccion-estandar-primas-cedidas", f"niif-{ENV}-silver-primas-cedidas"):
                revisar_acceso(f"reutilizables: {job_lector} lee la salida", arn_de_rol(job_lector), [("s3:GetObject", salida_reutilizables, True)])
        except Exception as error:
            resultado(False, f"reutilizables: permisos ({type(error).__name__})")
    if tiene_datos(CARPETA_VIEJA_PCR_VIDA):
        aviso(f"{CARPETA_VIEJA_PCR_VIDA} todavia existe (carpeta vieja pcr_vida/; la buena es pcr-vida/; pedir a DevOps borrarla)")
    else:
        resultado(True, f"{CARPETA_VIEJA_PCR_VIDA} no existe (carpeta vieja pcr_vida/)")
    if bronce_extraccion.startswith("s3://"):
        revisar_permisos_bronce(bronce_extraccion, tablas_cedidas)
        try:
            rutas_crawler = [t.get("Path", "").rstrip("/") for t in glue.get_crawler(Name=f"niif-{ENV}-crawler-bronze")["Crawler"]["Targets"].get("S3Targets", [])]
            if any(bronce_extraccion == r or bronce_extraccion.startswith(r + "/") for r in rutas_crawler):
                resultado(True, f"niif-{ENV}-crawler-bronze cubre {bronce_extraccion}")
            else:
                aviso(f"niif-{ENV}-crawler-bronze no cubre {bronce_extraccion} (los jobs leen S3 directo; solo falta el catalogo para Athena)")
        except Exception as error:
            aviso(f"niif-{ENV}-crawler-bronze: no se pudo leer ({type(error).__name__})")
    if "CEDIDAS" in definiciones:
        _, estados = definiciones["CEDIDAS"]
        validacion =estados.get("ValidacionTecnica", {}).get("Parameters", {}).get("Arguments", {}).get("--RUTA_CONFIG_VALIDACION", "")
        remediacion = estados.get("Remediacion", {}).get("Parameters", {}).get("Arguments", {})
        scd = estados.get("GoldSCD", {}).get("Parameters", {}).get("Arguments", {}).get("--RUTA_CONFIG_SCD", "")
        origen = con_ambiente(remediacion.get("--RUTA_ORIGEN_REMEDIACION", "")).rstrip("/")
        try:
            config_validacion = json_s3(con_ambiente(validacion))
            rutas = [con_ambiente(r).rstrip("/") for r in rutas_s3(config_validacion)]
            print(f"    validacion tecnica ({validacion}): rutas {sorted(set(rutas))}")
            resultado(any(r.startswith(origen) or origen.startswith(r) for r in rutas) or origen in con_ambiente(json.dumps(config_validacion)),
                      f"la remediacion lee {origen}, que es la salida de la validacion tecnica")
            if bronce_extraccion in con_ambiente(json.dumps(config_validacion)):
                resultado(True, f"la validacion tecnica lee el Bronce de la extraccion de Cedidas ({bronce_extraccion})")
            else:
                aviso(f"la config de validacion tecnica no nombra {bronce_extraccion}; revisar de donde lee el Bronce")
        except Exception as error:
            resultado(False, f"config de validacion tecnica {validacion} ({type(error).__name__})")
        salida_silver = con_ambiente(silver.get("salida_final", {}).get("ruta", "")).split("/periodo_negocio=")[0].rstrip("/")
        try:
            config_scd = json_s3(con_ambiente(scd))
            rutas = sorted(set(con_ambiente(r) for r in rutas_s3(config_scd)))
            print(f"    SCD ({scd}): rutas {rutas}")
            if salida_silver and salida_silver in con_ambiente(json.dumps(config_scd)):
                resultado(True, f"el SCD lee la salida del Silver de Cedidas ({salida_silver})")
            else:
                aviso(f"el SCD no nombra {salida_silver} en su config; revisar de donde lee el Silver (puede venir de parametros_extraccion)")
        except Exception as error:
            resultado(False, f"config del SCD {scd} ({type(error).__name__})")

    print("\n== 7. Permiso de metricas NIIF17/* en los roles de los jobs")
    for rol in sorted(roles):
        documentos = []
        try:
            for politica in iam.list_attached_role_policies(RoleName=rol)["AttachedPolicies"]:
                version = iam.get_policy(PolicyArn=politica["PolicyArn"])["Policy"]["DefaultVersionId"]
                documentos.append(iam.get_policy_version(PolicyArn=politica["PolicyArn"], VersionId=version)["PolicyVersion"]["Document"])
            for nombre in iam.list_role_policies(RoleName=rol)["PolicyNames"]:
                documentos.append(iam.get_role_policy(RoleName=rol, PolicyName=nombre)["PolicyDocument"])
        except Exception as error:
            resultado(False, f"rol {rol}: no se pudo leer ({type(error).__name__})")
            continue
        condiciones = []
        for documento in documentos:
            sentencias = documento.get("Statement", [])
            for sentencia in sentencias if isinstance(sentencias, list) else [sentencias]:
                acciones = sentencia.get("Action", [])
                acciones = acciones if isinstance(acciones, list) else [acciones]
                if any(a in ("cloudwatch:PutMetricData", "cloudwatch:*", "*") for a in acciones):
                    condiciones.append(json.dumps(sentencia.get("Condition", {})))
        ok = any("NIIF17/*" in c and "StringLike" in c for c in condiciones) or any(c == "{}" for c in condiciones)
        if not ok:
            aviso(f"rol {rol}: PutMetricData no admite NIIF17/* | {condiciones} (las metricas no se publican; el job no falla)")
        else:
            resultado(True, f"rol {rol}: PutMetricData admite NIIF17/*")

    print("\n== 8. Programaciones")
    prg = ddb.Table(f"niif-{ENV}-prg-programaciones")
    for malla in ("EMISIONES", "PRIMAS_CEDIDAS"):
        item = prg.get_item(Key={"PK": f"PROGRAMACION#{malla}", "SK": "METADATA"}, ConsistentRead=True).get("Item") or {}
        if not item:
            aviso(f"PROGRAMACION#{malla} no existe (se lanza a mano)")
            continue
        for campo in ("activo", "periodoNegocio", "modoEjecucion", "casosActivos", "scheduleEstado", "scheduleExpression"):
            print(f"  {malla}.{campo}: {json.dumps(item.get(campo), default=str)}")
        resultado("idEjecucion" not in item and "loteCargueId" not in item, f"PROGRAMACION#{malla}: sin idEjecucion ni loteCargueId fijos")
    filtros = (prg.get_item(Key={"PK": "PROGRAMACION#EMISIONES", "SK": "METADATA"}).get("Item") or {}).get("filtros") or {}
    productos_generales = [str(p) for p in ((filtros.get("generales") or {}).get("productos") or [])]
    resultado(not productos_generales or "55059" in productos_generales, "Generales incluye Proteccion Financiera (55059) o no filtra productos")
    resultado(PYMES not in productos_generales, f"Generales no pide Pymes ({PYMES}), que no entra en esta entrega")
    revisar_programacion()
    try:
        flujo_tabla = boto3.client("dynamodb").describe_table(TableName=f"niif-{ENV}-prg-programaciones")["Table"].get("LatestStreamArn")
        lectores = sorted({m["FunctionArn"].split(":function:")[-1].split(":")[0]
                           for m in (lam.list_event_source_mappings(EventSourceArn=flujo_tabla).get("EventSourceMappings", []) if flujo_tabla else [])
                           if m.get("State") not in ("Disabled", "Disabling", "Deleting")})
        otros = [f for f in lectores if f != MANAGER_PROGRAMACION]
        texto = (f"stream de niif-{ENV}-prg-programaciones: lo lee {MANAGER_PROGRAMACION}" + ("" if MANAGER_PROGRAMACION in lectores else " | NO lo lee")
                 + (f" | tambien {otros} (dos programadores: gana el ultimo que escribe el horario)" if otros else ""))
        if otros and MANAGER_PROGRAMACION in lectores and ENV == "dev":
            aviso(texto)
        else:
            resultado(MANAGER_PROGRAMACION in lectores and not otros, texto)
    except Exception as error:
        codigo = getattr(error, "response", {}).get("Error", {}).get("Code", "")
        resultado(False, f"stream de niif-{ENV}-prg-programaciones: no se pudo revisar ({type(error).__name__} {codigo})")
    revisar_tipos_gold(definiciones)
    errores_conocidos()


def ultima_ejecucion(nombre):
    arn = f"arn:aws:states:us-east-1:{cuenta}:stateMachine:{nombre}"
    try:
        ejecuciones = sfn.list_executions(stateMachineArn=arn, maxResults=1)["executions"]
    except Exception as error:
        resultado(False, f"{nombre}: no se pudieron listar las ejecuciones ({type(error).__name__})")
        return None
    if not ejecuciones:
        resultado(False, f"{nombre}: sin ejecuciones")
        return None
    ejecucion = ejecuciones[0]
    print(f"  {nombre}: {ejecucion['name']} | {ejecucion['status']} | inicio {ejecucion['startDate']} | fin {ejecucion.get('stopDate')}")
    if ejecucion["status"] != "SUCCEEDED":
        eventos = sfn.get_execution_history(executionArn=ejecucion["executionArn"], reverseOrder=True, maxResults=50)["events"]
        for evento in eventos:
            for clave in ("taskFailedEventDetails", "executionFailedEventDetails", "lambdaFunctionFailedEventDetails"):
                if clave in evento:
                    detalle = evento[clave]
                    print(f"    fallo: {detalle.get('error')} | {str(detalle.get('cause'))[:400]}")
                    break
    resultado(ejecucion["status"] == "SUCCEEDED", f"{nombre}: la ultima ejecucion termino bien")
    return ejecucion


def flujo():
    print("== 1. Ultimas ejecuciones de las Step Functions")
    ejecuciones = {flujo: ultima_ejecucion(nombre) for flujo, nombre in MAQUINAS.items()}

    print("\n== 2. Ultima ejecucion de cada job")
    for flujo_job, job, _, _ in JOBS:
        try:
            ejecuciones_job = glue.get_job_runs(JobName=job, MaxResults=1)["JobRuns"]
        except Exception as error:
            resultado(False, f"{job}: no se pudo leer ({type(error).__name__})")
            continue
        if not ejecuciones_job:
            aviso(f"[{flujo_job}] {job}: sin ejecuciones")
            continue
        ultima = ejecuciones_job[0]
        print(f"  [{flujo_job}] {job}: {ultima['JobRunState']} | inicio {ultima.get('StartedOn')} | {ultima.get('ExecutionTime')} s | "
              f"--EJECUCION_ID {ultima.get('Arguments', {}).get('--EJECUCION_ID', '(no llega)')}")
        if ultima["JobRunState"] != "SUCCEEDED":
            print(f"    error: {str(ultima.get('ErrorMessage'))[:400]}")
        resultado(ultima["JobRunState"] == "SUCCEEDED", f"{job}: ultima ejecucion SUCCEEDED")

    print("\n== 3. Contrato de Emisiones que lee Cedidas (parametros_extraccion.json de cada caso)")
    _, reutilizables = config_cedidas("PREPARACION_REUTILIZABLES")
    reutilizables = reutilizables or {}
    entradas = reutilizables.get("entradas", {})
    contratos = {}
    for caso, carpeta in CASOS_EMISIONES.items():
        uri = f"s3://{ASSETS}/{carpeta}/parametros_extraccion.json"
        try:
            contrato = json_s3(uri)
        except Exception as error:
            resultado(False, f"{uri} ({type(error).__name__})")
            continue
        contratos[caso] = contrato
        faltan = [c for c in CAMPOS_CONTRATO if contrato.get(c) in (None, "")]
        print(f"  {caso}: periodo {contrato.get('periodo_negocio')} | lote {contrato.get('lote_cargue_id')} | id {contrato.get('id_ejecucion')} | "
              f"estado_preparacion_silver {contrato.get('estado_preparacion_silver')} | {len(contrato.get('datasets_extraidos') or [])} datasets")
        resultado(not faltan, f"{caso}: el contrato trae {', '.join(CAMPOS_CONTRATO)}" + (f" | faltan {faltan}" if faltan else ""))
        resultado(contrato.get("estado_preparacion_silver") == ESTADO_SILVER_EMISIONES, f"{caso}: estado_preparacion_silver = {ESTADO_SILVER_EMISIONES}")
        ruta_silver = contrato.get("ruta_silver_preparada")
        resultado(bool(ruta_silver) and tiene_datos(ruta_silver), f"{caso}: ruta_silver_preparada con datos ({ruta_silver})")
        datasets = {d.get("tabla_relativa"): d for d in contrato.get("datasets_extraidos") or []}
        sin_ruta = [t for t, d in datasets.items() if not d.get("ruta_dataset_destino")]
        resultado(not sin_ruta, f"{caso}: todos los datasets traen ruta_dataset_destino" + (f" | sin ruta {sin_ruta[:10]}" if sin_ruta else ""))
        for nombre, entrada in entradas.items():
            if entrada.get("tipo_lectura") != "tabla_emisiones" or entrada.get("caso") != caso:
                continue
            dataset = datasets.get(entrada.get("tabla_relativa"))
            ruta = (dataset or {}).get("ruta_dataset_destino")
            resultado(bool(ruta) and tiene_datos(ruta), f"{caso}: reutilizables lee {entrada.get('tabla_relativa')} en {ruta or '(no esta en el contrato)'}")
    periodos = {(c.get("periodo_negocio"), c.get("lote_cargue_id"), c.get("id_ejecucion")) for c in contratos.values()}
    resultado(len(periodos) == 1, f"los 3 casos tienen el mismo periodo, lote e id de ejecucion: {sorted(map(str, periodos))}")
    periodo = next(iter(periodos))[0] if periodos else None
    if ejecuciones.get("EMISIONES") and contratos:
        resultado(any(c.get("id_ejecucion") == ejecuciones["EMISIONES"]["name"] for c in contratos.values()),
                  f"el id_ejecucion del contrato es el nombre de la ultima ejecucion de {MAQUINAS['EMISIONES']}")

    print("\n== 4. Reutilizables (salida que lee Cedidas)")
    ready = con_ambiente(reutilizables.get("salida", {}).get("ruta_ready", "")).replace("{PERIODO_NEGOCIO}", str(periodo))
    try:
        marca = json_s3(ready)
        print(f"  {ready}: {json.dumps(marca, default=str)[:300]}")
        resultado(marca.get("estado") == "READY", "READY.json con estado READY")
        resultado(str(marca.get("periodo_negocio")) == str(periodo), "READY.json del mismo periodo de Emisiones")
    except Exception as error:
        resultado(False, f"{ready} ({type(error).__name__})")

    print("\n== 5. Primas Cedidas: parametros, Bronce y remediacion")
    try:
        parametros = json_s3(CEDIDAS_PARAMETROS)
    except Exception as error:
        resultado(False, f"{CEDIDAS_PARAMETROS} ({type(error).__name__})")
        parametros = {}
    p_cedidas, lote_cedidas, id_cedidas = parametros.get("periodo_negocio"), parametros.get("lote_cargue_id"), parametros.get("id_ejecucion")
    print(f"  periodo {p_cedidas} | lote {lote_cedidas} | id {id_cedidas} | estado_remediacion {parametros.get('estado_remediacion')}")
    if periodo:
        resultado(str(p_cedidas) == str(periodo), "Cedidas usa el mismo periodo que Emisiones")
    if ejecuciones.get("CEDIDAS"):
        if id_cedidas == ejecuciones["CEDIDAS"]["name"]:
            resultado(True, "el id_ejecucion de Cedidas es el nombre de la ejecucion de la Step Function")
        else:
            aviso("el id_ejecucion de Cedidas no es el de la Step Function (falta ejecucionId en ConfigurarPrimasCedidas)")
    datasets = parametros.get("datasets_extraidos") or []
    sin_datos = [d.get("tabla_relativa") or d.get("dataset") for d in datasets if not d.get("ruta_dataset_destino") or not tiene_datos(d["ruta_dataset_destino"])]
    resultado(bool(datasets) and not sin_datos, f"Bronce de Cedidas: {len(datasets)} datasets con datos" + (f" | sin datos {sin_datos[:10]}" if sin_datos else ""))
    for d in datasets[:3]:
        print(f"    ejemplo: {d.get('tabla_relativa') or d.get('dataset')} -> {d.get('ruta_dataset_destino')}")

    print("\n== 6. Silver de Primas Cedidas")
    _, silver = config_cedidas("SILVER")
    silver = silver or {}
    salida = con_ambiente(silver.get("salida_final", {}).get("ruta", "")).replace("{PERIODO_NEGOCIO}", str(p_cedidas)).replace("{LOTE_CARGUE_ID}", str(lote_cedidas))
    resultado(bool(salida) and tiene_datos(salida), f"Silver con datos en {salida}")
    control = con_ambiente(silver.get("salida_final", {}).get("control", "")).replace("{ID_EJECUCION}", str(id_cedidas))
    try:
        print(f"  {control}: {json.dumps(json_s3(control), default=str)[:400]}")
    except Exception as error:
        aviso(f"{control} no se pudo leer ({type(error).__name__})")

    print("\n== 7. Gold (SCD)")
    definicion = maquina(MAQUINAS["CEDIDAS"])
    if definicion:
        estados = estados_de(json.loads(definicion["definition"]))
        uri = con_ambiente(estados.get("GoldSCD", {}).get("Parameters", {}).get("Arguments", {}).get("--RUTA_CONFIG_SCD", ""))
        try:
            rutas = sorted({con_ambiente(r).split("{")[0] for r in [(json_s3(uri).get("salida") or {}).get("ruta_gold", "")] if r})
            if not rutas:
                aviso(f"{uri}: no nombra rutas de Gold")
            for ruta in rutas:
                ultimo = ultimo_objeto(ruta)
                print(f"  {ruta}: ultimo archivo {ultimo}")
                resultado(ultimo is not None, f"Gold con datos en {ruta}")
                if ultimo and ejecuciones.get("CEDIDAS"):
                    resultado(ultimo >= ejecuciones["CEDIDAS"]["startDate"], f"Gold escrito por la ultima ejecucion de Cedidas ({ruta})")
        except Exception as error:
            resultado(False, f"config del SCD {uri} ({type(error).__name__})")


BOGOTA = timezone(timedelta(hours=-5))
GRUPO_SALIDA = "/aws-glue/jobs/output"
ESTADOS_MAL = {"FAILED", "TIMED_OUT", "ABORTED", "TIMEOUT", "ERROR", "STOPPED"}
EN_CURSO = {"STARTING", "RUNNING", "STOPPING", "WAITING"}


def hora(momento):
    return momento.astimezone(BOGOTA).strftime("%Y-%m-%d %H:%M:%S") if momento else "-"


def duracion(segundos):
    total = int(segundos // 60)
    return f"{total // 60} h {total % 60:02d} min" if total >= 60 else f"{total} min {int(segundos % 60):02d} s"


def transcurrido(inicio, fin):
    return duracion(((fin or datetime.now(timezone.utc)) - inicio).total_seconds())


def pasos_abiertos(arn):
    abiertos = {}
    for pagina in sfn.get_paginator("get_execution_history").paginate(executionArn=arn):
        for evento in pagina["events"]:
            if "stateEnteredEventDetails" in evento:
                nombre = evento["stateEnteredEventDetails"]["name"]
                abiertos[nombre] = abiertos.get(nombre, 0) + 1
            elif "stateExitedEventDetails" in evento:
                nombre = evento["stateExitedEventDetails"]["name"]
                abiertos[nombre] = abiertos.get(nombre, 0) - 1
    return [nombre for nombre, cantidad in abiertos.items() if cantidad > 0]


def etiqueta(argumentos):
    if argumentos.get("--FASE"):
        return argumentos["--FASE"]
    for valor in argumentos.values():
        for carpeta in (*CASOS_EMISIONES.values(), "primas-cedidas"):
            if f"/{carpeta}/" in str(valor):
                return carpeta
    return ""


def jobs_de(ejecucion):
    encontrados = []
    for _, job, _, _ in JOBS:
        for r in glue.get_job_runs(JobName=job, MaxResults=100)["JobRuns"]:
            if r.get("Arguments", {}).get("--EJECUCION_ID") == ejecucion:
                encontrados.append((job, r))
    return sorted(encontrados, key=lambda par: par[1]["StartedOn"])


def eventos_del_job(job, run_id):
    vistos = {}
    for secuencia in (f"eventos/EMISIONES/{job}/{run_id}", run_id):
        pedido = {"logGroupName": GRUPO_SALIDA, "logStreamNames": [secuencia], "filterPattern": '"evento"'}
        while True:
            try:
                pagina = logs.filter_log_events(**pedido)
            except logs.exceptions.ResourceNotFoundException:
                break
            for registro in pagina.get("events", []):
                for linea in registro["message"].splitlines():
                    try:
                        evento = json.loads(linea[linea.index("{"):])
                    except ValueError:
                        continue
                    vistos[json.dumps(evento, sort_keys=True)] = evento
            if not pagina.get("nextToken"):
                break
            pedido["nextToken"] = pagina["nextToken"]
    return list(vistos.values())


def tabla_de(evento):
    return f"{evento.get('caso')}/{evento.get('tabla_relativa')}"


def tablas_esperadas():
    casos = [json_s3(f"s3://{ASSETS}/{carpeta}/config_extraccion_{caso}.json") for caso, carpeta in CASOS_EMISIONES.items()]
    nucleo = sum(len(f.get("tablas", [])) for f in casos[0].get("nucleo_comun", {}).get("fases", []))
    return nucleo + sum(len(s.get("tablas", [])) for c in casos for ciclo in c.get("ciclos", []) for s in ciclo.get("segmentos", []))


def avance_extraccion(job, r):
    print("\n  -- Extraccion de Emisiones por tabla")
    limite = r["StartedOn"] + timedelta(minutes=r.get("Timeout") or 0)
    if r["JobRunState"] in EN_CURSO and r.get("Timeout"):
        print(f"  El job se corta a las {hora(limite)} (hora de Bogota)")
    eventos = eventos_del_job(job, r["Id"])
    if not eventos:
        aviso("la extraccion todavia no tiene eventos en el log")
        return
    sesiones = [e.get("max_sesiones_oracle") for e in eventos if e.get("evento") == "CONCURRENCIA_APLICADA"]
    if sesiones:
        print(f"  Conexiones a Oracle: {sesiones[-1]}")
    terminadas = {tabla_de(e): e for e in eventos if e.get("evento") == "PASO_FIN" and e.get("paso") == "extraer_tabla" and e.get("resultado") != "ERROR"}
    print(f"  Tablas terminadas: {len(terminadas)} de {tablas_esperadas()}")
    universo = [e for e in eventos if e.get("evento") == "UNIVERSO_VIGENTE_CARGADO"]
    print(f"  Polizas vigentes por caso: {universo[-1].get('operaciones_por_caso')}" if universo else "  Polizas vigentes: todavia no se cargan")
    en_curso = {tabla_de(e): e.get("minutos_leyendo") for e in eventos if e.get("evento") == "TABLA_EN_CURSO" and tabla_de(e) not in terminadas}
    if r["JobRunState"] in EN_CURSO:
        for tabla, minutos in en_curso.items():
            print(f"    en curso: {tabla}, {minutos} min leyendo")
    vigentes = {tabla_de(e): e for e in eventos if e.get("evento") == "VIGENTES_AGREGADAS"}
    print("  Tablas mas lentas (total | de ese total, vigentes | filas):")
    for tabla, e in sorted(terminadas.items(), key=lambda par: -(par[1].get("duracion_ms") or 0))[:15]:
        parte = vigentes.get(tabla)
        extra = duracion((parte.get("duracion_ms") or 0) / 1000) if parte else "no aplica"
        print(f"    {tabla}: {duracion((e.get('duracion_ms') or 0) / 1000)} | {extra} | {e.get('filas_salida')}")
    if vigentes:
        suma = sum(e.get("duracion_ms") or 0 for e in vigentes.values()) / 1000
        print(f"  Vigentes agregadas en {len(vigentes)} tablas; suma de tiempos {duracion(suma)} (las tablas van en paralelo)")
    reintentos = sum(1 for e in eventos if "REINTENTO" in str(e.get("evento")) and "AGOTADOS" not in str(e.get("evento")))
    if reintentos:
        aviso(f"extraccion de Emisiones: {reintentos} eventos de reintento de conexion a Oracle")
    for e in eventos:
        if e.get("evento") == "ERROR_CLASIFICADO":
            resultado(False, f"{tabla_de(e)}: {e.get('error_codigo')} {e.get('error_tipo')} {str(e.get('error_detalle'))[:250]}")


def estado():
    inicio_emisiones = None
    for flujo_malla in ("EMISIONES", "CEDIDAS"):
        nombre = MAQUINAS[flujo_malla]
        print(f"\n== {flujo_malla}: {nombre}")
        datos = maquina(nombre)
        ejecuciones = sfn.list_executions(stateMachineArn=datos["stateMachineArn"], maxResults=1)["executions"] if datos else []
        if not ejecuciones:
            aviso(f"{nombre}: sin ejecuciones")
            continue
        ejecucion = ejecuciones[0]
        situacion = ejecucion["status"]
        print(f"  {ejecucion['name']} | {situacion} | inicio {hora(ejecucion['startDate'])} | fin {hora(ejecucion.get('stopDate'))}"
              f" | {transcurrido(ejecucion['startDate'], ejecucion.get('stopDate'))}")
        if flujo_malla == "EMISIONES":
            inicio_emisiones = ejecucion["startDate"]
        elif inicio_emisiones and ejecucion["startDate"] < inicio_emisiones:
            aviso(f"{nombre}: la ultima ejecucion es anterior a la de Emisiones; todavia no se lanza con los datos nuevos")
        if situacion == "RUNNING":
            print(f"  Paso actual: {', '.join(pasos_abiertos(ejecucion['executionArn'])) or '-'}")
        elif situacion in ESTADOS_MAL:
            resultado(False, f"{nombre}: {ejecucion['name']} termino en {situacion}")
        for job, r in jobs_de(ejecucion["name"]):
            print(f"  {job} {etiqueta(r.get('Arguments', {}))} | {r['JobRunState']} | inicio {hora(r['StartedOn'])}"
                  f" | {transcurrido(r['StartedOn'], r.get('CompletedOn'))}")
            if r["JobRunState"] in ESTADOS_MAL:
                resultado(False, f"{job} {etiqueta(r.get('Arguments', {}))}: {r['JobRunState']} | {str(r.get('ErrorMessage'))[:400]}")
            if job == f"niif-{ENV}-extraccion-estandar-emisiones":
                avance_extraccion(job, r)
                print()


if MODO == "despliegue":
    verificar()
elif MODO == "json":
    revisar_archivos_cnf()
elif MODO == "esquemas":
    mostrar_esquemas()
elif MODO == "estado":
    estado()
else:
    flujo()
print("\n== Resumen")
print(f"  {len(fallas)} puntos por revisar | {len(avisos)} avisos" if fallas or avisos else "  todo OK")
for falla in fallas:
    print(f"  FALTA  {falla}")
for texto in avisos:
    print(f"  AVISO  {texto}")
EOF
}

completar_py() {
python3 - "$1" <<'EOF'
import io
import json
import re
import sys
import zipfile
from urllib.parse import urlparse

import boto3

REGION = "us-east-1"
MALLA = "niif-dev-emisiones"
CRAWLER = "niif-dev-crawler-silver"
PARAMETROS = "--RUTA_PARAMETROS_EXTRACCION"
ID = "--EJECUCION_ID"
ETAPAS = {"remediacion": "Remediacion_", "silver": "PreparacionSilver_", "gold": "GoldSCD_"}
PREVIA = {"silver": "remediacion", "gold": "silver"}
ACTIVOS = {"STARTING", "RUNNING", "STOPPING", "WAITING"}

glue, s3, sfn = (boto3.client(n, region_name=REGION) for n in ("glue", "s3", "stepfunctions"))


def leer(uri):
    p = urlparse(uri)
    return s3.get_object(Bucket=p.netloc, Key=p.path.lstrip("/"))["Body"].read()


def maquina():
    for pagina in sfn.get_paginator("list_state_machines").paginate():
        for m in pagina["stateMachines"]:
            if m["name"] == MALLA:
                return m["stateMachineArn"]
    sys.exit(f"No existe {MALLA}")


def ultima_ejecucion(arn):
    ejecuciones = sfn.list_executions(stateMachineArn=arn, maxResults=1)["executions"]
    if not ejecuciones:
        sys.exit("La malla de Emisiones no tiene ejecuciones.")
    nombre = ejecuciones[0]["name"]
    marca = re.search(r"-(\d{8})T(\d{6})Z$", nombre)
    if not marca:
        sys.exit(f"{nombre}: el nombre no trae la marca de tiempo del lote.")
    return nombre, int(marca.group(1) + marca.group(2)), ejecuciones[0]["status"]


def tareas(definicion):
    encontradas = {}

    def recorrer(estados):
        for nombre, estado in estados.items():
            for etapa, prefijo in ETAPAS.items():
                if nombre.startswith(prefijo):
                    argumentos = {k: v for k, v in estado["Parameters"]["Arguments"].items() if not k.endswith(".$")}
                    argumentos[ID] = EJECUCION
                    encontradas.setdefault(etapa, {})[nombre[len(prefijo):]] = (
                        estado["Parameters"]["JobName"], argumentos)
            for rama in estado.get("Branches", []):
                recorrer(rama["States"])

    recorrer(definicion["States"])
    return encontradas


def ultima(job, argumentos):
    for r in glue.get_job_runs(JobName=job, MaxResults=100)["JobRuns"]:
        usados = r.get("Arguments", {})
        if usados.get(ID) == EJECUCION and usados.get(PARAMETROS) == argumentos[PARAMETROS]:
            return r
    return None


def estado_de(job, argumentos):
    r = ultima(job, argumentos)
    return r["JobRunState"] if r else "SIN EJECUTAR"


def mostrar(todas):
    for etapa in ETAPAS:
        for caso, (job, argumentos) in todas[etapa].items():
            r = ultima(job, argumentos)
            detalle = f"{r['JobRunState']} | {r.get('ExecutionTime', 0)} s | {str(r.get('ErrorMessage') or '')[:250]}" \
                if r else "SIN EJECUTAR"
            print(f"{etapa:12} {caso:10} {detalle}")
    print("crawler silver:", glue.get_crawler(Name=CRAWLER)["Crawler"]["State"])


def revisar(etapa, todas):
    if ESTADO not in {"FAILED", "ABORTED", "TIMED_OUT"}:
        sys.exit(f"La ultima ejecucion de Emisiones esta en {ESTADO}; no se lanza nada.")
    for caso, (job, argumentos) in todas[etapa].items():
        lote = int(json.loads(leer(argumentos[PARAMETROS]))["lote_cargue_id"])
        if lote != LOTE:
            sys.exit(f"{caso}: el lote publicado es {lote}, no {LOTE}; no se lanza nada.")
        if etapa in PREVIA:
            previo = estado_de(*todas[PREVIA[etapa]][caso])
            if previo != "SUCCEEDED":
                sys.exit(f"{caso}: {PREVIA[etapa]} esta en {previo}; no se lanza nada.")
        if etapa == "silver":
            rutas = glue.get_job(JobName=job)["Job"]["DefaultArguments"].get("--extra-py-files", "").split(",")
            codigo = ""
            for ruta in filter(None, (r.strip() for r in rutas)):
                with zipfile.ZipFile(io.BytesIO(leer(ruta))) as z:
                    codigo += "".join(z.read(n).decode() for n in z.namelist()
                                      if n.endswith("emissions_silver/config/settings.py"))
            if not codigo:
                sys.exit(f"{job}: no se encontro el codigo del Silver en el paquete; no se lanza nada.")
            if "ARG_JOB_RUN_ID" in codigo:
                sys.exit(f"{job}: el paquete publicado todavia no trae el arreglo; no se lanza nada.")


def lanzar(etapa, todas):
    revisar(etapa, todas)
    if etapa == "gold" and glue.get_crawler(Name=CRAWLER)["Crawler"]["State"] != "READY":
        sys.exit("El crawler de Silver no ha terminado; no se lanza nada.")
    for caso, (job, argumentos) in todas[etapa].items():
        estado = estado_de(job, argumentos)
        if estado == "SUCCEEDED" or estado in ACTIVOS:
            print(f"{etapa} {caso}: {estado}, no se repite")
            continue
        glue.start_job_run(JobName=job, Arguments=argumentos)
        print(f"{etapa} {caso}: lanzado ({job})")


ARN = maquina()
EJECUCION, LOTE, ESTADO = ultima_ejecucion(ARN)
accion = sys.argv[1]
todas = tareas(json.loads(sfn.describe_state_machine(stateMachineArn=ARN)["definition"]))
print(f"Ultima ejecucion: {EJECUCION} | {ESTADO} | lote {LOTE}")
if accion == "estado":
    mostrar(todas)
elif accion == "crawler":
    for caso, tarea in todas["silver"].items():
        if estado_de(*tarea) != "SUCCEEDED":
            sys.exit(f"{caso}: Silver no ha terminado bien; no se lanza el crawler.")
    glue.start_crawler(Name=CRAWLER)
    print("crawler silver: lanzado")
else:
    lanzar(accion, todas)
EOF
}

reparar_py() {
python3 - "$AMBIENTE" "$ACCION" "$ACCION_MODO" <<'EOF'
import json, re, sys, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import boto3

ENV, ACCION, MODO = sys.argv[1], sys.argv[2], sys.argv[3]
APLICAR = MODO == "aplicar"
ASSETS = f"niif-{ENV}-assets"
BRONCE_CEDIDAS_ANTERIOR = f"s3://alfa-datalake-{ENV}-bronce/niif/ACSELE/acsele_alfa"
PARAMETROS_CEDIDAS = "primas-cedidas/parametros_extraccion.json"
CASOS_EMISIONES = ("pcr-vida", "generales", "satelites")
MAQUINA_CEDIDAS = f"niif-{ENV}-primas-cedidas"
PASOS_CEDIDAS = {
    "crawler-bronze": "ConsultarCrawlerBronze", "validacion": "ValidacionTecnica", "remediacion": "Remediacion",
    "silver": "PreparacionSilver", "crawler-silver": "ConsultarCrawlerSilver", "gold": "GoldSCD", "crawler-gold": "ConsultarCrawlerGold",
}
PASOS_QUE_LEEN_PARAMETROS = ("validacion", "remediacion", "silver", "gold")
ACTIVOS = ("STARTING", "RUNNING", "STOPPING", "WAITING")
PYMES = "55139"
s3, glue, sfn = boto3.client("s3"), boto3.client("glue"), boto3.client("stepfunctions")
ddb = boto3.resource("dynamodb")
cuenta = boto3.client("sts").get_caller_identity()["Account"]
marca = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def partes(uri):
    bucket, _, key = uri[5:].partition("/")
    return bucket, key


def guardar_respaldo(nombre, contenido):
    ruta = Path.home() / f"respaldo-{nombre}-{ENV}-{marca}.json"
    ruta.write_text(json.dumps(contenido, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(f"Respaldo: {ruta}")


def json_actual(bucket, key):
    objeto = s3.get_object(Bucket=bucket, Key=key)
    return json.loads(objeto["Body"].read().decode("utf-8-sig")), objeto.get("VersionId")


def config_cedidas(sk):
    fila = ddb.Table(f"niif-{ENV}-cnf-mallas").get_item(Key={"PK": "MALLA#PRIMAS_CEDIDAS", "SK": sk}, ConsistentRead=True).get("Item") or {}
    config = fila.get("config")
    config = json.loads(config) if isinstance(config, str) else config
    return json.loads(json.dumps(config or {}, default=str))


def base_y_tablas():
    config = config_cedidas("EXTRACCION")
    base = str(config.get("salida", {}).get("ruta_base", "")).replace("{env}", ENV).rstrip("/")
    tablas = sorted(t.lower() for t in config.get("fuentes", {}))
    if not base.startswith("s3://") or not tablas:
        sys.exit("cnf-mallas MALLA#PRIMAS_CEDIDAS/EXTRACCION no trae salida.ruta_base ni fuentes; cargar cnf-mallas primero. No se escribe nada")
    if base == BRONCE_CEDIDAS_ANTERIOR:
        sys.exit("Cedidas sigue configurada en la ruta anterior; cargar cnf-mallas con la ruta nueva primero. No se escribe nada")
    return base, tablas


def listar(bucket, prefijo):
    salida = {}
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefijo):
        for o in pagina.get("Contents", []):
            salida[o["Key"]] = o["Size"]
    return salida


def carpetas(bucket, prefijo):
    salida = []
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefijo, Delimiter="/"):
        salida += [p["Prefix"] for p in pagina.get("CommonPrefixes", [])]
    return salida


def lote_cedidas():
    base, tablas = base_y_tablas()
    bucket, vieja = partes(BRONCE_CEDIDAS_ANTERIOR + "/")
    bucket_nuevo, nueva = partes(base + "/")
    pendientes, todo_igual = {}, True
    for tabla in tablas:
        for periodo in carpetas(bucket, f"{vieja}{tabla}/"):
            for lote in carpetas(bucket, periodo):
                origen = listar(bucket, lote + "data/ventana_id=")
                if not origen:
                    continue
                relativas = {k[len(vieja):]: v for k, v in origen.items()}
                if APLICAR:
                    destino = listar(bucket_nuevo, nueva + lote[len(vieja):])
                    faltan = [r for r, v in relativas.items() if destino.get(nueva + r) != v]
                    with ThreadPoolExecutor(16) as hilos:
                        list(hilos.map(lambda r: s3.copy({"Bucket": bucket, "Key": vieja + r}, bucket_nuevo, nueva + r), faltan))
                destino = listar(bucket_nuevo, nueva + lote[len(vieja):])
                igual = all(destino.get(nueva + r) == v for r, v in relativas.items())
                todo_igual = todo_igual and igual
                pendientes[lote] = relativas
                print(f"  {lote[len(vieja):]:70} {len(relativas):5} obj {sum(relativas.values()) / 1e6:10.1f} MB | en la ruta nueva: {'IGUAL' if igual else 'falta copiar'}")
    if not pendientes:
        print("No hay lotes de Cedidas (data/ventana_id=) en la ruta anterior. Nada que reparar")
        return
    if not APLICAR:
        print(f"Simulacion: {len(pendientes)} lotes por mover de {BRONCE_CEDIDAS_ANTERIOR} a {base}. No se escribio nada")
        return
    if not todo_igual:
        sys.exit("La copia no quedo igual en la ruta nueva. No se borra nada; volver a ejecutar aplicar")
    guardar_respaldo("lotes-cedidas-ruta-anterior", {lote: rel for lote, rel in pendientes.items()})
    claves = [vieja + r for rel in pendientes.values() for r in rel]
    for i in range(0, len(claves), 1000):
        respuesta = s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in claves[i:i + 1000]], "Quiet": True})
        if respuesta.get("Errors"):
            sys.exit(f"Errores al borrar: {respuesta['Errors'][:3]}")
    print(f"Copiados y verificados en {base}; borrados {len(claves)} objetos de la ruta anterior")


RESPALDO_LOTES_CEDIDAS = "respaldo_lotes_cedidas"


def cedidas_en_ejecucion():
    activas = []
    for pagina in sfn.get_paginator("list_state_machines").paginate():
        for maquina in pagina["stateMachines"]:
            if "cedidas" in maquina["name"].lower():
                ejecuciones = sfn.list_executions(stateMachineArn=maquina["stateMachineArn"], statusFilter="RUNNING", maxResults=20)["executions"]
                activas += [f"{maquina['name']}/{e['name']}" for e in ejecuciones]
    return activas


def lotes_propios_cedidas():
    base, tablas = base_y_tablas()
    bucket, prefijo = partes(base + "/")
    lotes = {}
    for tabla in tablas:
        for periodo in carpetas(bucket, f"{prefijo}{tabla}/"):
            for lote in carpetas(bucket, periodo):
                objetos = listar(bucket, lote)
                if objetos:
                    lotes[lote] = objetos
                    print(f"  {lote[len(prefijo):]:90} {len(objetos):5} obj {sum(objetos.values()) / 1e6:10.1f} MB")
    if not lotes:
        print(f"No hay lotes de ejecuciones anteriores en {base}. Nada que reparar")
        return
    activas = cedidas_en_ejecucion()
    if activas:
        sys.exit(f"Hay ejecuciones de Cedidas en curso {activas}: esperar a que terminen. No se escribe nada")
    objetos = {k: v for contenido in lotes.values() for k, v in contenido.items()}
    destino = f"{RESPALDO_LOTES_CEDIDAS}/{marca}/"
    if not APLICAR:
        print(f"Simulacion: {len(lotes)} lotes ({len(objetos)} objetos, {sum(objetos.values()) / 1e6:.1f} MB) se copian a s3://{bucket}/{destino},"
              f" se comparan por tamano y solo despues se borran de {base}. La proxima ejecucion de Cedidas extrae un lote nuevo. No se escribio nada")
        return
    with ThreadPoolExecutor(16) as hilos:
        list(hilos.map(lambda k: s3.copy({"Bucket": bucket, "Key": k}, bucket, destino + k), objetos))
    copiados = listar(bucket, destino)
    distintos = [k for k, tam in objetos.items() if copiados.get(destino + k) != tam]
    if distintos:
        sys.exit(f"El respaldo no quedo igual en {len(distintos)} objetos {distintos[:5]}. No se borro nada")
    inventario = {"base": base, "respaldo": f"s3://{bucket}/{destino}", "lotes": sorted(lotes), "objetos": objetos}
    s3.put_object(Bucket=bucket, Key=destino + "inventario.json", Body=json.dumps(inventario, indent=1).encode("utf-8"), ContentType="application/json")
    guardar_respaldo("lotes-propios-cedidas", inventario)
    claves = list(objetos)
    for inicio in range(0, len(claves), 1000):
        respuesta = s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in claves[inicio:inicio + 1000]], "Quiet": True})
        if respuesta.get("Errors"):
            sys.exit(f"Errores al borrar: {respuesta['Errors'][:3]}")
    quedan = sum(len(listar(bucket, lote)) for lote in lotes)
    print(f"Copiados y verificados en s3://{bucket}/{destino} ({len(objetos)} objetos); borrados de {base}; quedan {quedan}."
          f" Para volver atras: copiar de vuelta lo listado en s3://{bucket}/{destino}inventario.json")


def cambiar_rutas(nodo, vieja, nueva, cambios):
    if isinstance(nodo, dict):
        return {k: cambiar_rutas(v, vieja, nueva, cambios) for k, v in nodo.items()}
    if isinstance(nodo, list):
        return [cambiar_rutas(v, vieja, nueva, cambios) for v in nodo]
    if isinstance(nodo, str) and nodo.startswith(vieja + "/"):
        cambios.append(nodo)
        return nueva + nodo[len(vieja):]
    return nodo


def tiene_datos(uri):
    bucket, key = partes(uri)
    return s3.list_objects_v2(Bucket=bucket, Prefix=key.rstrip("/") + "/", MaxKeys=1).get("KeyCount", 0) > 0


def parametros_cedidas():
    base, _ = base_y_tablas()
    actual, version = json_actual(ASSETS, PARAMETROS_CEDIDAS)
    cambios = []
    nuevo = cambiar_rutas(actual, BRONCE_CEDIDAS_ANTERIOR, base, cambios)
    faltan = [r for r in cambios if not tiene_datos(base + r[len(BRONCE_CEDIDAS_ANTERIOR):])]
    print(f"  s3://{ASSETS}/{PARAMETROS_CEDIDAS} | lote {actual.get('lote_cargue_id')} | id {actual.get('id_ejecucion')} | version {version}")
    for ruta in cambios:
        print(f"  {ruta[len(BRONCE_CEDIDAS_ANTERIOR) + 1:]:60} {'SIN DATOS en la ruta nueva' if ruta in faltan else 'con datos en la ruta nueva'}")
    if not cambios:
        print("El JSON no tiene rutas en la ruta anterior. Nada que reparar")
        return
    if faltan:
        sys.exit(f"{len(faltan)} rutas sin datos en la ruta nueva: primero reparar lote-cedidas. No se escribe nada")
    if not APLICAR:
        print(f"Simulacion: {len(cambios)} rutas por cambiar. No se escribio nada")
        return
    guardar_respaldo("parametros-cedidas", actual)
    s3.put_object(Bucket=ASSETS, Key=PARAMETROS_CEDIDAS, Body=json.dumps(nuevo, ensure_ascii=False, indent=2).encode("utf-8"), ContentType="application/json")
    revisado, _ = json_actual(ASSETS, PARAMETROS_CEDIDAS)
    quedan = []
    cambiar_rutas(revisado, BRONCE_CEDIDAS_ANTERIOR, base, quedan)
    print(f"Escrito. Rutas en la ruta anterior: {len(quedan)} (version anterior {version}, se puede recuperar por versionado)")


def contrato_emisiones():
    actuales = {}
    for caso in CASOS_EMISIONES:
        contenido, version = json_actual(ASSETS, f"{caso}/parametros_extraccion.json")
        actuales[caso] = (contenido, version)
        print(f"  {caso}: lote {contenido.get('lote_cargue_id')} | id {contenido.get('id_ejecucion')} | silver {contenido.get('estado_preparacion_silver')} | gold {contenido.get('estado_gold_scd')}")
    objetivo = max(int(c.get("lote_cargue_id") or 0) for c, _ in actuales.values())
    atrasados = [caso for caso, (c, _) in actuales.items() if int(c.get("lote_cargue_id") or 0) != objetivo]
    if not atrasados:
        print(f"Los 3 contratos son del lote {objetivo}. Nada que reparar")
        return
    elegidas = {}
    for caso in atrasados:
        key = f"{caso}/parametros_extraccion.json"
        for v in [x for x in s3.list_object_versions(Bucket=ASSETS, Prefix=key).get("Versions", []) if x["Key"] == key]:
            contenido = json.loads(s3.get_object(Bucket=ASSETS, Key=key, VersionId=v["VersionId"])["Body"].read().decode("utf-8-sig"))
            if int(contenido.get("lote_cargue_id") or 0) == objetivo and contenido.get("estado_preparacion_silver") == "SUCCESS":
                elegidas[caso] = (v, contenido)
                break
        if caso in elegidas:
            v, contenido = elegidas[caso]
            print(f"  {caso}: se restaura la version del {v['LastModified']:%Y-%m-%d %H:%M:%S} UTC (lote {objetivo}, silver SUCCESS, gold {contenido.get('estado_gold_scd')})")
        else:
            print(f"  {caso}: no hay ninguna version del lote {objetivo} con silver SUCCESS")
    if len(elegidas) != len(atrasados):
        sys.exit("Falta alguna version buena: hay que volver a ejecutar Emisiones. No se escribe nada")
    if not APLICAR:
        print(f"Simulacion: {len(elegidas)} contratos por restaurar al lote {objetivo}. No se escribio nada")
        return
    for caso, (v, _) in elegidas.items():
        key = f"{caso}/parametros_extraccion.json"
        guardar_respaldo(f"contrato-{caso}", actuales[caso][0])
        s3.copy_object(Bucket=ASSETS, Key=key, CopySource={"Bucket": ASSETS, "Key": key, "VersionId": v["VersionId"]},
                       ContentType="application/json", MetadataDirective="REPLACE")
        print(f"  {caso}: restaurado; ahora lote {json_actual(ASSETS, key)[0].get('lote_cargue_id')}")


def pymes():
    tabla = ddb.Table(f"niif-{ENV}-prg-programaciones")
    llave = {"PK": "PROGRAMACION#EMISIONES", "SK": "METADATA"}
    item = tabla.get_item(Key=llave, ConsistentRead=True).get("Item")
    if not item:
        sys.exit("No existe PROGRAMACION#EMISIONES. No se escribe nada")
    productos = ((item.get("filtros") or {}).get("generales") or {}).get("productos") or []
    nuevos = [p for p in productos if str(p) != PYMES]
    print(f"  filtros.generales.productos: {len(productos)} productos | con {PYMES}: {len(nuevos) != len(productos)}")
    if len(nuevos) == len(productos):
        print(f"{PYMES} no esta en la programacion. Nada que reparar")
        return
    if not APLICAR:
        print(f"Simulacion: se quita {PYMES}. No se escribio nada")
        return
    guardar_respaldo("programacion-emisiones", item)
    tabla.update_item(Key=llave, UpdateExpression="SET filtros.generales.productos = :p",
                      ConditionExpression="filtros.generales.productos = :antes", ExpressionAttributeValues={":p": nuevos, ":antes": productos})
    print(f"Escrito: {PYMES} fuera de filtros.generales.productos")


def ultima_ejecucion_cedidas():
    arn = f"arn:aws:states:us-east-1:{cuenta}:stateMachine:{MAQUINA_CEDIDAS}"
    ejecuciones = sfn.list_executions(stateMachineArn=arn, maxResults=1)["executions"]
    if not ejecuciones:
        sys.exit(f"{MAQUINA_CEDIDAS} no tiene ejecuciones")
    ejecucion = ejecuciones[0]
    if ejecucion["status"] in ("RUNNING", "SUCCEEDED"):
        sys.exit(f"La ultima ejecucion {ejecucion['name']} esta {ejecucion['status']}: no hay nada que completar")
    for pagina in sfn.get_paginator("get_execution_history").paginate(executionArn=ejecucion["executionArn"]):
        for evento in pagina["events"]:
            detalle = evento.get("stateExitedEventDetails") or {}
            if detalle.get("name") in ("ConfigurarPrimasCedidas", "UsarConfiguracionExistente"):
                return ejecucion, json.loads(detalle["output"])["configuracion"]["Payload"]["resultado"]
    sys.exit(f"No se encontro la configuracion de {ejecucion['name']}")


def tarea(paso, resultado):
    definicion = json.loads(sfn.describe_state_machine(stateMachineArn=f"arn:aws:states:us-east-1:{cuenta}:stateMachine:{MAQUINA_CEDIDAS}")["definition"])
    estados = {}

    def recorrer(nodo):
        for nombre, estado in nodo.get("States", {}).items():
            estados[nombre] = estado
            for rama in estado.get("Branches", []):
                recorrer(rama)

    recorrer(definicion)
    parametros = estados[PASOS_CEDIDAS[paso]].get("Parameters", {})
    if paso.startswith("crawler"):
        return {"crawler": parametros["Name"]}
    argumentos = {}
    for clave, valor in parametros.get("Arguments", {}).items():
        if clave.endswith(".$"):
            patron = re.fullmatch(r"(?:States\.Format\('\{\}', )?\$\.configuracion\.Payload\.resultado\.(\w+)\)?", valor)
            if not patron or patron.group(1) not in resultado:
                sys.exit(f"No se puede resolver {valor}")
            argumentos[clave[:-2]] = str(resultado[patron.group(1)])
        else:
            argumentos[clave] = valor
    return {"job": parametros["JobName"], "argumentos": argumentos}


def cedidas(paso):
    ejecucion, resultado = ultima_ejecucion_cedidas()
    print(f"  ejecucion {ejecucion['name']} | {ejecucion['status']} | periodo {resultado.get('periodoNegocio')} | lote {resultado.get('loteCargueId')}")
    if paso == "datos":
        for nombre in PASOS_CEDIDAS:
            print(f"  {nombre}: {json.dumps(tarea(nombre, resultado), ensure_ascii=False)}")
        return
    if paso in PASOS_QUE_LEEN_PARAMETROS:
        actual, _ = json_actual(ASSETS, PARAMETROS_CEDIDAS)
        viejas = []
        cambiar_rutas(actual, BRONCE_CEDIDAS_ANTERIOR, "", viejas)
        if str(actual.get("lote_cargue_id")) != str(resultado.get("loteCargueId")):
            sys.exit(f"parametros_extraccion.json es del lote {actual.get('lote_cargue_id')}, no del {resultado.get('loteCargueId')}. No se lanza nada")
        if viejas:
            sys.exit(f"parametros_extraccion.json tiene {len(viejas)} rutas en la ruta anterior: reparar parametros-cedidas. No se lanza nada")
    t = tarea(paso, resultado)
    if not APLICAR:
        print(f"Simulacion: se lanzaria {json.dumps(t, ensure_ascii=False)}. No se lanzo nada")
        return
    if "crawler" in t:
        glue.start_crawler(Name=t["crawler"])
        time.sleep(20)
        while glue.get_crawler(Name=t["crawler"])["Crawler"]["State"] != "READY":
            print(f"  {datetime.now(timezone.utc):%H:%M:%S} UTC {t['crawler']} en ejecucion", flush=True)
            time.sleep(30)
        ultimo = glue.get_crawler(Name=t["crawler"])["Crawler"].get("LastCrawl", {})
        print(f"Termino: {ultimo.get('Status')} {str(ultimo.get('ErrorMessage', ''))[:400]}")
        return
    if any(r["JobRunState"] in ACTIVOS for r in glue.get_job_runs(JobName=t["job"], MaxResults=10)["JobRuns"]):
        sys.exit(f"{t['job']} ya tiene una ejecucion activa. No se lanza otra")
    id_job = glue.start_job_run(JobName=t["job"], Arguments=t["argumentos"])["JobRunId"]
    while True:
        r = glue.get_job_run(JobName=t["job"], RunId=id_job)["JobRun"]
        print(f"  {datetime.now(timezone.utc):%H:%M:%S} UTC {t['job']} {r['JobRunState']} {r.get('ExecutionTime', 0)} s", flush=True)
        if r["JobRunState"] not in ACTIVOS:
            print(f"Termino: {r['JobRunState']} {str(r.get('ErrorMessage', ''))[:600]}")
            return
        time.sleep(60)


CONFIG_SCD = {"pcr_vida": "pcr-vida/config_scd_pcr_vida.json", "generales": "generales/config_scd_generales.json",
              "satelites": "satelites/config_scd_satelites.json", "primas_cedidas": "primas-cedidas/config_scd_primas_cedidas.json"}


def rutas_gold(caso):
    config, _ = json_actual(ASSETS, CONFIG_SCD[caso])
    gold = str((config.get("salida") or {}).get("ruta_gold", "")).replace("{env}", ENV).rstrip("/")
    if not gold.startswith(f"s3://alfa-datalake-{ENV}-gold/"):
        sys.exit(f"{CONFIG_SCD[caso]}: salida.ruta_gold {gold or '(vacia)'} no es del Gold de {ENV}. No se escribe nada")
    bucket, prefijo = partes(gold + "/")
    tramos = prefijo.rstrip("/").split("/")
    control = "/".join(tramos[:-1] + ["_control_scd", tramos[-1]]) + "/periodo_activo.json"
    return bucket, prefijo, control, f"respaldo_scd/{tramos[-1]}/"


def tamano(bucket, key):
    try:
        return s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
    except Exception:
        return None


def scd_en_ejecucion():
    return [r["Id"] for r in glue.get_job_runs(JobName=f"niif-{ENV}-scd", MaxResults=50)["JobRuns"] if r["JobRunState"] in ACTIVOS]


def gold_respaldar_y_vaciar(caso):
    bucket, prefijo, control, base = rutas_gold(caso)
    objetos = listar(bucket, prefijo)
    tamano_control = tamano(bucket, control)
    if tamano_control is not None:
        objetos[control] = tamano_control
    print(f"  Gold s3://{bucket}/{prefijo}: {len(objetos) - (tamano_control is not None)} objetos, {sum(objetos.values()) / 1e6:.1f} MB"
          f" | control s3://{bucket}/{control}: {'existe' if tamano_control is not None else 'no existe'}")
    if not objetos:
        print("El Gold y su control ya estan vacios. Nada que reparar")
        return
    activos = scd_en_ejecucion()
    if activos:
        sys.exit(f"niif-{ENV}-scd tiene ejecuciones activas {activos}: esperar a que terminen. No se escribe nada")
    destino = f"{base}{marca}/"
    if not APLICAR:
        print(f"Simulacion: se copian {len(objetos)} objetos a s3://{bucket}/{destino}, se comparan por tamano y solo despues se borran del Gold."
              " El SCD hara primera carga con el Silver nuevo. No se escribio nada")
        return
    for key in objetos:
        s3.copy({"Bucket": bucket, "Key": key}, bucket, destino + key)
    copiados = listar(bucket, destino)
    distintos = [k for k, tam in objetos.items() if copiados.get(destino + k) != tam]
    if distintos:
        sys.exit(f"El respaldo no quedo igual en {len(distintos)} objetos {distintos[:5]}. No se borro nada del Gold")
    inventario = {"caso": caso, "gold": f"s3://{bucket}/{prefijo}", "control": f"s3://{bucket}/{control}",
                  "respaldo": f"s3://{bucket}/{destino}", "objetos": objetos}
    s3.put_object(Bucket=bucket, Key=destino + "inventario.json", Body=json.dumps(inventario, indent=1).encode("utf-8"), ContentType="application/json")
    guardar_respaldo(f"gold-{caso}", inventario)
    claves = list(objetos)
    for inicio in range(0, len(claves), 1000):
        s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in claves[inicio:inicio + 1000]], "Quiet": True})
    quedan = len(listar(bucket, prefijo)) + (tamano(bucket, control) is not None)
    print(f"Respaldo verificado en s3://{bucket}/{destino} ({len(objetos)} objetos). Gold vaciado; quedan {quedan} objetos."
          f" Para volver atras: reparar gold-revertir {caso} aplicar")


def gold_revertir(caso):
    bucket, prefijo, control, base = rutas_gold(caso)
    marcas = sorted({k[len(base):].split("/")[0] for k in listar(bucket, base)})
    if not marcas:
        sys.exit(f"No hay respaldos en s3://{bucket}/{base}. No se escribe nada")
    destino = f"{base}{marcas[-1]}/"
    inventario = json.loads(s3.get_object(Bucket=bucket, Key=destino + "inventario.json")["Body"].read().decode("utf-8"))
    print(f"  respaldos: {marcas} | se usa el ultimo: s3://{bucket}/{destino} ({len(inventario['objetos'])} objetos)")
    actuales = listar(bucket, prefijo)
    if actuales:
        sys.exit(f"El Gold tiene {len(actuales)} objetos (ya se escribio otro Gold): no se mezclan. Vaciarlo antes con 'reparar gold {caso} aplicar'. No se escribe nada")
    if not APLICAR:
        print(f"Simulacion: se devuelven {len(inventario['objetos'])} objetos al Gold y su control. No se escribio nada")
        return
    for key in inventario["objetos"]:
        s3.copy({"Bucket": bucket, "Key": destino + key}, bucket, key)
    distintos = [k for k, tam in inventario["objetos"].items() if tamano(bucket, k) != tam]
    if distintos:
        sys.exit(f"No quedaron iguales {len(distintos)} objetos {distintos[:5]}; el respaldo sigue en s3://{bucket}/{destino}")
    print(f"Gold restaurado desde s3://{bucket}/{destino} ({len(inventario['objetos'])} objetos). Ejecutar el crawler de Gold para el catalogo")


def contrato_cedidas():
    arn = f"arn:aws:states:us-east-1:{cuenta}:stateMachine:{MAQUINA_CEDIDAS}"
    ejecuciones = sfn.list_executions(stateMachineArn=arn, maxResults=1)["executions"]
    if not ejecuciones:
        sys.exit(f"{MAQUINA_CEDIDAS} no tiene ejecuciones. No se escribe nada")
    ejecucion, lote = ejecuciones[0], None
    for pagina in sfn.get_paginator("get_execution_history").paginate(executionArn=ejecucion["executionArn"]):
        for evento in pagina["events"]:
            detalle = evento.get("stateExitedEventDetails") or {}
            if detalle.get("name") in ("ConfigurarPrimasCedidas", "UsarConfiguracionExistente"):
                lote = str(json.loads(detalle["output"])["configuracion"]["Payload"]["resultado"].get("loteCargueId"))
    if not lote:
        sys.exit(f"No se encontro el lote de {ejecucion['name']}. No se escribe nada")
    key = PARAMETROS_CEDIDAS
    actual, _ = json_actual(ASSETS, key)
    print(f"  ultima ejecucion {ejecucion['name']} | {ejecucion['status']} | lote {lote} | parametros_extraccion.json con lote {actual.get('lote_cargue_id')}")
    if str(actual.get("lote_cargue_id")) == lote:
        print(f"El contrato de Cedidas ya es del lote {lote}. Nada que reparar")
        return
    for v in [x for x in s3.list_object_versions(Bucket=ASSETS, Prefix=key).get("Versions", []) if x["Key"] == key]:
        contenido = json.loads(s3.get_object(Bucket=ASSETS, Key=key, VersionId=v["VersionId"])["Body"].read().decode("utf-8-sig"))
        if str(contenido.get("lote_cargue_id")) == lote:
            print(f"  se restaura la version del {v['LastModified']:%Y-%m-%d %H:%M:%S} UTC (lote {lote})")
            if not APLICAR:
                print("Simulacion: no se escribio nada")
                return
            guardar_respaldo("contrato-cedidas", actual)
            s3.copy_object(Bucket=ASSETS, Key=key, CopySource={"Bucket": ASSETS, "Key": key, "VersionId": v["VersionId"]},
                           ContentType="application/json", MetadataDirective="REPLACE")
            print(f"Restaurado; ahora lote {json_actual(ASSETS, key)[0].get('lote_cargue_id')}. Revisar despues: reparar parametros-cedidas")
            return
    sys.exit(f"No hay ninguna version del lote {lote}. No se escribe nada")


print(f"Reparar {ACCION} en {ENV}, modo {MODO}")
if ACCION == "lote-cedidas":
    lote_cedidas()
elif ACCION == "lotes-propios-cedidas":
    lotes_propios_cedidas()
elif ACCION == "parametros-cedidas":
    parametros_cedidas()
elif ACCION == "contrato-emisiones":
    contrato_emisiones()
elif ACCION == "pymes":
    pymes()
elif ACCION == "contrato-cedidas":
    contrato_cedidas()
elif ACCION.startswith("gold-revertir:"):
    gold_revertir(ACCION.split(":", 1)[1])
elif ACCION.startswith("gold:"):
    gold_respaldar_y_vaciar(ACCION.split(":", 1)[1])
else:
    cedidas(ACCION.split(":", 1)[1])
EOF
}

conexion_oracle() {
  aws dynamodb get-item --table-name "niif-$AMBIENTE-cnf-mallas" \
    --key '{"PK":{"S":"MALLA#SATELITES"},"SK":{"S":"EXTRACCION"}}' \
    --query 'Item.fuente.M.connection_name.S' --output text
}

querytimeout() {
  local JOB="niif-$AMBIENTE-extraccion-estandar-emisiones" ESPERA_MAXIMA_MIN=60
  local ROLE RED CONN GV ST LIMITE
  ROLE=$(aws glue get-job --job-name "$JOB" --query 'Job.Role' --output text)
  RED=$(aws glue get-job --job-name "$JOB" --query 'Job.Connections.Connections[0]' --output text)
  CONN=$(conexion_oracle)
  [[ "$CONN" == *connection* ]] || { echo "  FALTA  no se pudo leer la conexion de Oracle en cnf-mallas"; return; }
  echo "Conexion de Oracle (la misma de la extraccion): $CONN"
  GV=$(aws glue get-job --job-name "$JOB" --query 'Job.GlueVersion' --output text)
  cat > "$DIR/prueba.py" <<PY
import re, time
from pyspark.context import SparkContext
from pyspark.sql import SparkSession
from awsglue.context import GlueContext
sc = SparkContext.getOrCreate(); gc = GlueContext(sc); jvm = sc._jvm
spark = SparkSession.builder.getOrCreate()
c = gc.extract_jdbc_conf("$CONN"); url = c.get("fullUrl") or c["url"]
jvm.java.lang.Class.forName("oracle.jdbc.OracleDriver")
TOPE = $TOPE
SONDA = {"oracle.net.keepAlive": "true", "oracle.net.TCP_KEEPIDLE": "300",
         "oracle.net.TCP_KEEPINTERVAL": "60", "oracle.net.TCP_KEEPCOUNT": "5"}
SQL_SIN_FILAS = ("SELECT COUNT(*) FROM (SELECT LEVEL n FROM DUAL CONNECT BY LEVEL <= 200000) a "
                 "CROSS JOIN (SELECT LEVEL n FROM DUAL CONNECT BY LEVEL <= 100000) b")
SQL_CON_FILAS = "SELECT LEVEL n, RPAD('x', 100, 'x') relleno FROM DUAL CONNECT BY LEVEL <= 1000000"

def limpiar(texto):
    return str(texto).replace(c["password"], "***").replace(url, "<url>")[:300]

def codigos(error):
    return ",".join(sorted(set(re.findall(r"ORA-\d{5}", str(error))))) or type(error).__name__

def conectar():
    p = jvm.java.util.Properties(); p.setProperty("user", c["user"]); p.setProperty("password", c["password"])
    for k, v in SONDA.items(): p.setProperty(k, v)
    return jvm.java.sql.DriverManager.getConnection(url, p)

def veredicto(error, total):
    if error is not None and "ORA-01013" in codigos(error):
        return "CORTA_A_TIEMPO" if total <= TOPE + 30 else "CORTA_TARDE"
    if error is not None:
        return "ERROR_DISTINTO"
    return "INVALIDA_TERMINO_ANTES_DEL_TOPE" if total < TOPE else "NO_CORTA"

def caso_jdbc(nombre, sql, filas_por_viaje):
    cn = conectar()
    st = cn.createStatement(); st.setQueryTimeout(TOPE); st.setFetchSize(filas_por_viaje)
    t0 = time.time(); primera = None; filas = 0; error = None
    try:
        rs = st.executeQuery(sql)
        while rs.next():
            filas += 1
            if primera is None: primera = time.time() - t0
    except Exception as e:
        error = e
    total = time.time() - t0
    try:
        r = cn.createStatement().executeQuery("SELECT 1 FROM DUAL"); r.next(); viva = "si"
    except Exception as e:
        viva = "no (" + codigos(e) + ")"
    finally:
        try: cn.close()
        except Exception: pass
    print("PRUEBA|%s|%s|tope=%ss|total=%.1fs|primera_fila=%s|filas=%d|error=%s|conexion_sigue_viva=%s" % (
        nombre, veredicto(error, total), TOPE, total,
        "%.1fs" % primera if primera is not None else "ninguna", filas,
        codigos(error) if error is not None else "ninguno", viva), flush=True)
    if error is not None: print("DETALLE|%s|%s" % (nombre, limpiar(error)), flush=True)

def caso_spark(nombre, sql):
    opciones = {"url": url, "user": c["user"], "password": c["password"], "driver": "oracle.jdbc.OracleDriver",
                "dbtable": "(" + sql + ") t", "fetchsize": "1000", "queryTimeout": str(TOPE)}
    opciones.update(SONDA)
    t0 = time.time(); error = None
    try:
        spark.read.format("jdbc").options(**opciones).load().collect()
    except Exception as e:
        error = e
    total = time.time() - t0
    intentos = re.search(r"failed (\d+) times", str(error)) if error is not None else None
    estado = veredicto(error, total) if intentos is None else ("CORTA_A_TIEMPO" if "ORA-01013" in codigos(error) else "ERROR_DISTINTO")
    print("PRUEBA|%s|%s|tope=%ss|total=%.1fs|intentos_de_spark=%s|spark.task.maxFailures=%s|error=%s" % (
        nombre, estado, TOPE, total, intentos.group(1) if intentos else "1",
        spark.conf.get("spark.task.maxFailures", "por defecto"),
        codigos(error) if error is not None else "ninguno"), flush=True)
    if error is not None: print("DETALLE|%s|%s" % (nombre, limpiar(error)), flush=True)

cn = conectar()
print("Glue/Spark:", sc.version, "| Java:", jvm.java.lang.System.getProperty("java.version"),
      "| Driver Oracle:", cn.getMetaData().getDriverVersion(), flush=True)
cn.close()
caso_jdbc("A_ANTES_DE_LA_PRIMERA_FILA", SQL_SIN_FILAS, 1000)
caso_jdbc("B_MIENTRAS_TRAE_FILAS", SQL_CON_FILAS, 1)
caso_spark("C_SPARK_ANTES_DE_LA_PRIMERA_FILA", SQL_SIN_FILAS)
print("PRUEBA|FIN", flush=True)
PY
  echo "== Prueba del tope por consulta (queryTimeout). Job de referencia: $JOB | Glue $GV | tope: $TOPE segundos"
  SID="prueba-querytimeout-$(date +%s)"
  aws glue create-session --id "$SID" --role "$ROLE" --glue-version "$GV" --worker-type G.1X --number-of-workers 2 \
    --idle-timeout 30 --command Name=glueetl,PythonVersion=3 --connections Connections="$RED" \
    --query 'Session.Status' --output text || { echo "  FALTA  no se pudo crear la sesion de Glue"; SID=""; return; }
  until [ "$(aws glue get-session --id "$SID" --query 'Session.Status' --output text)" = "READY" ]; do sleep 10; done
  echo "Sesion lista: $SID"
  ST=$(aws glue run-statement --session-id "$SID" --code "file://$DIR/prueba.py" --query Id --output text)
  LIMITE=$(( $(date +%s) + ESPERA_MAXIMA_MIN * 60 ))
  until [[ "$(aws glue get-statement --session-id "$SID" --id "$ST" --query 'Statement.State' --output text)" =~ AVAILABLE|ERROR|CANCELLED ]]; do
    if [ "$(date +%s)" -gt "$LIMITE" ]; then
      echo "PRUEBA|SIN_RESPUESTA|pasaron $ESPERA_MAXIMA_MIN minutos; se cancela la sentencia (el tope no corto)"
      aws glue cancel-statement --session-id "$SID" --id "$ST" >/dev/null 2>&1 || true
      break
    fi
    sleep 15
  done
  aws glue get-statement --session-id "$SID" --id "$ST" --query 'Statement.Output.[Data.TextPlain,ErrorValue]' --output text
}

vigentes() {
  local JOB="niif-$AMBIENTE-extraccion-estandar-emisiones" ROLE RED CONN GV ST LIMITE
  ROLE=$(aws glue get-job --job-name "$JOB" --query 'Job.Role' --output text)
  RED=$(aws glue get-job --job-name "$JOB" --query 'Job.Connections.Connections[0]' --output text)
  CONN=$(conexion_oracle)
  [[ "$CONN" == *connection* ]] || { echo "  FALTA  no se pudo leer la conexion de Oracle en cnf-mallas"; return; }
  echo "Conexion de Oracle (la misma de la extraccion): $CONN"
  GV=$(aws glue get-job --job-name "$JOB" --query 'Job.GlueVersion' --output text)
  python3 - "$FILA" "$CONN" > "$DIR/vigentes.py" <<'EOF'
import json, sys
control = json.load(open(sys.argv[1], encoding="utf-8"))["asignar"]["controlExtraccion"]
print("CONEXION =", repr(sys.argv[2]))
print("UNIVERSO =", repr(control["universo_vigente"]["consulta_sql"]))
consultas = control["consultas_vigentes"]
print("CONSULTAS =", repr(consultas))
a_la_vez = int(control["max_concurrencia_jdbc"])
print("TABLAS_A_LA_VEZ, POR_TABLA =", (a_la_vez, max(1, int(control["max_sesiones_oracle"]) // a_la_vez)))
ciclo = json.load(open(sys.argv[1].replace("32-satelites-extraccion", "31-satelites-ciclo"), encoding="utf-8"))["asignar"]["ciclos"]
fases = {}
for tabla in (x for c in ciclo for s in c["segmentos"] for x in s["tablas"]):
    if tabla["tabla_relativa"] in consultas:
        fases.setdefault(int(tabla["fase"]), []).append(tabla["tabla_relativa"])
print("FASES =", repr(sorted(fases.items())))
print(r"""
import re, time
from concurrent.futures import ThreadPoolExecutor
from pyspark.context import SparkContext
from pyspark.sql import SparkSession
from awsglue.context import GlueContext
sc = SparkContext.getOrCreate(); gc = GlueContext(sc); jvm = sc._jvm
spark = SparkSession.builder.getOrCreate()
c = gc.extract_jdbc_conf(CONEXION); url = c.get("fullUrl") or c["url"]
ESQUEMA, LOTE, TOPE, LIMITE, MINIMO_POR_PRODUCTO = "ACSELE_ALFA.", 5000, 180, 2400, 30
PRODUCTOS = "'Practiseguro','VidaAp','SalvaFactura','Exequias','PetLover','ProteccionVida','ProteccionSalud','ExequiasTradicional'"
MARCA = re.compile(r"\{VIGENTES:(\w+):([\w.]+)\}")
LLAVES = ("OPERATIONPK", "PRODUCTID", "POLICY_ID", "POLICY_DCOID", "IDDCOEVENT", "RISK_DCOID")

def limpiar(texto):
    codigos = re.findall(r"ORA-\d{5}[^\n]{0,120}", str(texto).replace(c["password"], "***").replace(url, "<url>"))
    return codigos[0] if codigos else type(texto).__name__

base = UNIVERSO.replace("{SCHEMA}.", ESQUEMA).replace("{START_DATE}", "2026-06-01").replace("{END_DATE}", "2026-07-01")
def leer(sql):
    return spark.read.format("jdbc").options(url=url, user=c["user"], password=c["password"], driver="oracle.jdbc.OracleDriver",
                                             dbtable="(" + sql + ") t", fetchsize="20000").load()

inicio = time.time()
universo = leer(base).cache(); total = universo.count()
print("MEDICION|universo|%.1f s|%d filas" % (time.time() - inicio, total), flush=True)
nombres = {x.strip("'") for x in PRODUCTOS.split(",")}
por_operacion, por_producto = {}, {}
for f in universo.collect():
    nombre = (f["DESCRIPTION"] or "").strip()
    if nombre in nombres:
        por_operacion.setdefault(int(f["OPERATIONPK"]), []).append(f); por_producto.setdefault(nombre, set()).add(int(f["OPERATIONPK"]))
operaciones = len(por_operacion); total_lotes = -(-operaciones // LOTE)

def armar_lote(numero):
    elegidas = []
    for nombre, ids in sorted(por_producto.items()):
        ids = sorted(ids); cupo = min(len(ids), max(MINIMO_POR_PRODUCTO, LOTE * len(ids) // operaciones))
        salto = len(ids) / float(cupo); corrimiento = int(salto * numero / float(POR_TABLA))
        propias = sorted({ids[min(len(ids) - 1, int(i * salto) + corrimiento)] for i in range(cupo)}); elegidas += propias
        print("MEDICION|lote %d|%s|%d de %d operaciones" % (numero + 1, nombre, len(propias), len(ids)), flush=True)
    filas = [f for operacion in elegidas for f in por_operacion[operacion]]
    return {k: sorted({int(f[k]) for f in filas if f[k] is not None}) for k in LLAVES}

def lista(valores, m):
    datos = valores[m.group(1)]
    partes = [datos[i:i + 1000] for i in range(0, len(datos), 1000)]
    return "(" + " OR ".join("%s IN (%s)" % (m.group(2), ",".join(map(str, p))) for p in partes) + ")" if partes else "1 = 0"

def consultar(sql, valores):
    cn = None; t0 = time.time()
    try:
        p = jvm.java.util.Properties(); p.setProperty("user", c["user"]); p.setProperty("password", c["password"])
        cn = jvm.java.sql.DriverManager.getConnection(url, p); cn.setReadOnly(True)
        st = cn.createStatement(); st.setQueryTimeout(TOPE); t0 = time.time()
        rs = st.executeQuery("SELECT COUNT(*) FROM (" + MARCA.sub(lambda m: lista(valores, m), sql.replace("{SCHEMA}.", ESQUEMA)) + ")"); rs.next()
        return time.time() - t0, rs.getString(1), None
    except Exception as e:
        return time.time() - t0, 0, limpiar(e)
    finally:
        try: cn.close()
        except Exception: pass

def medir(tabla):
    sql = CONSULTAS[tabla]; llaves = {k for k, _ in MARCA.findall(sql)}
    lotes = total_lotes if llaves - {"PRODUCTID"} else 1
    if time.time() - comienzo > LIMITE:
        print("MEDICION|%s|sin medir, se acabo el tiempo" % tabla, flush=True); return tabla, 0.0, True
    usados = VALORES[:min(POR_TABLA, lotes)]
    with ThreadPoolExecutor(len(usados)) as grupo:
        salidas = list(grupo.map(lambda v: consultar(sql, v), usados))
    tiempos = [s[0] for s in salidas]; errores = sorted({s[2] for s in salidas if s[2]})
    minutos = sum(tiempos) / len(tiempos) * lotes / min(POR_TABLA, lotes) / 60
    print("MEDICION|%s|%s s por lote|%s filas|%d lotes|%.1f min estimados|%s" % (
        tabla, "/".join("%.1f" % t for t in tiempos), "/".join(str(s[1]) for s in salidas), lotes, minutos, "; ".join(errores) or "bien"), flush=True)
    return tabla, minutos, bool(errores)

if not operaciones:
    print("MEDICION|DETENIDA|no hay vigentes de Satelites; no se mide ninguna tabla", flush=True); FASES = []
jvm.java.lang.Class.forName("oracle.jdbc.OracleDriver")
VALORES = [armar_lote(n) for n in range(POR_TABLA)] if operaciones else []
comienzo, suma, medidas, malas = time.time(), 0.0, 0, []
for fase, tablas in FASES:
    with ThreadPoolExecutor(TABLAS_A_LA_VEZ) as grupo:
        resultados = list(grupo.map(medir, tablas))
    turnos = [0.0] * TABLAS_A_LA_VEZ
    for tabla, minutos, mala in resultados:
        turnos[turnos.index(min(turnos))] += minutos; medidas += 1
        if mala: malas.append(tabla)
    suma += max(turnos)
    print("MEDICION|FASE %s|%d tablas|%.0f min estimados" % (fase, len(tablas), max(turnos)), flush=True)
print("MEDICION|RESUMEN|%d tablas|%d con problema %s|vigentes de Satelites: %d h %02d min con %d tablas a la vez y %d conexiones por tabla, sin contar el traslado de los datos" % (
    medidas, len(malas), malas, int(round(suma)) // 60, int(round(suma)) % 60, TABLAS_A_LA_VEZ, POR_TABLA), flush=True)
""")
EOF
  echo "== Tiempo de las consultas de vigentes de Satelites con lotes de todos los productos (solo lectura)"
  SID="medir-vigentes-$(date +%s)"
  aws glue create-session --id "$SID" --role "$ROLE" --glue-version "$GV" --worker-type G.1X --number-of-workers 2 \
    --idle-timeout 30 --command Name=glueetl,PythonVersion=3 --connections Connections="$RED" \
    --query 'Session.Status' --output text || { echo "  FALTA  no se pudo crear la sesion de Glue"; SID=""; return; }
  LIMITE=$(( $(date +%s) + 600 ))
  until [ "$(aws glue get-session --id "$SID" --query 'Session.Status' --output text)" = "READY" ]; do
    [ "$(date +%s)" -lt "$LIMITE" ] || { echo "  FALTA  la sesion de Glue no quedo lista en 10 minutos"; return; }
    sleep 10
  done
  ST=$(aws glue run-statement --session-id "$SID" --code "file://$DIR/vigentes.py" --query Id --output text)
  echo "Sesion lista: $SID. Puede tardar hasta 60 minutos; no cierre CloudShell"
  LIMITE=$(( $(date +%s) + 3600 ))
  until [[ "$(aws glue get-statement --session-id "$SID" --id "$ST" --query 'Statement.State' --output text)" =~ AVAILABLE|ERROR|CANCELLED ]]; do
    if [ "$(date +%s)" -gt "$LIMITE" ]; then
      echo "  FALTA  pasaron 60 minutos; se cancela la medicion"
      aws glue cancel-statement --session-id "$SID" --id "$ST" >/dev/null 2>&1 || true
      break
    fi
    echo "  midiendo, $(date +%H:%M:%S)"
    sleep 30
  done
  aws glue get-statement --session-id "$SID" --id "$ST" --query 'Statement.Output.[Data.TextPlain,ErrorValue]' --output text
}

echo "Verificacion ambiente $AMBIENTE, modo $MODO. Hora UTC: $(date -u '+%Y-%m-%d %H:%M:%S')"
case "$MODO" in
  verificar) verificar_py despliegue ;;
  estado) verificar_py estado ;;
  flujo) verificar_py flujo ;;
  esquemas) verificar_py esquemas ;;
  querytimeout) querytimeout ;;
  vigentes) vigentes ;;
  completar) completar_py "$PASO" ;;
  reparar) reparar_py ;;
  todo)
    verificar_py despliegue; echo; verificar_py flujo
    [ "$AMBIENTE" = "prd" ] || { echo; querytimeout; } ;;
esac
echo "Salida guardada en $OUT"
}

seccion_preparar() {
AMBIENTE="${1:-}"
MODO="${2:-}"
shift 2 2>/dev/null || uso
ESCRIBE="simular"
if [ "$MODO" = "preparar" ] && [ "${1:-}" = "simular" -o "${1:-}" = "aplicar" ]; then ESCRIBE="$1"; shift; fi
PERIODO="" FECHA_EMISIONES="" FECHA_CEDIDAS="" VACIAR_GOLD="no" PROGRAMAR="si"
if [ "$AMBIENTE" = "prd" ]; then PERIODO="202606" FECHA_EMISIONES="2026-12-23T22:00" FECHA_CEDIDAS="2026-12-24T19:00"; fi
while [ $# -gt 0 ]; do
  case "$1" in
    --periodo) PERIODO="${2:-}"; shift 2 ;;
    --emisiones) FECHA_EMISIONES="${2:-}"; shift 2 ;;
    --cedidas) FECHA_CEDIDAS="${2:-}"; shift 2 ;;
    --vaciar-gold) VACIAR_GOLD="si"; shift ;;
    --sin-programar) PROGRAMAR="no"; shift ;;
    *) uso ;;
  esac
done
case "$AMBIENTE" in dev|qa|prd) ;; *) uso ;; esac
case "$MODO" in preparar|validar) ;; *) uso ;; esac
if [ "$PROGRAMAR" = "si" ] && [ -z "$PERIODO$FECHA_EMISIONES$FECHA_CEDIDAS" ]; then
  PROGRAMAR="no"
  echo "Sin --periodo, --emisiones ni --cedidas: no se revisa ni se escribe la programacion"
fi
if [ "$PROGRAMAR" = "si" ]; then
  [[ "$PERIODO" =~ ^20[0-9]{2}(0[1-9]|1[0-2])$ ]] || { echo "Falta --periodo AAAAMM (o usar --sin-programar)"; exit 1; }
  for f in "$FECHA_EMISIONES" "$FECHA_CEDIDAS"; do
    [[ "$f" =~ ^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]$ ]] || { echo "Faltan --emisiones y --cedidas con formato AAAA-MM-DDTHH:MM (o usar --sin-programar)"; exit 1; }
  done
fi

BASE="$PWD"
VERIFICAR="$SCRIPT"
MARCA=$(date +%Y%m%d-%H%M%S)
OUT="$BASE/preparar-despliegue-$AMBIENTE-$MODO-$MARCA.txt"
TMP=$(mktemp -d)
touch "$TMP/inicio"
trap 'rm -rf "$TMP"' EXIT

if ! aws glue get-job --job-name "niif-$AMBIENTE-extraccion-estandar-emisiones" --query 'Job.Name' --output text >/dev/null 2>&1; then
  echo "No existe niif-$AMBIENTE-extraccion-estandar-emisiones en esta cuenta: este CloudShell no es del ambiente $AMBIENTE"
  exit 1
fi
exec > >(sed -u -E 's/(^|[^0-9])[0-9]{12}([^0-9]|$)/\1************\2/g' | tee "$OUT") 2>&1

FALLAS=()
fase() { printf '\n======== %s\n' "$1"; }
ok() { echo "  OK     $1"; }
falta() { echo "  FALTA  $1"; FALLAS+=("$1"); }
aviso() { echo "  AVISO  $1"; }

empaquetar() {
  local zip_salidas="$BASE/despliegue-$AMBIENTE-$MODO-$MARCA.zip"
  ( cd "$BASE" && find . -maxdepth 1 -newer "$TMP/inicio" \( -name 'verificar-despliegue-*.txt' -o -name 'preparar-despliegue-*.txt' \) -print \
      | sed 's|^\./||' | zip -q "$zip_salidas" -@ ) && echo "Salidas juntas en $zip_salidas"
}

terminar() {
  local codigo="$1" texto="$2"
  fase "Resultado"
  echo "  $texto"
  for f in "${FALLAS[@]}"; do echo "  FALTA  $f"; done
  echo "Salida guardada en $OUT"
  sleep 1
  empaquetar
  exit "$codigo"
}

ejecutar_verificar() {
  local modo="$1" destino="$2"
  ( cd "$BASE" && bash "$VERIFICAR" "$AMBIENTE" "$modo" ) > "$destino" 2>&1
  sed -n '/^== Resumen/,$p' "$destino" | grep -v '^Salida guardada' | sed 's/^/  /'
}

faltas_de() {
  sed -n '/^== Resumen/,$p' "$1" | grep '^  FALTA  ' | sed 's/^  FALTA  //'
}

clasificar() {
  python3 - "$1" <<'EOF'
import re, sys
for linea in open(sys.argv[1], encoding="utf-8"):
    texto = linea.rstrip("\n")
    if not texto:
        continue
    gold = re.search(r"reparar gold (pcr_vida|generales|satelites|primas_cedidas)", texto)
    if gold:
        tipo = "GOLD:" + gold.group(1)
    elif any(marca in texto for marca in ("contratos de Emisiones", "S3 tiene la version", "publicadas en S3", "publicado en S3")):
        tipo = "EJECUCION"
    elif "cnf-mallas" in texto:
        tipo = "CNF"
    elif "mezcladas" in texto or "Conflicting directory" in texto:
        tipo = "LOTE"
    elif "Pymes" in texto:
        tipo = "PYMES"
    elif "idEjecucion ni loteCargueId" in texto:
        tipo = "PROGRAMACION"
    else:
        tipo = "DESPLIEGUE"
    print(f"{tipo}\t{texto}")
EOF
}

reparar() {
  local accion="$1" caso="${2:-}" salida="$TMP/reparar-$1${2:+-$2}.txt"
  local argumentos=(reparar "$accion")
  [ -n "$caso" ] && argumentos+=("$caso")
  ( cd "$BASE" && bash "$VERIFICAR" "$AMBIENTE" "${argumentos[@]}" simular ) > "$salida" 2>&1
  grep -v '^Salida guardada\|^Verificacion ambiente' "$salida" | sed 's/^/    /'
  if grep -q 'Nada que reparar' "$salida"; then ok "$accion${caso:+ $caso}: nada que reparar"; return; fi
  if [ "$ESCRIBE" != "aplicar" ] && grep -q 'cargar cnf-mallas' "$salida"; then aviso "$accion${caso:+ $caso}: se revisa despues de cargar cnf-mallas (con aplicar)"; return; fi
  if ! grep -q '^Simulacion' "$salida"; then falta "$accion${caso:+ $caso}: la simulacion no termino (ver la salida arriba)"; return; fi
  if [ "$ESCRIBE" != "aplicar" ]; then aviso "$accion${caso:+ $caso}: se corrige con aplicar"; return; fi
  ( cd "$BASE" && bash "$VERIFICAR" "$AMBIENTE" "${argumentos[@]}" aplicar ) > "$salida" 2>&1
  grep -v '^Salida guardada\|^Verificacion ambiente' "$salida" | sed 's/^/    /'
  if grep -q '^Escrito\|^Copiados y verificados\|Gold vaciado' "$salida"; then ok "$accion${caso:+ $caso}: corregido con respaldo"
  else falta "$accion${caso:+ $caso}: no se pudo corregir (ver la salida arriba)"; fi
}

programacion() {
  python3 - "$AMBIENTE" "$1" "$PERIODO" "$FECHA_EMISIONES" "$FECHA_CEDIDAS" "$BASE" <<'EOF'
import json, sys, time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import boto3

ENV, ACCION, PERIODO, FECHA_EMISIONES, FECHA_CEDIDAS, BASE = sys.argv[1:7]
ZONA = "America/Bogota"
TABLA = f"niif-{ENV}-prg-programaciones"
GRUPO = f"niif-{ENV}-programacion-configuradores"
CONFIGURADORA = f"niif-{ENV}-configuration-general"
DURACION_EMISIONES = timedelta(hours=4)
MALLAS = {"EMISIONES": FECHA_EMISIONES, "PRIMAS_CEDIDAS": FECHA_CEDIDAS}
tabla = boto3.resource("dynamodb").Table(TABLA)
horarios = boto3.client("scheduler")
fallas = []


def marca(texto, ok=True, es_aviso=False):
    print(("  AVISO  " if es_aviso else "  OK     " if ok else "  FALTA  ") + texto)
    if not ok and not es_aviso:
        fallas.append(texto)


def momento(fecha):
    return datetime.strptime(fecha, "%Y-%m-%dT%H:%M").replace(tzinfo=ZoneInfo(ZONA))


def deseado(malla, fecha):
    hora = momento(fecha)
    return {
        "codigoMalla": malla,
        "activo": True,
        "periodoNegocio": PERIODO,
        "scheduleExpression": f"at({fecha}:00)",
        "scheduleTimezone": ZONA,
        "scheduleState": "ENABLED",
        "scheduleName": f"niif-{ENV}-{malla.lower().replace('_', '-')}-{PERIODO}-{hora:%Y%m%d-%H%M}",
    }


def horarios_de(malla):
    encontrados = []
    for pagina in horarios.get_paginator("list_schedules").paginate(GroupName=GRUPO):
        for resumen in pagina.get("Schedules", []):
            horario = horarios.get_schedule(GroupName=GRUPO, Name=resumen["Name"])
            try:
                entrada = json.loads(horario.get("Target", {}).get("Input") or "{}")
            except ValueError:
                entrada = {}
            if entrada.get("codigoMalla", malla if horario.get("Description", "").endswith(malla) else None) == malla:
                encontrados.append(horario)
    return encontrados


def revisar_horario(malla, valores):
    try:
        horario = horarios.get_schedule(GroupName=GRUPO, Name=valores["scheduleName"])
    except horarios.exceptions.ResourceNotFoundException:
        return False, "no existe"
    objetivo = horario.get("Target", {})
    entrada = json.loads(objetivo.get("Input") or "{}")
    problemas = []
    if horario.get("ScheduleExpression") != valores["scheduleExpression"]:
        problemas.append(f"expresion {horario.get('ScheduleExpression')}")
    if horario.get("ScheduleExpressionTimezone") != ZONA:
        problemas.append(f"zona {horario.get('ScheduleExpressionTimezone')}")
    if horario.get("State") != "ENABLED":
        problemas.append(f"estado {horario.get('State')}")
    if objetivo.get("Arn", "").split(":function:")[-1].split(":")[0] != CONFIGURADORA:
        problemas.append(f"llama a {objetivo.get('Arn', '').split(':function:')[-1]}")
    if str(entrada.get("periodoNegocio")) != PERIODO:
        problemas.append(f"periodo {entrada.get('periodoNegocio')}")
    return not problemas, ", ".join(problemas) or "bien"


ahora = datetime.now(ZoneInfo(ZONA))
print(f"  Hora actual en Bogota: {ahora:%Y-%m-%d %H:%M}")
inicio_emisiones, inicio_cedidas = momento(FECHA_EMISIONES), momento(FECHA_CEDIDAS)
marca(f"Emisiones {FECHA_EMISIONES} y Cedidas {FECHA_CEDIDAS} (hora de Bogota) son futuras", inicio_emisiones > ahora and inicio_cedidas > ahora)
marca(f"Cedidas arranca al menos {int(DURACION_EMISIONES.total_seconds() // 3600)} h despues de Emisiones (Emisiones tardo cerca de 4 h en QA)",
      inicio_cedidas >= inicio_emisiones + DURACION_EMISIONES)
items = {}
for malla, fecha in MALLAS.items():
    llave = {"PK": f"PROGRAMACION#{malla}", "SK": "METADATA"}
    item = tabla.get_item(Key=llave, ConsistentRead=True).get("Item")
    valores = deseado(malla, fecha)
    print(f"\n  {malla}: {valores['scheduleExpression']} {ZONA} | periodo {PERIODO} | horario {valores['scheduleName']}")
    if not item:
        marca(f"PROGRAMACION#{malla} no existe en {TABLA}: crearla por la programacion habitual", False)
        continue
    items[malla] = (llave, item, valores)
    cambios = {k: (item.get(k), v) for k, v in valores.items() if item.get(k) != v}
    fijos = [k for k in ("idEjecucion", "loteCargueId") if k in item]
    for campo, (antes, despues) in cambios.items():
        print(f"    {campo}: {json.dumps(antes, default=str)} -> {json.dumps(despues)}")
    for campo in fijos:
        print(f"    {campo}: {item[campo]} -> (se quita)")
    print(f"    scheduleEstado: {item.get('scheduleEstado')}")
    otros = [h for h in horarios_de(malla) if h["Name"] != valores["scheduleName"] and h.get("State") == "ENABLED"]
    for h in otros:
        print(f"    horario activo {h['Name']} | {h.get('ScheduleExpression')} {h.get('ScheduleExpressionTimezone')}")
    marca(f"{malla}: sin otro horario activo en {GRUPO} (si existe, la malla se ejecutaria dos veces)", not otros)
    if ACCION == "validar":
        marca(f"{malla}: la programacion tiene la fecha, el periodo y el horario esperados", not cambios and not fijos)
        marca(f"{malla}: scheduleEstado PROGRAMADO", item.get("scheduleEstado") == "PROGRAMADO")
        bien, detalle = revisar_horario(malla, valores)
        marca(f"{malla}: horario {valores['scheduleName']} activo, en {ZONA}, periodo {PERIODO}, llama a {CONFIGURADORA} ({detalle})", bien)

if ACCION in ("simular", "aplicar") and len(items) == len(MALLAS) and not fallas:
    if ACCION == "simular":
        print("\n  Simulacion: no se escribio nada en la programacion")
    else:
        for malla, (llave, item, valores) in items.items():
            respaldo = f"{BASE}/respaldo-programacion-{ENV}-{malla.lower()}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json"
            with open(respaldo, "w", encoding="utf-8") as archivo:
                json.dump(item, archivo, default=str, indent=1, ensure_ascii=False)
            nombres = {f"#{k}": k for k in valores}
            sets = [f"#{k} = :{k}" for k in valores] + ["#scheduleEstado = :pendiente"]
            nombres["#scheduleEstado"] = "scheduleEstado"
            quitar = [k for k in ("idEjecucion", "loteCargueId") if k in item]
            nombres.update({f"#{k}": k for k in quitar})
            expresion = "SET " + ", ".join(sets) + (" REMOVE " + ", ".join(f"#{k}" for k in quitar) if quitar else "")
            tabla.update_item(Key=llave, UpdateExpression=expresion, ConditionExpression="attribute_exists(PK)",
                              ExpressionAttributeNames=nombres,
                              ExpressionAttributeValues={**{f":{k}": v for k, v in valores.items()}, ":pendiente": "PENDIENTE"})
            print(f"  Escrito PROGRAMACION#{malla} (respaldo {respaldo})")
        time.sleep(5)
        for malla, (llave, item, valores) in items.items():
            estado, bien, detalle = None, False, "no existe"
            for _ in range(24):
                estado = tabla.get_item(Key=llave, ConsistentRead=True)["Item"].get("scheduleEstado")
                bien, detalle = revisar_horario(malla, valores)
                if estado == "PROGRAMADO" and bien:
                    break
                time.sleep(5)
            marca(f"{malla}: niif-{ENV}-manager-configuration lo marco PROGRAMADO ({estado})", estado == "PROGRAMADO")
            marca(f"{malla}: horario {valores['scheduleName']} activo, en {ZONA}, periodo {PERIODO}, llama a {CONFIGURADORA} ({detalle})", bien)
elif ACCION in ("simular", "aplicar"):
    print("\n  No se escribe la programacion: corregir primero lo marcado como FALTA")
sys.exit(1 if fallas else 0)
EOF
}

controles_gold() {
  python3 - "$AMBIENTE" "$PERIODO" "$1" <<'EOF'
import json, sys
import boto3
ENV, PERIODO, MISMO_PERIODO = sys.argv[1], sys.argv[2], sys.argv[3]
mismo_periodo = []
s3 = boto3.client("s3")
for caso in ("pcr_vida", "generales", "satelites", "primas_cedidas"):
    key = f"niif/_control_scd/scd_{caso}/periodo_activo.json"
    try:
        control = json.loads(s3.get_object(Bucket=f"alfa-datalake-{ENV}-gold", Key=key)["Body"].read())
    except Exception:
        print(f"  OK     {caso}: sin control de periodo; el SCD hace primera carga")
        continue
    periodo = str(control.get("periodo_negocio"))
    texto = f"{caso}: el Gold tiene el periodo {periodo}, lote {control.get('lote_cargue_id')}"
    if PERIODO and periodo == PERIODO:
        print(f"  FALTA  {texto}: es el mismo periodo que se va a ejecutar; el SCD compararia contra lo ya cargado y se detiene"
              f" con SCD_APAGADO_MASIVO si la fuente cambio las llaves. Se carga en blanco con --vaciar-gold (respaldo en respaldo_scd/)")
        mismo_periodo.append(caso)
    else:
        print(f"  OK     {texto}: otro periodo, el SCD cambia de periodo sin freno")
with open(MISMO_PERIODO, "w", encoding="utf-8", newline="\n") as salida:
    salida.write("".join(f"{caso}\n" for caso in mismo_periodo))
EOF
}

echo "Preparacion del ambiente $AMBIENTE, modo $MODO$([ "$MODO" = "preparar" ] && echo " $ESCRIBE"). Hora UTC: $(date -u '+%Y-%m-%d %H:%M:%S')"
[ "$PROGRAMAR" = "si" ] && echo "Programacion pedida: periodo $PERIODO | Emisiones $FECHA_EMISIONES | Cedidas $FECHA_CEDIDAS (hora de Bogota)"

fase "1. Despliegue completo (IaC, jobs, codigo, Step Functions, permisos, configuracion, tipos)"
ejecutar_verificar verificar "$TMP/verificar-antes.txt"
faltas_de "$TMP/verificar-antes.txt" > "$TMP/faltas-antes.txt"
clasificar "$TMP/faltas-antes.txt" > "$TMP/clases.txt"
mapfile -t DESPLIEGUE < <(awk -F'\t' '$1=="DESPLIEGUE"{print $2}' "$TMP/clases.txt")
mapfile -t CNF < <(awk -F'\t' '$1=="CNF"{print $2}' "$TMP/clases.txt")
mapfile -t GOLDS_TIPOS < <(awk -F'\t' '$1 ~ /^GOLD:/{sub("GOLD:","",$1); print $1}' "$TMP/clases.txt" | sort -u)
echo
echo "  Clasificacion de lo marcado (lo que corrige este script y lo que no):"
if [ -s "$TMP/clases.txt" ]; then sed 's/^/    /' "$TMP/clases.txt"; else echo "    nada marcado"; fi
fase "1.1 Control de periodo de los Gold (freno del SCD)"
controles_gold "$TMP/mismo-periodo.txt"
declare -A MOTIVO_GOLD=()
for c in "${GOLDS_TIPOS[@]}"; do MOTIVO_GOLD[$c]="tipos incompatibles con el Silver nuevo"; done
while read -r c; do
  c="${c%$'\r'}"
  [ -n "$c" ] || continue
  previo="${MOTIVO_GOLD[$c]-}"
  MOTIVO_GOLD[$c]="${previo:+$previo y }periodo $PERIODO ya cargado"
done < "$TMP/mismo-periodo.txt"
mapfile -t GOLDS < <(printf '%s\n' "${!MOTIVO_GOLD[@]}" | grep -v '^$' | sort)

if [ "$MODO" = "validar" ]; then
  for f in "${DESPLIEGUE[@]}"; do FALLAS+=("$f"); done
  for f in "${CNF[@]}"; do FALLAS+=("$f (se carga por el pipeline de db-datalake-niif-upload-dynamo)"); done
  for c in "${GOLDS[@]}"; do FALLAS+=("Gold de $c: ${MOTIVO_GOLD[$c]} (se carga en blanco con --vaciar-gold, con aprobacion de negocio)"); done
  if [ "$PROGRAMAR" = "si" ]; then
    fase "2. Programacion y horarios"
    programacion validar || FALLAS+=("programacion o horario distinto a lo pedido (ver seccion 2)")
  fi
  fase "3. Estado de las ultimas ejecuciones"
  ejecutar_verificar estado "$TMP/estado.txt"
  [ ${#FALLAS[@]} -eq 0 ] && terminar 0 "VALIDACION SIN PUNTOS POR REVISAR" || terminar 4 "VALIDACION CON PUNTOS POR REVISAR"
fi

if [ ${#DESPLIEGUE[@]} -gt 0 ]; then
  for f in "${DESPLIEGUE[@]}"; do FALLAS+=("$f"); done
  terminar 2 "EL DESPLIEGUE NO ES CORRECTO (IaC, jobs, codigo o permisos): lo corrige DevOps. No se escribio nada."
fi
if [ ${#CNF[@]} -gt 0 ]; then
  for f in "${CNF[@]}"; do FALLAS+=("$f"); done
  terminar 2 "cnf-mallas NO ES IGUAL A LO ENTREGADO: DevOps lo carga por el pipeline de db-datalake-niif-upload-dynamo (DOMAIN=emisiones y DOMAIN=cedidas). No se escribio nada."
fi
if [ ${#GOLDS[@]} -gt 0 ] && [ "$VACIAR_GOLD" != "si" ]; then
  for c in "${GOLDS[@]}"; do FALLAS+=("Gold de $c: ${MOTIVO_GOLD[$c]}"); done
  terminar 3 "HAY GOLD QUE SE DEBE CARGAR EN BLANCO (tipos incompatibles o mismo periodo ya cargado): vaciarlo requiere aprobacion escrita de negocio. Con la aprobacion, volver a ejecutar con --vaciar-gold. No se escribio nada."
fi

fase "2. Correcciones conocidas ($ESCRIBE)"
echo "  Lotes de Cedidas en la ruta anterior (la remediacion de Emisiones falla con Conflicting directory structures):"
reparar lote-cedidas
echo "  Lotes de ejecuciones anteriores en el Bronce propio de Cedidas (con mas de un lote la remediacion de Cedidas falla con Conflicting directory structures):"
reparar lotes-propios-cedidas
echo "  Pymes (55139) fuera de la programacion de Emisiones:"
reparar pymes
for c in "${GOLDS[@]}"; do
  echo "  Gold de $c, ${MOTIVO_GOLD[$c]} (aprobado con --vaciar-gold; respaldo en respaldo_scd/):"
  reparar gold "$c"
done

if [ "$PROGRAMAR" = "si" ]; then
  fase "3. Programar Emisiones y Cedidas ($ESCRIBE)"
  if [ ${#FALLAS[@]} -gt 0 ]; then echo "  No se programa: hay puntos sin corregir arriba"
  else programacion "$ESCRIBE" || FALLAS+=("programacion: ver seccion 3"); fi
fi

if [ "$ESCRIBE" != "aplicar" ]; then
  [ ${#FALLAS[@]} -eq 0 ] && terminar 0 "SIMULACION LISTA: nada se escribio. Para corregir y programar, volver a ejecutar con aplicar." \
                          || terminar 4 "SIMULACION CON PUNTOS POR REVISAR: nada se escribio."
fi

fase "4. Verificacion final"
ejecutar_verificar verificar "$TMP/verificar-despues.txt"
faltas_de "$TMP/verificar-despues.txt" > "$TMP/faltas-despues.txt"
clasificar "$TMP/faltas-despues.txt" > "$TMP/clases-despues.txt"
mapfile -t QUEDAN < <(awk -F'\t' '$1!="EJECUCION"{print $2}' "$TMP/clases-despues.txt")
mapfile -t AL_EJECUTAR < <(awk -F'\t' '$1=="EJECUCION"{print $2}' "$TMP/clases-despues.txt")
for f in "${AL_EJECUTAR[@]}"; do aviso "se corrige al ejecutar las mallas: $f"; done
for f in "${QUEDAN[@]}"; do FALLAS+=("$f"); done
[ ${#FALLAS[@]} -eq 0 ] && terminar 0 "LISTO PARA EJECUTAR: Emisiones y Cedidas quedan programadas como se pidio." \
                        || terminar 4 "QUEDAN PUNTOS POR REVISAR: enviar el zip de salidas a Desarrollo."
}

seccion_operar() {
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
    grep -E 'CONEXION_ORACLE|REINTENTO|AGOTADOS|RECUPERADA|SESION|VIGILAN|SIN_VIGILANCIA|ORACLE_SIN_RESPUESTA|CONCURRENCIA|EJECUCION_ID_RESUELTO|CASO_EXTRACCION_OK|EMISIONES_EXTRACCION_OK' "$F" | cut -c1-900 | head -150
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
    echo "logemisiones no recibe fecha: solo baja los logs. Para programar: bash emisiones-cedidas.sh $AMBIENTE reprogramar EMISIONES <AAAA-MM-DDTHH:MM>"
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
  echo
  vigilante_medir emisiones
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
  echo
  vigilante_medir cedidas "" "$D"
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
  if [ "$1" = "medir" ]; then shift; vigilante_medir "$@"; return; fi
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
    sys.exit("Valor: estado, apagado o un entero >= 1 (minutos_sin_avance)")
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
        nuevo.pop("revisiones_sin_avance", None)
        nuevo["minutos_sin_avance"] = int(VALOR)
    filas[caso] = (llave, crudo, actual, nuevo)
    print(f"  MALLA#{caso}/EXTRACCION vigilante_actividad: {json.dumps(actual, default=str) if actual else '(sin la clave: habilitado, 59 minutos sin avance)'}" + ("" if VALOR == "estado" else f" -> {json.dumps(nuevo, default=str)}"))
if VALOR == "estado":
    sys.exit(0)
print("  El job usa: habilitado solo si los 3 casos lo tienen; minutos_sin_avance = la mayor de los 3 (activity_settings.execution_watch).")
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
    sys.exit("Valor: estado, apagado o un entero >= 1 (minutos_sin_avance, prende el vigilante)")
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
    nuevo.pop("revisiones_sin_avance", None)
    nuevo["minutos_sin_avance"] = int(VALOR)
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
    --query 'Item.config.M.control_extraccion.M.vigilante_actividad.M.[habilitado.BOOL,vigilar_sesion_oracle.BOOL,vistas_globales_oracle.BOOL,minutos_sin_avance.N]' --output text)
  echo "Job de referencia: $JOB | Glue $GV | red adjunta: $RED"
  echo "Conexion de Oracle de cnf-mallas: $CONN"
  echo "Vigilante de Cedidas en cnf-mallas (habilitado, vigilar_sesion_oracle, vistas_globales_oracle, minutos_sin_avance): $VIG"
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
CONSULTA_CONTADORES = (
    "SELECT n.NAME, t.VALUE FROM V$SESSTAT t JOIN V$STATNAME n ON n.STATISTIC# = t.STATISTIC# "
    "WHERE t.SID = SYS_CONTEXT('USERENV', 'SID') AND n.NAME IN "
    "('session logical reads', 'physical reads', 'bytes sent via SQL*Net to client')"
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
                                      "WHERE table_name IN ('V_$SESSION','V_$SQL','V_$SESSION_LONGOPS','V_$SESSTAT','V_$STATNAME') ORDER BY 1"):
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
try:
    contadores = filas(cn, CONSULTA_CONTADORES)
    print("CONTADORES|OK|%s" % ",".join(nombre for nombre, _ in contadores), flush=True)
except Exception as e:
    print("CONTADORES|SIN_PERMISO|%s|el vigilante sigue y cuenta como trabajo la CPU y la espera de I/O" % codigos(e), flush=True)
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

vigilante_medir() {
  local FLUJO=${1:-cedidas} ID=${2:-} DESTINO=${3:-$HOME}
  case "$FLUJO" in cedidas|emisiones) ;; *) echo "uso: bash emisiones-cedidas.sh $AMBIENTE vigilante medir <cedidas|emisiones> [ID de la ejecucion]"; exit 1 ;; esac
  local OUT="$DESTINO/vigilante-medir-$AMBIENTE-$FLUJO-$MARCA.txt"
  python3 - "$AMBIENTE" "$FLUJO" "$ID" <<'EOF' 2>&1 | sed -E "$MASCARA" | tee "$OUT"
import collections, json, re, sys
from datetime import datetime, timedelta, timezone
import boto3
ENV, FLUJO, ID = sys.argv[1:4]
BOG = timezone(timedelta(hours=-5))
MAQUINA = {"cedidas": f"niif-{ENV}-primas-cedidas", "emisiones": f"niif-{ENV}-emisiones"}[FLUJO]
JOB = {"cedidas": f"niif-{ENV}-extraccion-estandar-primas-cedidas", "emisiones": f"niif-{ENV}-extraccion-estandar-emisiones"}[FLUJO]
EVENTOS = ["VIGILANCIA_ACTIVIDAD_INICIADA", "ACTIVIDAD_TABLA", "ADVERTENCIA_TABLA_CANCELADA_POR_VIGILANTE",
           "ADVERTENCIA_REINTENTO_CONEXION_ORACLE", "ADVERTENCIA_CONEXION_ORACLE_RECUPERADA",
           "ADVERTENCIA_CIERRE_SESIONES_ORACLE_VERIFICADO", "ADVERTENCIA_CIERRE_SESIONES_ORACLE_SIN_VERIFICAR",
           "ERROR_SESIONES_ORACLE_SIN_CERRAR", "ERROR_ORACLE_SIN_RESPUESTA", "ERROR_REINTENTOS_AGOTADOS_ORACLE",
           "ADVERTENCIA_VIGILANCIA_SIN_CONTADORES_ORACLE", "ADVERTENCIA_VIGILANCIA_ORACLE_DESACTIVADA",
           "ADVERTENCIA_VIGILANTE_CON_VALORES_POR_DEFECTO", "ADVERTENCIA_VIGILANTE_CLAVES_SIN_EFECTO",
           "ADVERTENCIA_SESION_ORACLE_NO_UBICADA", "ADVERTENCIA_SESION_CERCA_DEL_LIMITE_DBA"]
DETALLE = {"ADVERTENCIA_TABLA_CANCELADA_POR_VIGILANTE", "ADVERTENCIA_REINTENTO_CONEXION_ORACLE", "ADVERTENCIA_CONEXION_ORACLE_RECUPERADA",
           "ADVERTENCIA_CIERRE_SESIONES_ORACLE_SIN_VERIFICAR", "ERROR_SESIONES_ORACLE_SIN_CERRAR", "ERROR_ORACLE_SIN_RESPUESTA",
           "ERROR_REINTENTOS_AGOTADOS_ORACLE", "ADVERTENCIA_VIGILANCIA_ORACLE_DESACTIVADA", "ADVERTENCIA_VIGILANTE_CON_VALORES_POR_DEFECTO",
           "ADVERTENCIA_VIGILANTE_CLAVES_SIN_EFECTO"}
sfn, glue, logs = boto3.client("stepfunctions"), boto3.client("glue"), boto3.client("logs")
hora = lambda t: t.astimezone(BOG).strftime("%Y-%m-%d %H:%M") if t else "en curso"
arns = [m["stateMachineArn"] for p in sfn.get_paginator("list_state_machines").paginate() for m in p["stateMachines"] if m["name"] == MAQUINA]
if not arns:
    sys.exit(f"FALTA  no existe la Step Function {MAQUINA}")
if ID:
    ejecucion = sfn.describe_execution(executionArn=arns[0].replace(":stateMachine:", ":execution:") + ":" + ID)
else:
    ultimas = sfn.list_executions(stateMachineArn=arns[0], maxResults=1)["executions"]
    if not ultimas:
        sys.exit(f"SIN EJECUCIONES en {MAQUINA}")
    ejecucion = ultimas[0]
    ID = ejecucion["name"]
inicio = ejecucion["startDate"]
fin = ejecucion.get("stopDate") or datetime.now(timezone.utc)
print(f"######## Solo lectura | ambiente {ENV} | vigilante medir {FLUJO} | {datetime.now(BOG):%Y-%m-%d %H:%M} Bogota")
print(f"EJECUCION|{ID}|{ejecucion['status']}|inicio {hora(inicio)}|fin {hora(ejecucion.get('stopDate'))}|{(fin - inicio).total_seconds() / 3600:.1f} h")
corridas = []
for p in glue.get_paginator("get_job_runs").paginate(JobName=JOB):
    for r in p["JobRuns"]:
        if r.get("Arguments", {}).get("--EJECUCION_ID") == ID or (not r.get("Arguments", {}).get("--EJECUCION_ID") and inicio <= r["StartedOn"] <= fin):
            corridas.append(r)
    if p["JobRuns"] and p["JobRuns"][-1]["StartedOn"] < inicio - timedelta(hours=1):
        break
if not corridas:
    sys.exit(f"SIN RUNS de {JOB} para {ID}")
por_fase = collections.Counter(r.get("Arguments", {}).get("--FASE", "extraccion") for r in corridas)
fase, orden = {}, collections.Counter()
for r in sorted(corridas, key=lambda r: r["StartedOn"]):
    nombre_fase = r.get("Arguments", {}).get("--FASE", "extraccion")
    orden[nombre_fase] += 1
    fase[r["Id"]] = nombre_fase if por_fase[nombre_fase] == 1 else f"{nombre_fase}#{orden[nombre_fase]}"
fin_logs = max([fin] + [r.get("CompletedOn") or datetime.now(timezone.utc) for r in corridas])
print("\n-- fases (run de Glue)")
print("FASE|ESTADO|INICIO|FIN|MINUTOS|RUN")
for r in sorted(corridas, key=lambda r: r["StartedOn"]):
    print(f"{fase[r['Id']]}|{r['JobRunState']}|{hora(r['StartedOn'])}|{hora(r.get('CompletedOn'))}|{r.get('ExecutionTime', 0) // 60}|{r['Id'][:16]}")
patron = " ".join(f'?"{e}"' for e in EVENTOS)
reportes = collections.defaultdict(list)
conteo, detalle, ventanas, iniciados = collections.Counter(), [], {}, {}
for p in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws-glue/jobs/output", filterPattern=patron,
                                                           startTime=int(inicio.timestamp() * 1000), endTime=int(fin_logs.timestamp() * 1000) + 600000):
    for e in p["events"]:
        run = next((i for i in fase if i in e["logStreamName"]), None)
        if not run:
            continue
        texto = e["message"]
        try:
            d = json.loads(texto[texto.index("{"):])
        except ValueError:
            continue
        nombre = d.get("evento") or ""
        if nombre not in EVENTOS:
            continue
        conteo[(fase[run], nombre)] += 1
        tabla = "/".join(str(d[k]) for k in ("caso", "caso_uso", "tabla_relativa", "tabla") if d.get(k))
        cuando = datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc)
        if nombre == "VIGILANCIA_ACTIVIDAD_INICIADA":
            iniciados[fase[run]] = {k: d.get(k) for k in ("minutos_ventana_por_intento", "segundos_entre_revisiones", "vigilancia_oracle", "contadores_oracle", "sesiones_vigilancia", "valores_por_defecto") if k in d}
            if isinstance(d.get("minutos_ventana_por_intento"), list) and d["minutos_ventana_por_intento"]:
                ventanas[fase[run]] = d["minutos_ventana_por_intento"]
        elif nombre == "ACTIVIDAD_TABLA":
            reportes[(fase[run], tabla)].append((cuando, d.get("estado"), d.get("minutos_sin_avance_actual"), d.get("minutos_ventana"), d.get("intento")))
        elif nombre in DETALLE and len(detalle) < 60:
            campos = {k: d.get(k) for k in ("intento", "estado", "minutos_ventana", "minutos_sin_avance_actual", "sesiones_sid_serial", "minutos_espera", "motivo", "efecto", "claves", "valores_por_defecto") if d.get(k) not in (None, "", [])}
            detalle.append(f"{hora(cuando)}|{fase[run]}|{nombre}|{tabla}|{json.dumps(campos, ensure_ascii=False, default=str)[:500]}")
print("\n-- arranque del vigilante por fase (valores efectivos)")
if not iniciados:
    print("SIN VIGILANCIA_ACTIVIDAD_INICIADA: el vigilante no arranco o esta apagado")
for f, v in iniciados.items():
    print(f"{f}|{json.dumps(v, ensure_ascii=False, default=str)}")
print("\n-- eventos del vigilante y del reintento por fase")
for (f, n), c in sorted(conteo.items()):
    print(f"{f}|{n}|{c}")
print("\n-- por tabla: reportes, estados y mayor tiempo sin avance")
print("FASE|TABLA|REPORTES|ESTADOS|SIN_AVANCE_MAX_MIN|VENTANA_MIN|MARGEN|FUENTE")
peor = None
for (f, tabla), filas in sorted(reportes.items()):
    filas.sort()
    estados = collections.Counter(x[1] for x in filas)
    medidos = [x[2] for x in filas if isinstance(x[2], (int, float))]
    if medidos:
        hueco, fuente = max(medidos), "vigilante"
    else:
        hueco, ultimo_ok, fuente = 0.0, None, "reportes"
        for cuando, estado, _, _, _ in filas:
            if estado == "TRABAJANDO":
                ultimo_ok = cuando
            elif ultimo_ok:
                hueco = max(hueco, (cuando - ultimo_ok).total_seconds() / 60)
    ventana = next((x[3] for x in filas if isinstance(x[3], (int, float))), None) or (ventanas.get(f) or [None])[0]
    margen = f"{ventana / hueco:.1f}x" if ventana and hueco else ("sin hueco" if ventana else "-")
    print(f"{f}|{tabla}|{len(filas)}|{dict(estados)}|{hueco:.0f}|{ventana if ventana else 'sin dato'}|{margen}|{fuente}")
    if ventana and (peor is None or hueco / ventana > peor[0]):
        peor = (hueco / ventana, f, tabla, hueco, ventana)
if detalle:
    print("\n-- cancelaciones, reintentos, cierres y avisos")
    for linea in detalle:
        print(linea)
cancelaciones = sum(c for (f, n), c in conteo.items() if n == "ADVERTENCIA_TABLA_CANCELADA_POR_VIGILANTE")
fallas = sum(c for (f, n), c in conteo.items() if n.startswith("ERROR_"))
print("\nRESUMEN|reportes %d|cancelaciones %d|errores %d" % (sum(len(v) for v in reportes.values()), cancelaciones, fallas))
if peor:
    estado = "OK" if peor[0] <= 1 / 3 else "REVISAR"
    print(f"VENTANA|{estado}|mayor tiempo sin avance {peor[3]:.0f} min en {peor[1]} {peor[2]}, ventana {peor[4]} min ({peor[0] * 100:.0f} % de la ventana)")
else:
    print("VENTANA|SIN DATO|no hay reportes ACTIVIDAD_TABLA con ventana; con el codigo anterior el reporte no trae minutos_ventana")
print("Fuente 'reportes': tiempo entre el ultimo TRABAJANDO y el reporte quieto, cota superior. Con el codigo anterior, un QUIETA puede ser falso: la suma de filas baja cuando termina una particion.")
EOF
  echo "  Guardado en $OUT"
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
  ejecucion) validar "$@" ;;
  logemisiones|logemociones) logemisiones "$@" ;;
  logcedidas) logcedidas "$@" ;;
  reprogramar) reprogramar "$@" ;;
  vigilante) vigilante "$@" ;;
  revertir) revertir "$@" ;;
  *) uso ;;
esac
}

[ $# -ge 2 ] || uso
case "$2" in
  verificar|estado|flujo|esquemas|querytimeout|vigentes|todo|completar|reparar) seccion_verificar "$@" ;;
  preparar|validar) seccion_preparar "$@" ;;
  ejecucion|logemisiones|logemociones|logcedidas|reprogramar|vigilante|revertir) seccion_operar "$@" ;;
  *) uso ;;
esac
