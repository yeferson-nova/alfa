#!/usr/bin/env bash
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

AMBIENTE="${1:-}"
CANTIDAD="${2:-10}"
if [[ "$AMBIENTE" != "dev" && "$AMBIENTE" != "qa" ]] || ! [[ "$CANTIDAD" =~ ^([0-9]+|jr_[0-9a-f]+)$ ]]; then
  echo "Uso: bash versiones-ejecuciones-emisiones.sh dev|qa [cantidad_de_ejecuciones | jr_<id>]"
  echo "Solo lectura. Usa solo la API de Glue y S3 (sin CloudWatch)."
  exit 1
fi

MARCA="$(date -u +%Y%m%dT%H%M%SZ)"
CARPETA="$HOME/versiones-emisiones-$AMBIENTE-$MARCA"
mkdir -p "$CARPETA"
python3 - "$AMBIENTE" "$CANTIDAD" "$CARPETA" <<'PY' | tee "$CARPETA/resumen.txt"
import csv, hashlib, json, re, sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

import boto3
from botocore.exceptions import ClientError

AMBIENTE, CANTIDAD, CARPETA = sys.argv[1], sys.argv[2], sys.argv[3]
UNA = CANTIDAD if CANTIDAD.startswith("jr_") else None
REGION = "us-east-1"
BOGOTA = timezone(timedelta(hours=-5))
JOB = "niif-%s-extraccion-estandar-emisiones" % AMBIENTE
HUELLAS = {
    "2086a5a0cb8ebc0344e0bb761373440bdb59b7b74460d5223132444041423f05":
        "quality del repo data-datalake-niif-pcr-emisiones-glue-job (job original, 853 lineas)",
    "07d1fd4e72135e7ee13ed5aeabc12e550f89e1596c59bf7a4ebb26be25f4ede1":
        "quality con fin de linea CRLF (mismo codigo que el job original)",
    "afd594b05c6ba1f9e8ad763cfd6fa6306ef634f3b27769b25053b417d122347f":
        "script delgado modular (requiere --extra-py-files)",
    "da66a2fc0f32abf3634520fdf9174c0ade7c6d19d1afad8ef0c455a1e772bc8d":
        "codigo con universos, NO esta en el repo (termina en run_job)",
    "37b7394b8902f3796eb084e9f797f6e82b9187318c192b2c456c601569b35adf":
        "codigo con universos, NO esta en el repo (fallo en jr_f519)",
}
EVENTOS_ORIGINAL = {
    "ADVERTENCIA_NUCLEO_COMUN_SQL_DIFERENTE", "CASO_EXTRACCION_OK", "EMISIONES_EXTRACCION_OK",
    "EMISIONES_INICIO", "FASE_INICIO", "JDBC_PARTICIONADA", "TABLA_FIN",
}

glue, s3 = (boto3.client(n, region_name=REGION) for n in ("glue", "s3"))


def titulo(texto):
    print("\n" + "=" * 100 + "\n" + texto + "\n" + "=" * 100)


def fecha(valor):
    if valor in (None, ""):
        return None
    if isinstance(valor, datetime):
        return valor if valor.tzinfo else valor.replace(tzinfo=timezone.utc)
    try:
        d = datetime.fromisoformat(str(valor).replace("Z", "+00:00"))
    except ValueError:
        return None
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def hora(valor):
    d = fecha(valor)
    return d.astimezone(BOGOTA).strftime("%Y-%m-%d %H:%M:%S") if d else "-"


def minutos(desde, hasta):
    a, b = fecha(desde), fecha(hasta)
    return round((b - a).total_seconds() / 60, 1) if a and b else None


def texto_min(valor):
    return "-" if valor is None else "%.1f" % valor


def partir(uri):
    cubeta, llave = uri[5:].split("/", 1)
    return cubeta, llave


def versiones_de(uri):
    cubeta, llave = partir(uri)
    encontradas = []
    try:
        for pagina in s3.get_paginator("list_object_versions").paginate(Bucket=cubeta, Prefix=llave):
            for v in pagina.get("Versions", []):
                if v["Key"] == llave:
                    encontradas.append({"id": v["VersionId"], "fecha": v["LastModified"], "bytes": v["Size"]})
    except ClientError as error:
        print("  AVISO: no se pudieron listar versiones de %s: %s" % (uri, error.response["Error"]["Code"]))
    if not encontradas:
        try:
            cabecera = s3.head_object(Bucket=cubeta, Key=llave)
            encontradas.append({"id": "null", "fecha": cabecera["LastModified"], "bytes": cabecera["ContentLength"]})
        except ClientError:
            pass
    return sorted(encontradas, key=lambda v: v["fecha"])


def vigente_en(versiones, momento):
    previas = [v for v in versiones if v["fecha"] <= momento]
    return previas[-1] if previas else None


CACHE = {}


def leer_version(uri, version_id):
    llave_cache = (uri, version_id)
    if llave_cache not in CACHE:
        cubeta, llave = partir(uri)
        argumentos = {"Bucket": cubeta, "Key": llave}
        if version_id and version_id != "null":
            argumentos["VersionId"] = version_id
        CACHE[llave_cache] = s3.get_object(**argumentos)["Body"].read()
    return CACHE[llave_cache]


def analizar_script(cuerpo):
    texto = cuerpo.decode("utf-8", "replace")
    huella = hashlib.sha256(cuerpo).hexdigest()
    eventos = set(re.findall(r'["\']evento["\']\s*:\s*["\']([A-Z_]+)["\']', texto))
    with open("%s/script-%s.py" % (CARPETA, huella[:12]), "wb") as archivo:
        archivo.write(cuerpo)
    return {
        "huella": huella, "lineas": texto.count("\n") + 1,
        "version": HUELLAS.get(huella, "DESCONOCIDA"),
        "eventos_nuevos": sorted(eventos - EVENTOS_ORIGINAL),
        "cascada_por_fase": "CASCADA_POR_FASE" in texto,
    }


def relativa(tabla):
    if tabla.get("tabla_relativa"):
        return str(tabla["tabla_relativa"]).strip("/").lower()
    return "acsele_alfa/%s" % str(tabla.get("tabla", "")).strip().lower()


def tablas_nucleo(config):
    return [(f.get("fase"), f.get("modo", "CASCADA"), t) for f in config.get("nucleo_comun", {}).get("fases", []) for t in f.get("tablas", [])]


def tablas_caso(config):
    return [(t.get("fase", t.get("orden", 1)), t.get("modo_fase", s.get("forma", "CASCADA")), t)
            for c in config.get("ciclos", []) for s in c.get("segmentos", []) for t in s.get("tablas", [])]


def ruta(valor):
    return str(valor or "").replace("{env}", AMBIENTE).rstrip("/")


def revisar_tabla(raiz, tabla, periodo, lote, caso_uso):
    prefijo = "%s/%s/periodo_negocio=%s/lote_cargue_id=%s/" % (raiz, relativa(tabla), periodo, lote)
    if caso_uso:
        prefijo += "caso_uso=%s/" % caso_uso
    cubeta, llave = partir(prefijo)
    datos, punto_control, bytes_datos = [], None, 0
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=cubeta, Prefix=llave):
        for o in pagina.get("Contents", []):
            if o["Key"].endswith("_control/_SUCCESS.json"):
                punto_control = o
            elif o["Key"].endswith(".parquet"):
                datos.append(o["LastModified"])
                bytes_datos += o["Size"]
    fila = {"tabla_relativa": relativa(tabla), "archivos": len(datos), "mb": round(bytes_datos / 1048576, 1)}
    if punto_control:
        contenido = json.loads(s3.get_object(Bucket=cubeta, Key=punto_control["Key"])["Body"].read())
        inicio = contenido.get("fecha_inicio_escritura") or contenido.get("fecha_inicio_lectura") or contenido.get("fecha_inicio")
        fin = contenido.get("fecha_fin") or contenido.get("fecha_fin_escritura")
        fila.update({"estado": contenido.get("estado"), "registros": contenido.get("total_registros"),
                     "inicio": fecha(inicio), "fin": fecha(fin), "min": minutos(inicio, fin)})
    elif datos:
        fila.update({"estado": "SIN_CHECKPOINT", "registros": None, "inicio": min(datos), "fin": max(datos), "min": None})
    else:
        fila.update({"estado": "SIN_DATOS", "registros": None, "inicio": None, "fin": None, "min": None})
    return fila


print("Versiones y ejecuciones de Emisiones | ambiente %s | %s (Bogota) | solo lectura, sin CloudWatch" % (
    AMBIENTE.upper(), hora(datetime.now(timezone.utc))))

definicion = glue.get_job(JobName=JOB)["Job"]
defecto = definicion.get("DefaultArguments", {})
script_uri = definicion["Command"]["ScriptLocation"]
print("Job %s | definicion modificada %s | %s x %s | --extra-py-files %s" % (
    JOB, hora(definicion.get("LastModifiedOn")), definicion.get("WorkerType"), definicion.get("NumberOfWorkers"),
    defecto.get("--extra-py-files", "no tiene")))

titulo("1. VERSIONES DEL SCRIPT EN S3 (%s)" % script_uri)
versiones_script = versiones_de(script_uri)
if len(versiones_script) == 1 and versiones_script[0]["id"] == "null":
    print("  El bucket no guarda versiones: solo se ve el script actual.")
ANALISIS = {}
for v in versiones_script[-15:]:
    ANALISIS[v["id"]] = analizar_script(leer_version(script_uri, v["id"]))
    a = ANALISIS[v["id"]]
    print("  %s | %5d lineas | sha256 %s | %s" % (hora(v["fecha"]), a["lineas"], a["huella"][:12], a["version"]))
    if a["eventos_nuevos"]:
        print("      eventos que no tiene el original: %s" % ", ".join(a["eventos_nuevos"]))
    print("      reconoce CASCADA_POR_FASE: %s" % ("si" if a["cascada_por_fase"] else "no"))

ejecuciones = []
if UNA:
    ejecuciones = [glue.get_job_run(JobName=JOB, RunId=UNA)["JobRun"]]
else:
    for pagina in glue.get_paginator("get_job_runs").paginate(JobName=JOB):
        ejecuciones.extend(pagina["JobRuns"])
        if len(ejecuciones) >= int(CANTIDAD):
            break
    ejecuciones = ejecuciones[:int(CANTIDAD)]

titulo("2. EJECUCIONES: SCRIPT VIGENTE AL INICIO Y CONFIGURACION VIGENTE HASTA 2 MIN DESPUES DEL INICIO")
VERSIONES_CONFIG = {}
filas_csv = []
for r in ejecuciones:
    inicio = r["StartedOn"]
    argumentos = {**defecto, **r.get("Arguments", {})}
    transcurrido = minutos(inicio, r.get("CompletedOn") or datetime.now(timezone.utc))
    print("\n  %s | %s | %-9s | %s min transcurridos | %.1f DPU-h" % (
        r["Id"], hora(inicio), r["JobRunState"], texto_min(transcurrido), (r.get("DPUSeconds") or 0) / 3600))
    if r.get("ErrorMessage"):
        print("    error: %s" % re.sub(r"\b\d{12}\b", "<cuenta>", r["ErrorMessage"])[:300])
    v = vigente_en(versiones_script, inicio)
    if v:
        a = ANALISIS.get(v["id"]) or analizar_script(leer_version(script_uri, v["id"]))
        print("    script vigente: subido %s | sha256 %s | %d lineas | %s" % (hora(v["fecha"]), a["huella"][:12], a["lineas"], a["version"]))
    else:
        print("    script vigente: no hay version en S3 anterior al inicio")
    try:
        uris = json.loads(argumentos.get("--RUTAS_CONFIG_EXTRACCION", "[]"))
    except ValueError:
        uris = []
    configs = []
    for uri in uris:
        if uri not in VERSIONES_CONFIG:
            VERSIONES_CONFIG[uri] = versiones_de(uri)
        vc = vigente_en(VERSIONES_CONFIG[uri], inicio + timedelta(seconds=120))
        if not vc:
            print("    %s: sin version anterior al inicio" % uri)
            continue
        config = json.loads(leer_version(uri, vc["id"]))
        configs.append(config)
        print("    config %-10s subida %s | lote %s | %s | nucleo %d | caso %d | fases caso %s" % (
            config.get("nombre_caso"), hora(vc["fecha"]), config.get("lote_cargue_id"), config.get("version_modelo"),
            len(tablas_nucleo(config)), len(tablas_caso(config)),
            dict(sorted(Counter((f, m) for f, m, _ in tablas_caso(config)).items(), key=lambda x: int(x[0][0])))))
    if not configs:
        continue
    lotes = sorted({str(c.get("lote_cargue_id")) for c in configs})
    if len(lotes) > 1:
        print("    AVISO: las configs leidas tienen lotes distintos %s; el job exige uno solo (validate_execution)" % lotes)
    primera_config = configs[0]
    grupos = [("emisiones_comun", ruta(primera_config.get("rutas", {}).get("s3_bronze_comun") or primera_config.get("rutas", {}).get("s3_bronze_base")),
               tablas_nucleo(primera_config), primera_config.get("periodo_negocio"), primera_config.get("lote_cargue_id"), None)]
    grupos += [(c.get("nombre_caso"), ruta(c.get("rutas", {}).get("s3_bronze_base")), tablas_caso(c),
                primera_config.get("periodo_negocio"), primera_config.get("lote_cargue_id"), c.get("nombre_caso")) for c in configs]
    print("    Bronce del lote %s (checkpoint _control/_SUCCESS.json de cada tabla, cada caso en su caso_uso=):" % primera_config.get("lote_cargue_id"))
    print("    %-16s %7s %9s %7s %8s %8s %20s %20s %8s" % ("caso", "tablas", "COMPLETE", "REUSED", "sin_chk", "sin_dato", "primera", "ultima", "min"))
    for caso, raiz, tablas, periodo, lote, caso_uso in grupos:
        print("    %s | lote %s | %s" % (caso, lote, raiz))
        filas = [revisar_tabla(raiz, t, periodo, lote, caso_uso) for _, _, t in tablas]
        estados = Counter(f["estado"] for f in filas)
        inicios = [f["inicio"] for f in filas if f["inicio"]]
        fines = [f["fin"] for f in filas if f["fin"]]
        primera, ultima = (min(inicios) if inicios else None), (max(fines) if fines else None)
        print("    %-16s %7d %9d %7d %8d %8d %20s %20s %8s" % (
            caso, len(filas), estados.get("COMPLETE", 0), estados.get("REUSED", 0), estados.get("SIN_CHECKPOINT", 0),
            estados.get("SIN_DATOS", 0), hora(primera), hora(ultima), texto_min(minutos(primera, ultima))))
        abiertas = [f["tabla_relativa"] for f in filas if f["estado"] in ("SIN_CHECKPOINT", "SIN_DATOS")]
        if abiertas and (UNA or len(abiertas) < len(filas)):
            print("      sin checkpoint o sin datos: %s" % ", ".join(abiertas))
        for f in filas:
            filas_csv.append({"jr": r["Id"], "inicio_job": hora(inicio), "estado_job": r["JobRunState"], "lote": lote, "caso": caso,
                              "tabla_relativa": f["tabla_relativa"], "estado": f["estado"], "registros": f["registros"],
                              "archivos": f["archivos"], "mb": f["mb"], "inicio": hora(f["inicio"]), "fin": hora(f["fin"]), "min": f["min"]})
        lentas = sorted([f for f in filas if f["min"]], key=lambda x: -x["min"])[:10 if UNA else 3]
        if lentas:
            print("      mas lentas: %s" % " | ".join("%s %.1f min" % (f["tabla_relativa"], f["min"]) for f in lentas))
        if UNA:
            for f in sorted(filas, key=lambda x: (x["inicio"] is None, x["inicio"] or datetime.now(timezone.utc))):
                print("        %-45s %-15s %10s reg %5d arch %8.1f MB  %s -> %s  %s min" % (
                    f["tabla_relativa"][:45], f["estado"], f["registros"], f["archivos"], f["mb"],
                    hora(f["inicio"]), hora(f["fin"]), texto_min(f["min"])))

with open("%s/tablas.csv" % CARPETA, "w", newline="", encoding="utf-8") as archivo:
    columnas = ["jr", "inicio_job", "estado_job", "lote", "caso", "tabla_relativa", "estado", "registros", "archivos", "mb", "inicio", "fin", "min"]
    escritor = csv.DictWriter(archivo, fieldnames=columnas)
    escritor.writeheader()
    escritor.writerows(filas_csv)
print("\nArchivos en %s: resumen.txt, tablas.csv y script-<sha12>.py (una copia por version del script)" % CARPETA)
PY
echo
echo "Carpeta: $CARPETA"
echo "Para descargar todo junto: tar czf $CARPETA.tar.gz -C $HOME $(basename "$CARPETA")"
