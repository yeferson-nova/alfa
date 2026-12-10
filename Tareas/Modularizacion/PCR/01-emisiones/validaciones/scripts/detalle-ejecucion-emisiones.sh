#!/usr/bin/env bash
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

AMBIENTE="${1:-}"
JR="${2:-}"
if [[ "$AMBIENTE" != "dev" && "$AMBIENTE" != "qa" ]] || [[ "$JR" != jr_* ]]; then
  echo "Uso: bash detalle-ejecucion-emisiones.sh dev|qa jr_<id>"
  echo "Solo lectura: no lanza, no detiene ni modifica nada."
  exit 1
fi

BASE="$HOME/detalle-emisiones-$AMBIENTE-${JR:0:15}-$(date -u +%Y%m%dT%H%M%SZ)"
python3 - "$AMBIENTE" "$JR" "$BASE" <<'PY' | tee "$BASE.txt"
import csv, hashlib, io, json, re, sys, zipfile
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

import boto3
from botocore.exceptions import ClientError

AMBIENTE, JR, BASE = sys.argv[1:4]
REGION = "us-east-1"
BOGOTA = timezone(timedelta(hours=-5))
JOB = "niif-%s-extraccion-estandar-emisiones" % AMBIENTE
GRUPO_SALIDA = "/aws-glue/jobs/output"
GRUPO_ERROR = "/aws-glue/jobs/error"
STREAM_EVENTOS = "eventos/EMISIONES/%s/%s" % (JOB, JR)
HUELLAS = {
    "2086a5a0cb8ebc0344e0bb761373440bdb59b7b74460d5223132444041423f05":
        "quality del repo data-datalake-niif-pcr-emisiones-glue-job (job original, 853 lineas)",
}
LINEA_BASE_DEV = "DEV, misma version original: 282 a 321 min (19 a 24 nov); version optimizada: 128,8 min (30 nov)"

glue, logs, s3 = (boto3.client(n, region_name=REGION) for n in ("glue", "logs", "s3"))


def ocultar(texto):
    return re.sub(r"\b\d{12}\b", "<cuenta>", str(texto))


def titulo(texto):
    print("\n" + "=" * 100 + "\n" + texto + "\n" + "=" * 100)


def fecha(valor):
    if valor in (None, ""):
        return None
    if isinstance(valor, datetime):
        return valor if valor.tzinfo else valor.replace(tzinfo=timezone.utc)
    if isinstance(valor, (int, float)):
        return datetime.fromtimestamp(valor / 1000, timezone.utc)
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


def leer_s3(uri):
    cubeta, llave = uri[5:].split("/", 1)
    objeto = s3.get_object(Bucket=cubeta, Key=llave)
    return objeto["Body"].read(), objeto["LastModified"]


def nombre_corto(valor):
    return str(valor or "").strip("/").split("/")[-1].upper()


def leer_stream(grupo, stream, patron=None, max_paginas=400):
    argumentos = {"logGroupName": grupo, "logStreamNames": [stream]}
    if patron:
        argumentos["filterPattern"] = patron
    salida = []
    try:
        for n, pagina in enumerate(logs.get_paginator("filter_log_events").paginate(**argumentos)):
            salida.extend(pagina["events"])
            if n + 1 >= max_paginas:
                print("  AVISO: se leyeron solo %d paginas de %s %s" % (max_paginas, grupo, stream))
                break
    except ClientError as error:
        if error.response["Error"]["Code"] != "ResourceNotFoundException":
            print("  AVISO: no se pudo leer %s %s: %s" % (grupo, stream, error.response["Error"]["Code"]))
    return salida


def eventos_json(registros):
    salida = []
    for registro in registros:
        for linea in registro["message"].splitlines():
            linea = linea.strip()
            inicio = linea.find("{")
            if inicio < 0:
                continue
            try:
                dato = json.loads(linea[inicio:])
            except ValueError:
                continue
            if isinstance(dato, dict) and dato.get("evento"):
                dato["_ms"] = registro["timestamp"]
                salida.append(dato)
    return salida


def tablas_de_config(config):
    filas = []
    for fase in config.get("nucleo_comun", {}).get("fases", []):
        for tabla in fase.get("tablas", []):
            filas.append(("NUCLEO", fase.get("fase", tabla.get("fase", 1)), fase.get("modo", tabla.get("modo_fase", "CASCADA")), tabla))
    for ciclo in config.get("ciclos", []):
        for segmento in ciclo.get("segmentos", []):
            for tabla in segmento.get("tablas", []):
                filas.append(("CASO", tabla.get("fase", tabla.get("orden", 1)), tabla.get("modo_fase", segmento.get("forma", "CASCADA")), tabla))
    return filas


def codigo_del_job(definicion, efectivos, inicio):
    titulo("2. CODIGO QUE TIENE HOY EL JOB")
    print("  Definicion del job modificada: %s" % hora(definicion.get("LastModifiedOn")))
    if fecha(definicion.get("LastModifiedOn")) and inicio and fecha(definicion.get("LastModifiedOn")) > fecha(inicio):
        print("  AVISO: la definicion del job cambio DESPUES del inicio de esta ejecucion.")
    script = definicion.get("Command", {}).get("ScriptLocation", "")
    try:
        cuerpo, modificado = leer_s3(script)
    except (ClientError, ValueError) as error:
        print("  No se pudo leer el script %s: %s" % (script, error))
        return ""
    with open(BASE + "-script.py", "wb") as archivo:
        archivo.write(cuerpo)
    texto = cuerpo.decode("utf-8", "replace")
    huella = hashlib.sha256(cuerpo).hexdigest()
    print("  Script : %s" % script)
    print("           modificado %s | %d lineas | sha256 %s" % (hora(modificado), texto.count("\n") + 1, huella))
    print("  Version: %s" % HUELLAS.get(huella, "NO coincide con ninguna version conocida: comparar el archivo guardado"))
    if inicio and modificado > fecha(inicio):
        print("  AVISO: el script cambio DESPUES del inicio de esta ejecucion: la ejecucion pudo usar otra version.")
    codigo = texto
    for uri in [u.strip() for u in efectivos.get("--extra-py-files", "").split(",") if u.strip().startswith("s3://")]:
        try:
            paquete, fecha_paquete = leer_s3(uri)
        except ClientError as error:
            print("  Modulos: %s | no se pudo leer: %s" % (uri, error.response["Error"]["Code"]))
            continue
        archivos = 0
        if uri.endswith(".zip"):
            with zipfile.ZipFile(io.BytesIO(paquete)) as comprimido:
                for nombre in comprimido.namelist():
                    if nombre.endswith(".py"):
                        archivos += 1
                        codigo += "\n" + comprimido.read(nombre).decode("utf-8", "replace")
        print("  Modulos: %s | modificado %s | %d .py | sha256 %s" % (uri, hora(fecha_paquete), archivos, hashlib.sha256(paquete).hexdigest()[:16]))
    if not efectivos.get("--extra-py-files"):
        print("  Modulos: sin --extra-py-files")
    eventos = sorted(set(re.findall(r'["\']evento["\']\s*:\s*["\']([A-Z_]+)["\']', codigo)))
    print("  Eventos que escribe el codigo: %s" % ", ".join(eventos))
    print("  Copia del script guardada en: %s-script.py" % BASE)
    return codigo


def configuracion_leida(efectivos, inicio, codigo):
    titulo("3. CONFIGURACION DE LOS CASOS (JSON en S3 que indica --RUTAS_CONFIG_EXTRACCION)")
    crudo = efectivos.get("--RUTAS_CONFIG_EXTRACCION", "")
    try:
        uris = json.loads(crudo)
    except ValueError:
        print("  --RUTAS_CONFIG_EXTRACCION no es una lista JSON: %s" % crudo)
        return {}
    print("  Orden de los casos (el job original los ejecuta uno tras otro en este orden):")
    for n, uri in enumerate(uris, 1):
        print("    %d. %s" % (n, uri))
    fases_por_caso = {}
    for uri in uris:
        print("\n  -- %s" % uri)
        try:
            cuerpo, modificado = leer_s3(uri)
        except (ClientError, ValueError) as error:
            print("     No se pudo leer: %s" % error)
            continue
        config = json.loads(cuerpo)
        print("     modificado %s" % hora(modificado))
        if inicio and modificado > fecha(inicio):
            print("     AVISO: el JSON cambio DESPUES del inicio: puede no ser lo que leyo esta ejecucion (comparar lote con la seccion 4).")
        print("     caso %s | periodo %s | lote %s | id_ejecucion %s | version_modelo %s" % (
            config.get("nombre_caso"), config.get("periodo_negocio"), config.get("lote_cargue_id"),
            config.get("id_ejecucion"), config.get("version_modelo")))
        control = config.get("control_extraccion", {})
        print("     control_extraccion: %s" % json.dumps(control, ensure_ascii=False))
        if codigo:
            sin_uso = [k for k in control if k not in codigo]
            print("     claves de control_extraccion que el codigo desplegado no menciona: %s" % (sin_uso or "ninguna"))
        filas = tablas_de_config(config)
        nucleo = [f for f in filas if f[0] == "NUCLEO"]
        caso = [f for f in filas if f[0] == "CASO"]
        print("     tablas: nucleo %d | caso %d" % (len(nucleo), len(caso)))
        resumen = defaultdict(lambda: [None, 0])
        for origen, fase, modo, tabla in filas:
            resumen[(origen, fase)][0] = modo
            resumen[(origen, fase)][1] += 1
        print("     fases: " + " | ".join("%s f%s %s x%d" % (o, f, m, n) for (o, f), (m, n) in sorted(resumen.items(), key=lambda x: (x[0][0], int(x[0][1])))))
        paralelas = []
        for origen, fase, modo, tabla in filas:
            lectura = tabla.get("lectura_paralela") or {}
            if lectura.get("habilitada"):
                paralelas.append("%s/%s f%s %s" % (origen, nombre_corto(tabla.get("tabla_relativa") or tabla.get("tabla")), fase,
                                                    {k: v for k, v in lectura.items() if k != "habilitada"}))
        print("     lectura_paralela habilitada (%d):" % len(paralelas))
        for p in paralelas:
            print("       %s" % p)
        fases_por_caso[config.get("nombre_caso")] = filas
        LOTES_JSON[config.get("nombre_caso")] = str(config.get("lote_cargue_id"))
    return fases_por_caso


LOTES_JSON = {}


def comparar_lotes(eventos):
    inicio_job = next((e for e in eventos if e["evento"] == "EMISIONES_INICIO"), None)
    if not inicio_job:
        print("  No hay EMISIONES_INICIO: no se puede comparar el lote leido con el JSON actual.")
        return
    lote = str(inicio_job.get("lote_cargue_id"))
    print("  Lote que leyo esta ejecucion (EMISIONES_INICIO): %s | id_ejecucion %s" % (lote, inicio_job.get("id_ejecucion")))
    for caso, lote_json in LOTES_JSON.items():
        if lote_json == lote:
            print("    %-10s JSON actual con el mismo lote: la seccion 3 describe lo que leyo la ejecucion." % caso)
        else:
            print("    %-10s JSON actual con lote %s, DISTINTO: fue reescrito despues; la seccion 3 NO es lo que leyo la ejecucion." % (caso, lote_json))


def detalle_eventos(eventos, ahora, estado):
    titulo("4. EVENTOS DEL JOB")
    conteo = Counter(e["evento"] for e in eventos)
    print("  " + " | ".join("%s %d" % kv for kv in sorted(conteo.items())))
    for e in eventos:
        if e["evento"] in ("EMISIONES_INICIO", "EMISIONES_EXTRACCION_OK"):
            print("  %s %s | id_ejecucion %s | lote %s | casos %s" % (
                hora(e["_ms"]), e["evento"], e.get("id_ejecucion"), e.get("lote_cargue_id"),
                e.get("casos_activos") or [r.get("caso") for r in e.get("runtimes", [])]))
        if e["evento"] == "CASO_EXTRACCION_OK":
            print("  %s CASO_EXTRACCION_OK %s | calidad_fuentes %s | datasets %d" % (
                hora(e["_ms"]), e.get("nombre_caso"), e.get("calidad_fuentes"), len(e.get("datasets_extraidos") or [])))
    otros = [e for e in eventos if e["evento"] not in {"FASE_INICIO", "TABLA_FIN", "EMISIONES_INICIO", "CASO_EXTRACCION_OK", "EMISIONES_EXTRACCION_OK"}]
    if otros:
        print("  Ultimos eventos de otros tipos (hasta 15):")
        for e in otros[-15:]:
            dato = {k: v for k, v in e.items() if k != "_ms"}
            print("    %s %s" % (hora(e["_ms"]), ocultar(json.dumps(dato, ensure_ascii=False))[:400]))


def tiempos(eventos, ahora, fases_por_caso):
    fases = [e for e in eventos if e["evento"] == "FASE_INICIO"]
    tablas = [e for e in eventos if e["evento"] == "TABLA_FIN"]
    ultimo = {}
    for e in tablas:
        ultimo[(e.get("caso"), str(e.get("tabla_relativa", "")).lower())] = e

    filas = []
    for (caso, relativa), e in ultimo.items():
        inicio_tabla = e.get("fecha_inicio_escritura") or e.get("fecha_inicio_lectura") or e.get("fecha_inicio")
        filas.append({
            "caso": caso, "tabla_relativa": relativa, "estado": e.get("estado"), "datos_nuevos": e.get("datos_nuevos"),
            "registros": e.get("total_registros"),
            "inicio": hora(inicio_tabla), "fin": hora(e.get("fecha_fin") or e["_ms"]),
            "min_lectura_escritura": minutos(e.get("fecha_inicio_escritura"), e.get("fecha_fin_escritura")),
            "min_conteo": minutos(e.get("fecha_inicio_conteo"), e.get("fecha_fin_conteo")),
            "min_total": minutos(inicio_tabla, e.get("fecha_fin") or e["_ms"]),
            "_inicio": fecha(inicio_tabla), "_fin": fecha(e.get("fecha_fin")) or fecha(e["_ms"]),
        })

    titulo("5. TIEMPO POR CASO (reloj, hora Bogota)")
    print("  %-16s %7s %9s %9s %8s %20s %20s %9s %12s" % ("caso", "tablas", "COMPLETE", "REUSED", "otros", "primera", "ultima", "min", "registros"))
    for caso in dict.fromkeys(f["caso"] for f in sorted(filas, key=lambda x: x["_fin"] or ahora)):
        propias = [f for f in filas if f["caso"] == caso]
        estados = Counter(f["estado"] for f in propias)
        inicio_fase = min((fecha(e["_ms"]) for e in fases if e.get("caso") == caso), default=None)
        primera = min([d for d in [inicio_fase] + [f["_inicio"] for f in propias] if d], default=None)
        ultima = max([f["_fin"] for f in propias if f["_fin"]], default=None)
        registros = sum(int(f["registros"] or 0) for f in propias)
        print("  %-16s %7d %9d %9d %8d %20s %20s %9s %12d" % (
            caso, len(propias), estados.get("COMPLETE", 0), estados.get("REUSED", 0),
            len(propias) - estados.get("COMPLETE", 0) - estados.get("REUSED", 0),
            hora(primera), hora(ultima), texto_min(minutos(primera, ultima)), registros))
    esperadas = {c: len(f) for c, f in fases_por_caso.items()}
    if esperadas:
        print("  Tablas esperadas segun la configuracion (nucleo + caso): %s" % esperadas)

    titulo("6. TIEMPO POR FASE")
    for n, e in enumerate(fases):
        nombres = {str(t).upper() for t in (e.get("tablas") or [])}
        propias = [f for f in filas if f["caso"] == e.get("caso") and nombre_corto(f["tabla_relativa"]) in nombres]
        fin = max([f["_fin"] for f in propias if f["_fin"]], default=None)
        abiertas = sorted(nombres - {nombre_corto(f["tabla_relativa"]) for f in propias})
        print("  %-16s fase %-3s %-9s concurrencia %-2s tablas %2d cerradas %2d inicio %s  %s min%s" % (
            e.get("caso"), e.get("fase"), e.get("modo"), e.get("concurrencia_jdbc"), len(nombres), len(propias),
            hora(e["_ms"]), texto_min(minutos(e["_ms"], fin if not abiertas else ahora)),
            ("  ABIERTA, sin TABLA_FIN: %s" % abiertas) if abiertas else ""))

    titulo("7. TABLAS MAS LENTAS (top 25; lectura Oracle + escritura S3 van juntas en el job original)")
    print("  %-16s %-40s %-9s %9s %9s %8s %12s  %s" % ("caso", "tabla_relativa", "estado", "total", "lec+esc", "conteo", "registros", "fin"))
    for f in sorted(filas, key=lambda x: -(x["min_total"] or 0))[:25]:
        print("  %-16s %-40s %-9s %9s %9s %8s %12s  %s" % (
            f["caso"], f["tabla_relativa"][:40], f["estado"], texto_min(f["min_total"]), texto_min(f["min_lectura_escritura"]),
            texto_min(f["min_conteo"]), f["registros"], f["fin"]))
    conteo_total = sum(f["min_conteo"] or 0 for f in filas)
    print("  Suma de minutos de conteo (releer el Parquet para contar filas): %.1f" % conteo_total)

    with open(BASE + "-tablas.csv", "w", newline="", encoding="utf-8") as archivo:
        columnas = ["caso", "tabla_relativa", "estado", "datos_nuevos", "registros", "inicio", "fin", "min_total", "min_lectura_escritura", "min_conteo"]
        escritor = csv.DictWriter(archivo, fieldnames=columnas, extrasaction="ignore")
        escritor.writeheader()
        for f in sorted(filas, key=lambda x: x["_fin"] or ahora):
            escritor.writerow(f)
    print("  Todas las tablas en: %s-tablas.csv" % BASE)


def errores():
    titulo("8. ERRORES DEL DRIVER (grupo /aws-glue/jobs/error, sin ruido de Spark)")
    registros = leer_stream(GRUPO_ERROR, JR, patron='?"ORA-" ?Exception ?Traceback ?ERROR', max_paginas=50)
    ruido = ("AnalyzerLogHelper", "/usr/bin/java", "GlueExceptionAnalysisListener", "WARN ")
    lineas = [r for r in registros if not any(x in r["message"] for x in ruido)]
    print("  Lineas encontradas: %d (se muestran las ultimas 20)" % len(lineas))
    for r in lineas[-20:]:
        print("  %s %s" % (hora(r["timestamp"]), ocultar(r["message"].strip())[:300]))


def historial():
    titulo("9. ULTIMAS 10 EJECUCIONES DEL JOB (para comparar)")
    print("  Referencia: %s" % LINEA_BASE_DEV)
    ejecuciones = glue.get_job_runs(JobName=JOB, MaxResults=10).get("JobRuns", [])
    for r in ejecuciones:
        print("  %s %-10s %7s min %6.1f DPU-h %s x %s %s %s" % (
            hora(r.get("StartedOn")), r["JobRunState"], "%.0f" % (r.get("ExecutionTime", 0) / 60),
            (r.get("DPUSeconds") or 0) / 3600, r.get("WorkerType"), r.get("NumberOfWorkers"),
            r["Id"], "<- esta" if r["Id"] == JR else ""))
        if r.get("ErrorMessage"):
            print("      error: %s" % ocultar(r["ErrorMessage"])[:250])


ahora = datetime.now(timezone.utc)
print("Detalle de ejecucion de Emisiones | ambiente %s | %s | consultado %s (Bogota) | solo lectura" % (AMBIENTE.upper(), JR, hora(ahora)))

titulo("1. EJECUCION")
try:
    definicion = glue.get_job(JobName=JOB)["Job"]
    run = glue.get_job_run(JobName=JOB, RunId=JR)["JobRun"]
except ClientError as error:
    sys.exit("No se pudo leer %s / %s: %s" % (JOB, JR, error.response["Error"]["Code"]))
efectivos = {**definicion.get("DefaultArguments", {}), **run.get("Arguments", {})}
inicio = run.get("StartedOn")
print("  Job %s | estado %s | intento %s" % (JOB, run["JobRunState"], run.get("Attempt")))
print("  Inicio %s | fin %s | %.1f min | %.1f DPU-h | %s x %s | timeout %s min | Glue %s" % (
    hora(inicio), hora(run.get("CompletedOn")), run.get("ExecutionTime", 0) / 60, (run.get("DPUSeconds") or 0) / 3600,
    run.get("WorkerType"), run.get("NumberOfWorkers"), run.get("Timeout"), run.get("GlueVersion")))
if run.get("ErrorMessage"):
    print("  Error: %s" % ocultar(run["ErrorMessage"])[:500])
print("  --EJECUCION_ID %s" % efectivos.get("--EJECUCION_ID", "no viene"))
print("  Argumentos presentes: %s" % ", ".join(sorted(efectivos)))

codigo = codigo_del_job(definicion, efectivos, inicio)
fases_por_caso = configuracion_leida(efectivos, inicio, codigo)

propios = eventos_json(leer_stream(GRUPO_SALIDA, STREAM_EVENTOS))
driver = eventos_json(leer_stream(GRUPO_SALIDA, JR, patron='"evento"'))
vistos, eventos = set(), []
for e in sorted(propios + driver, key=lambda x: x["_ms"]):
    llave = (e["_ms"], e["evento"], e.get("caso"), e.get("fase"), e.get("tabla_relativa"))
    if llave not in vistos:
        vistos.add(llave)
        eventos.append(e)
print("\n  Eventos leidos: stream propio %d | salida del driver %d | unicos %d" % (len(propios), len(driver), len(eventos)))
comparar_lotes(eventos)

detalle_eventos(eventos, ahora, run["JobRunState"])
tiempos(eventos, ahora, fases_por_caso)
errores()
historial()
PY
echo
echo "Salida: $BASE.txt"
echo "Tablas: $BASE-tablas.csv"
echo "Script del job: $BASE-script.py"
