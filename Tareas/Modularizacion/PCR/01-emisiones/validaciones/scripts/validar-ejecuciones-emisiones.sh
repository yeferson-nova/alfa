#!/usr/bin/env bash
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

AMBIENTE="${1:-}"
DESDE="${2:-2026-12-04}"
HORAS_ALERTA="${3:-10}"
if [[ "$AMBIENTE" != "dev" && "$AMBIENTE" != "qa" ]]; then
  echo "Uso: bash validar-ejecuciones-emisiones.sh dev|qa [AAAA-MM-DD] [horas_alerta]"
  exit 1
fi

SALIDA="$HOME/validacion-emisiones-$AMBIENTE-$(date -u +%Y%m%dT%H%M%SZ).txt"
python3 - "$AMBIENTE" "$DESDE" "$HORAS_ALERTA" <<'PY' | tee "$SALIDA"
import json, sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

import boto3
from botocore.exceptions import ClientError

AMBIENTE, DESDE, HORAS_ALERTA = sys.argv[1], sys.argv[2], float(sys.argv[3])
REGION = "us-east-1"
BOGOTA = timezone(timedelta(hours=-5))
JOB = "niif-%s-extraccion-estandar-emisiones" % AMBIENTE
MAQUINA = "niif-%s-emisiones" % AMBIENTE
GRUPO_SALIDA = "/aws-glue/jobs/output"
GRUPO_ERROR = "/aws-glue/jobs/error"
STREAM_EVENTOS = "eventos/EMISIONES/%s/%s"
DESDE_UTC = datetime.strptime(DESDE, "%Y-%m-%d").replace(tzinfo=BOGOTA).astimezone(timezone.utc)
ACTIVOS = ("STARTING", "RUNNING", "STOPPING", "WAITING")

glue, sfn, logs, sts = (boto3.client(n, region_name=REGION) for n in ("glue", "stepfunctions", "logs", "sts"))


def hora(valor):
    if valor is None:
        return "-"
    if isinstance(valor, (int, float)):
        valor = datetime.fromtimestamp(valor / 1000, timezone.utc)
    return valor.astimezone(BOGOTA).strftime("%Y-%m-%d %H:%M:%S")


def duracion(segundos):
    if segundos is None:
        return "-"
    segundos = int(segundos)
    return "%d h %02d min" % (segundos // 3600, segundos % 3600 // 60)


def minutos(ms):
    return "-" if ms is None else "%.1f min" % (ms / 60000)


def titulo(texto):
    print("\n" + "=" * 100 + "\n" + texto + "\n" + "=" * 100)


def eventos_del_stream(grupo, stream, patron=None, max_paginas=200):
    salida = []
    argumentos = {"logGroupName": grupo, "logStreamNames": [stream]}
    if patron:
        argumentos["filterPattern"] = patron
    try:
        for n, pagina in enumerate(logs.get_paginator("filter_log_events").paginate(**argumentos)):
            salida.extend(pagina["events"])
            if n + 1 >= max_paginas:
                print("  AVISO: se leyeron solo las primeras %d paginas de %s" % (max_paginas, stream))
                break
    except ClientError as error:
        if error.response["Error"]["Code"] != "ResourceNotFoundException":
            print("  AVISO: no se pudo leer %s %s: %s" % (grupo, stream, error.response["Error"]["Code"]))
    return salida


def como_json(eventos):
    salida = []
    for e in eventos:
        texto = e["message"].strip()
        inicio = texto.find("{")
        if inicio < 0:
            continue
        try:
            dato = json.loads(texto[inicio:])
        except ValueError:
            continue
        if isinstance(dato, dict) and "evento" in dato:
            dato["_ms"] = e["timestamp"]
            salida.append(dato)
    return salida


def eventos_del_job(jr):
    propios = como_json(eventos_del_stream(GRUPO_SALIDA, STREAM_EVENTOS % (JOB, jr)))
    respaldo = como_json(eventos_del_stream(GRUPO_SALIDA, jr, patron='"evento"', max_paginas=50))
    origen = "stream de eventos" if propios else ("salida del driver" if respaldo else "ninguno")
    vistos, unidos = set(), []
    for e in sorted(propios + respaldo, key=lambda x: x["_ms"]):
        llave = (e["_ms"], e.get("evento"), e.get("paso"), e.get("caso"), e.get("fase"), e.get("tabla_relativa"))
        if llave not in vistos:
            vistos.add(llave)
            unidos.append(e)
    return unidos, origen


def modo_texto(valor):
    if valor is True:
        return "PARALELO"
    if valor is False:
        return "SERIE"
    return "SIN DATO"


def revisar_modo(eventos):
    print("\n  1. MODO CON QUE INICIO (evento CONCURRENCIA_APLICADA)")
    conc = [e for e in eventos if e["evento"] == "CONCURRENCIA_APLICADA"]
    if not conc:
        print("     No hay evento CONCURRENCIA_APLICADA: el job fallo antes de extraer, el codigo desplegado no lo escribe o no se publico.")
        return
    c = conc[0]
    print("     Casos entre si : %s (casos_en_paralelo=%s)" % (modo_texto(c.get("casos_en_paralelo")), c.get("casos_en_paralelo")))
    print("     Nucleo         : %s (nucleo_en_paralelo=%s)" % (modo_texto(c.get("nucleo_en_paralelo")), c.get("nucleo_en_paralelo")))
    print("     Sesiones Oracle: %s" % c.get("max_sesiones_oracle"))
    for caso in c.get("casos", []):
        cascada = "CASCADA_POR_FASE" in (caso.get("modos_paralelos") or [])
        print("     %-12s tablas por fase: %-8s max_concurrencia_jdbc=%s modos_paralelos=%s" % (
            caso.get("caso"), "PARALELO" if cascada else "SERIE", caso.get("max_concurrencia_jdbc"),
            caso.get("modos_paralelos")))


def revisar_paralelo_observado(eventos):
    inicios = [(e["_ms"], e.get("caso")) for e in eventos if e["evento"] == "PASO_INICIO" and e.get("paso") in ("extraer_caso", "extraer_nucleo")]
    fines = {(e.get("paso"), e.get("caso")): e["_ms"] for e in eventos if e["evento"] == "PASO_FIN" and e.get("paso") in ("extraer_caso", "extraer_nucleo")}
    if len(inicios) < 2:
        return
    inicios.sort()
    print("\n  2. PARALELO OBSERVADO (inicio de cada caso y del nucleo)")
    for ms, caso in inicios:
        fin = fines.get(("extraer_nucleo" if caso == "emisiones_comun" else "extraer_caso", caso))
        print("     %-12s inicio %s  fin %s" % (caso, hora(ms), hora(fin) if fin else "SIN FIN"))
    separacion = (inicios[-1][0] - inicios[0][0]) / 60000
    print("     Entre el primer y el ultimo inicio hay %.1f min: %s" % (
        separacion, "arrancaron juntos (paralelo)" if separacion < 5 else "arrancaron uno tras otro (serie o espera)"))


def revisar_identidad(eventos):
    ini = next((e for e in eventos if e["evento"] == "EMISIONES_INICIO"), None)
    res = next((e for e in eventos if e["evento"] == "EJECUCION_ID_RESUELTO"), None)
    if ini:
        print("     Periodo %s | lote %s | casos %s" % (ini.get("periodo_negocio"), ini.get("lote_cargue_id"), ini.get("casos_activos")))
    if res:
        print("     id_ejecucion %s (origen %s, recibido %s)" % (res.get("id_ejecucion"), res.get("origen"), res.get("id_ejecucion_recibido")))


def revisar_fases(eventos):
    print("\n  3. FASES (modo y concurrencia reales de cada fase)")
    fin_fase = {(e.get("caso"), e.get("fase")): e for e in eventos if e["evento"] == "PASO_FIN" and e.get("paso") == "extraer_fase"}
    fases = [e for e in eventos if e["evento"] == "FASE_INICIO"]
    if not fases:
        print("     Sin eventos FASE_INICIO.")
        return
    for e in fases:
        f = fin_fase.get((e.get("caso"), e.get("fase")))
        estado = "%s en %s" % (f.get("resultado"), minutos(f.get("duracion_ms"))) if f else "SIN TERMINAR"
        print("     %-12s fase %-4s modo %-17s concurrencia %-3s tablas %-3d inicio %s  %s" % (
            e.get("caso"), e.get("fase"), e.get("modo"), e.get("concurrencia_jdbc"), len(e.get("tablas") or []), hora(e["_ms"]), estado))


def revisar_tablas(eventos):
    print("\n  4. TABLAS")
    inicio = [e for e in eventos if e["evento"] == "PASO_INICIO" and e.get("paso") == "extraer_tabla"]
    fin = [e for e in eventos if e["evento"] == "PASO_FIN" and e.get("paso") == "extraer_tabla"]
    reus = [e for e in eventos if e["evento"] == "CHECKPOINT_REUTILIZADO"]
    resultados = Counter(e.get("resultado") for e in fin)
    estados = Counter(e.get("estado") for e in eventos if e["evento"] == "TABLA_FIN")
    print("     Iniciadas %d | terminadas %d %s | reutilizadas por checkpoint %d | estados %s" % (
        len(inicio), len(fin), dict(resultados), len(reus), dict(estados)))
    lentas = sorted((e for e in fin if e.get("duracion_ms") is not None), key=lambda x: -x["duracion_ms"])[:8]
    if lentas:
        print("     Mas lentas:")
        for e in lentas:
            print("       %-12s fase %-4s %-45s %s %s" % (e.get("caso"), e.get("fase"), e.get("tabla_relativa"), minutos(e.get("duracion_ms")), e.get("resultado")))


def pasos_abiertos(eventos):
    abiertos = {}
    for e in eventos:
        if e["evento"] not in ("PASO_INICIO", "PASO_FIN", "COMPONENTE_INICIO", "COMPONENTE_FIN"):
            continue
        llave = (e.get("paso"), e.get("caso"), e.get("fase"), e.get("tabla_relativa"), e.get("contexto"))
        if e["evento"].endswith("_INICIO"):
            abiertos[llave] = e["_ms"]
        else:
            abiertos.pop(llave, None)
    return sorted(abiertos.items(), key=lambda x: x[1])


def revisar_abiertos(eventos, fin_ms):
    print("\n  5. PASOS QUE INICIARON Y NO TERMINARON (donde quedo)")
    abiertos = pasos_abiertos(eventos)
    if not abiertos:
        print("     Ninguno.")
        return []
    for (paso, caso, fase, tabla, contexto), ms in abiertos:
        print("     %-15s caso %-12s fase %-4s %-45s desde %s  (%s abierto)" % (
            paso, caso or "-", fase or "-", tabla or contexto or "-", hora(ms), duracion((fin_ms - ms) / 1000)))
    return abiertos


def revisar_errores(eventos, jr):
    print("\n  6. ERRORES Y AVISOS DEL JOB")
    errores = [e for e in eventos if e["evento"] == "ERROR_CLASIFICADO"]
    for e in errores:
        print("     ERROR %s paso %s caso %s fase %s tabla %s" % (hora(e["_ms"]), e.get("paso"), e.get("caso"), e.get("fase"), e.get("tabla_relativa")))
        print("           %s | %s | %s: %s" % (e.get("error_codigo"), e.get("error_dominio"), e.get("error_tipo"), e.get("error_detalle")))
    avisos = Counter(e["evento"] for e in eventos if str(e["evento"]).startswith("ADVERTENCIA_"))
    if avisos:
        print("     Avisos: %s" % dict(avisos))
    if not errores and not avisos:
        print("     Sin ERROR_CLASIFICADO ni ADVERTENCIA_ en los eventos.")
    lineas = [e["message"].strip() for e in eventos_del_stream(GRUPO_ERROR, jr, patron='?Traceback ?Exception ?"Error:" ?ERROR', max_paginas=20)]
    lineas = [l for l in lineas if " WARN " not in l][-8:]
    if lineas:
        print("     Ultimas lineas de error en %s:" % GRUPO_ERROR)
        for l in lineas:
            print("       " + l[:300].replace("\n", " | "))


def revisar_cierre(eventos, fin_ms, estado):
    print("\n  7. CIERRE")
    casos_ok = [e.get("nombre_caso") for e in eventos if e["evento"] == "CASO_EXTRACCION_OK"]
    total_ok = any(e["evento"] == "EMISIONES_EXTRACCION_OK" for e in eventos)
    comp = next((e for e in eventos if e["evento"] == "COMPONENTE_FIN"), None)
    print("     Casos con CASO_EXTRACCION_OK: %s" % (casos_ok or "ninguno"))
    print("     EMISIONES_EXTRACCION_OK: %s | COMPONENTE_FIN: %s" % ("SI" if total_ok else "NO", comp.get("resultado") if comp else "NO"))
    if eventos:
        silencio = (fin_ms - eventos[-1]["_ms"]) / 1000
        print("     Ultimo evento %s (%s): %s antes del %s" % (
            hora(eventos[-1]["_ms"]), eventos[-1]["evento"], duracion(silencio), "momento actual" if estado in ACTIVOS else "fin del job"))
        if silencio > 3600:
            print("     AVISO: mas de 1 hora sin eventos. Si el job se detuvo, hasta 30 s de eventos sin enviar se pierden.")


def diagnostico(run, eventos, abiertos, horas):
    estado = run["JobRunState"]
    tablas_abiertas = [k for k, _ in abiertos if k[0] == "extraer_tabla"]
    contextos = [k for k, _ in abiertos if k[0] == "cargar_contexto"]
    if estado == "SUCCEEDED" and horas <= HORAS_ALERTA:
        return "Termino bien y dentro del tiempo."
    if not eventos:
        return "Sin eventos del job: revisar ErrorMessage y el grupo %s (falla al arrancar, por ejemplo modulos faltantes)." % GRUPO_ERROR
    if tablas_abiertas:
        return "Quedo leyendo %s. Si no hay error, la consulta a Oracle no respondio: el DBA revisa la sesion del usuario del job." % ", ".join("%s/%s" % (k[1], k[3]) for k in tablas_abiertas)
    if contextos:
        return "Quedo cargando el contexto %s." % ", ".join("%s/%s" % (k[1], k[4]) for k in contextos)
    if any(e["evento"] == "ERROR_CLASIFICADO" for e in eventos):
        return "Fallo con error clasificado (ver punto 6)."
    if estado == "SUCCEEDED":
        return "Termino bien pero tardo mas de %s h: comparar las fases y tablas mas lentas." % HORAS_ALERTA
    return "Estado %s sin paso abierto claro: revisar los ultimos eventos y el grupo %s." % (estado, GRUPO_ERROR)


def revisar_job(run):
    jr = run["Id"]
    estado = run["JobRunState"]
    inicio = run.get("StartedOn")
    fin = run.get("CompletedOn") or datetime.now(timezone.utc)
    segundos = (fin - inicio).total_seconds()
    horas = segundos / 3600
    marca = "  <<< MAS DE %s H" % HORAS_ALERTA if horas > HORAS_ALERTA else ""
    titulo("JOB %s\n%s | inicio %s | fin %s | duracion %s%s" % (
        jr, estado, hora(inicio), hora(run.get("CompletedOn")) if run.get("CompletedOn") else "EN CURSO", duracion(segundos), marca))
    args = run.get("Arguments", {})
    print("  Workers %s x %s | timeout %s min | intento %s | --extra-py-files %s | --EJECUCION_ID %s" % (
        run.get("NumberOfWorkers"), run.get("WorkerType"), run.get("Timeout"), run.get("Attempt"),
        "SI" if "--extra-py-files" in args else "NO (puede venir del job)", "SI" if "--EJECUCION_ID" in args else "NO"))
    if run.get("ErrorMessage"):
        print("  ErrorMessage: %s" % run["ErrorMessage"][:500])
    eventos, origen = eventos_del_job(jr)
    print("  Eventos leidos: %d (origen: %s)" % (len(eventos), origen))
    revisar_identidad(eventos)
    revisar_modo(eventos)
    revisar_paralelo_observado(eventos)
    revisar_fases(eventos)
    revisar_tablas(eventos)
    fin_ms = int(fin.timestamp() * 1000)
    abiertos = revisar_abiertos(eventos, fin_ms)
    revisar_errores(eventos, jr)
    revisar_cierre(eventos, fin_ms, estado)
    texto = diagnostico(run, eventos, abiertos, horas)
    print("\n  DIAGNOSTICO: %s" % texto)
    return {"jr": jr, "estado": estado, "inicio": hora(inicio), "duracion": duracion(segundos), "alerta": bool(marca), "diagnostico": texto}


def jobs_desde():
    salida = []
    for pagina in glue.get_paginator("get_job_runs").paginate(JobName=JOB):
        for r in pagina["JobRuns"]:
            if r["StartedOn"] >= DESDE_UTC:
                salida.append(r)
        if pagina["JobRuns"] and pagina["JobRuns"][-1]["StartedOn"] < DESDE_UTC:
            break
    return sorted(salida, key=lambda r: r["StartedOn"])


def historia(arn):
    eventos = []
    for pagina in sfn.get_paginator("get_execution_history").paginate(executionArn=arn, includeExecutionData=True):
        eventos.extend(pagina["events"])
    return eventos


def revisar_mallas():
    cuenta = sts.get_caller_identity()["Account"]
    arn = "arn:aws:states:%s:%s:stateMachine:%s" % (REGION, cuenta, MAQUINA)
    titulo("STEP FUNCTION %s desde %s" % (MAQUINA, DESDE))
    ejecuciones = []
    try:
        for pagina in sfn.get_paginator("list_executions").paginate(stateMachineArn=arn):
            nuevas = [e for e in pagina["executions"] if e["startDate"] >= DESDE_UTC]
            ejecuciones.extend(nuevas)
            if len(nuevas) < len(pagina["executions"]):
                break
    except ClientError as error:
        print("  No se pudo leer la Step Function: %s" % error.response["Error"]["Code"])
        return {}
    jobs_por_malla = {}
    for e in sorted(ejecuciones, key=lambda x: x["startDate"]):
        d = sfn.describe_execution(executionArn=e["executionArn"])
        fin = d.get("stopDate") or datetime.now(timezone.utc)
        print("\n  EJECUCION %s | %s | inicio %s | fin %s | duracion %s | redrive %s %s" % (
            e["name"], d["status"], hora(d["startDate"]), hora(d.get("stopDate")) if d.get("stopDate") else "EN CURSO",
            duracion((fin - d["startDate"]).total_seconds()), d.get("redriveCount", 0), d.get("redriveStatus", "")))
        if d.get("error") or d.get("cause"):
            print("    Error: %s | %s" % (d.get("error"), str(d.get("cause"))[:400]))
        abiertos = {}
        for ev in historia(e["executionArn"]):
            tipo = ev["type"]
            if "stateEnteredEventDetails" in ev:
                abiertos[ev["stateEnteredEventDetails"]["name"]] = ev["timestamp"]
            elif "stateExitedEventDetails" in ev:
                nombre = ev["stateExitedEventDetails"]["name"]
                entro = abiertos.pop(nombre, None)
                print("    %-32s %s -> %s  %s" % (nombre, hora(entro), hora(ev["timestamp"]), duracion((ev["timestamp"] - entro).total_seconds()) if entro else "-"))
            if tipo in ("TaskSubmitted", "TaskSucceeded", "TaskFailed", "TaskTimedOut"):
                detalle = ev.get("taskSubmittedEventDetails") or ev.get("taskSucceededEventDetails") or ev.get("taskFailedEventDetails") or ev.get("taskTimedOutEventDetails") or {}
                texto = detalle.get("output") or ""
                try:
                    dato = json.loads(texto) if texto else {}
                except ValueError:
                    dato = {}
                jr = dato.get("JobRunId") or dato.get("Id")
                if jr:
                    jobs_por_malla[jr] = e["name"]
                if tipo != "TaskSubmitted" and tipo != "TaskSucceeded":
                    print("    %s: %s | %s" % (tipo, detalle.get("error"), str(detalle.get("cause"))[:400]))
            if tipo in ("ExecutionAborted", "ExecutionFailed", "ExecutionTimedOut", "ExecutionRedriven"):
                print("    %s %s" % (tipo, hora(ev["timestamp"])))
        for nombre, entro in abiertos.items():
            print("    %-32s %s -> SIN SALIR (%s)" % (nombre, hora(entro), duracion((fin - entro).total_seconds())))
    if not ejecuciones:
        print("  Sin ejecuciones desde %s." % DESDE)
    return jobs_por_malla


print("Validacion de Emisiones | ambiente %s | desde %s (Bogota) | alerta > %s h | %s" % (
    AMBIENTE.upper(), DESDE, HORAS_ALERTA, hora(datetime.now(timezone.utc))))
try:
    definicion = glue.get_job(JobName=JOB)["Job"]
except ClientError as error:
    sys.exit("No se pudo leer el job %s: %s" % (JOB, error.response["Error"]["Code"]))
defecto = definicion.get("DefaultArguments", {})
print("Job %s | Glue %s | %s x %s | timeout %s min | --extra-py-files %s" % (
    JOB, definicion.get("GlueVersion"), definicion.get("NumberOfWorkers"), definicion.get("WorkerType"),
    definicion.get("Timeout"), defecto.get("--extra-py-files", "NO CONFIGURADO")))

jobs_por_malla = revisar_mallas()
resumen = []
for run in jobs_desde():
    fila = revisar_job(run)
    fila["malla"] = jobs_por_malla.get(run["Id"], "-")
    resumen.append(fila)

titulo("RESUMEN")
if not resumen:
    print("  Sin ejecuciones del job desde %s." % DESDE)
for f in resumen:
    print("  %s %-9s %s %-12s %s malla %s\n      %s" % (
        "!!" if f["alerta"] or f["estado"] != "SUCCEEDED" else "  ", f["estado"], f["inicio"], f["duracion"], f["jr"], f["malla"], f["diagnostico"]))
PY
echo
echo "Salida guardada en: $SALIDA"
