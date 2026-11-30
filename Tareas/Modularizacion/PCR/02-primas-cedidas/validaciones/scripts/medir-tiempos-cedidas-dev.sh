#!/usr/bin/env bash
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
OUT="medir-tiempos-cedidas-dev-$(date +%Y%m%d-%H%M%S).txt"
python3 - > "$OUT" 2>&1 <<'EOF'
import difflib
import hashlib
import json
import re
import statistics
from collections import defaultdict

import boto3

FILTRO = "cedid"
JOB_EMISIONES = "niif-dev-extraccion-estandar-emisiones"
MAX_CORRIDAS = 1000
MAX_LOTES = 15
LOTES_CON_CONTROL = 3
EJECUCIONES_SFN = 30
HISTORIAL_SFN = 2
MAX_EVENTOS_SFN = 60000
DPU_POR_WORKER = {"G.025X": 0.25, "G.1X": 1, "G.2X": 2, "G.4X": 4, "G.8X": 8, "Standard": 1}
SHA_QUALITY = {"2904f364d82a": "extraccion_estandar_cedida.py", "81e0f64a4e39": "validacion_tecnica_cedidas.py"}
REFERENCIA_JENKINS = {
    "niif-dev-extraccion-estandar-primas-cedidas": "s3://niif-dev-assets/glue-resources/pcr-cedidas/jobs/extraccion_estandar_cedida.py",
    "niif-dev-validacion-tecnica-primas-cedidas": "s3://niif-dev-assets/glue-resources/pcr-cedidas/jobs/validacion_tecnica_cedidas.py",
}
MAX_LINEAS_DIFF = 600
EM_DATASETS = ("em_3", "em_opr", "em_pub_acu", "em_st_cob")
PREFIJO_DESPLIEGUE = ("niif-dev-assets", "glue-resources/pcr-cedidas/")
CLAVE_SENSIBLE = re.compile(r"pass|secret|token|clave|credential", re.I)

glue = boto3.client("glue")
s3 = boto3.client("s3")
sfn = boto3.client("stepfunctions")


def limpiar(texto):
    texto = re.sub(r"\b\d{12}\b", "<cuenta>", str(texto))
    return re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", "<ip>", texto)


def p(*partes):
    print(limpiar(" ".join(str(x) for x in partes)))


def titulo(texto):
    p("")
    p("==", texto)


def separar_s3(uri):
    b, _, k = str(uri).replace("s3://", "", 1).partition("/")
    return b, k


def leer_s3(uri):
    b, k = separar_s3(uri)
    return s3.get_object(Bucket=b, Key=k)["Body"].read()


def leer_json(uri):
    return json.loads(leer_s3(uri).decode("utf-8-sig"))


def render(valor, datos):
    for clave, item in datos.items():
        valor = valor.replace("{" + clave + "}", str(item))
    return valor


def minutos(segundos):
    return f"{segundos / 60:.1f}" if segundos is not None else "-"


def resumen(valores):
    v = [x for x in valores if x is not None]
    if not v:
        return "n=0"
    return (f"n={len(v)} min={min(v) / 60:.1f} mediana={statistics.median(v) / 60:.1f} "
            f"max={max(v) / 60:.1f} suma={sum(v) / 60:.1f} min")


def dpu_horas(r):
    if r.get("DPUSeconds"):
        return r["DPUSeconds"] / 3600
    capacidad = r.get("MaxCapacity") or (r.get("NumberOfWorkers") or 0) * DPU_POR_WORKER.get(r.get("WorkerType"), 1)
    return capacidad * (r.get("ExecutionTime") or 0) / 3600


def reloj(r):
    if r.get("StartedOn") and r.get("CompletedOn"):
        return (r["CompletedOn"] - r["StartedOn"]).total_seconds()
    return None


def argumentos(r):
    return {k.lstrip("-"): v for k, v in (r.get("Arguments") or {}).items()}


def corridas_de(job):
    salida = []
    for pagina in glue.get_paginator("get_job_runs").paginate(JobName=job):
        salida += pagina["JobRuns"]
        if len(salida) >= MAX_CORRIDAS:
            break
    return salida[:MAX_CORRIDAS]


titulo("1. Jobs de Glue con '" + FILTRO + "' en el nombre")
jobs = []
for pagina in glue.get_paginator("get_jobs").paginate():
    jobs += [j for j in pagina["Jobs"] if FILTRO in j["Name"].lower()]
for j in jobs:
    p("--", j["Name"])
    p("   script:", j["Command"].get("ScriptLocation"), "| glue:", j.get("GlueVersion"),
      "| worker:", f"{j.get('WorkerType')}x{j.get('NumberOfWorkers')}", "| timeout:", j.get("Timeout"),
      "| max_concurrentes:", (j.get("ExecutionProperty") or {}).get("MaxConcurrentRuns"))
    p("   conexiones:", (j.get("Connections") or {}).get("Connections"), "| creado:", j.get("CreatedOn"),
      "| modificado:", j.get("LastModifiedOn"))
    for k, v in sorted((j.get("DefaultArguments") or {}).items()):
        p("   arg", k, "=", "<oculto>" if CLAVE_SENSIBLE.search(k) else v)
if not jobs:
    p("ningun job encontrado")

titulo("2. Script desplegado frente a quality")
for j in jobs:
    uri = j["Command"].get("ScriptLocation")
    try:
        cuerpo = leer_s3(uri)
    except Exception as exc:
        p("--", j["Name"], "no se pudo leer", uri, type(exc).__name__)
        continue
    nombre = uri.rsplit("/", 1)[-1]
    sha = hashlib.sha256(cuerpo).hexdigest()[:12]
    igual = SHA_QUALITY.get(sha)
    veredicto = f"IGUAL A QUALITY ({igual})" if igual else "NO ES UN ARCHIVO DE QUALITY"
    try:
        b, k = separar_s3(uri)
        modificado = str(s3.head_object(Bucket=b, Key=k)["LastModified"])[:19]
    except Exception as exc:
        modificado = type(exc).__name__
    p("--", j["Name"], "|", nombre, "| sha", sha, "| lineas", cuerpo.count(b"\n"), "| escrito", modificado, "|", veredicto)
    referencia = REFERENCIA_JENKINS.get(j["Name"])
    if not referencia or igual:
        continue
    try:
        base = leer_s3(referencia).decode("utf-8", "replace").splitlines()
    except Exception as exc:
        p("   no se pudo leer la referencia", referencia, type(exc).__name__)
        continue
    diferencia = list(difflib.unified_diff(base, cuerpo.decode("utf-8", "replace").splitlines(),
                                           "jenkins/" + referencia.rsplit("/", 1)[-1], "job/" + nombre, lineterm="", n=1))
    p(f"   diferencia con lo que publico Jenkins ({referencia}): {len(diferencia)} lineas")
    for linea in diferencia[:MAX_LINEAS_DIFF]:
        p("   |", linea)
    if len(diferencia) > MAX_LINEAS_DIFF:
        p("   | ... recortado")
b, pref = PREFIJO_DESPLIEGUE
p("-- objetos en", f"s3://{b}/{pref}")
try:
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=b, Prefix=pref):
        for o in pagina.get("Contents", []):
            p("  ", str(o["LastModified"])[:19], f"{o['Size']:>10}", o["Key"])
except Exception as exc:
    p("   no se pudo listar:", type(exc).__name__)

titulo("3. Corridas por job (ultimas " + str(MAX_CORRIDAS) + ")")
corridas = []
for j in jobs:
    lista = corridas_de(j["Name"])
    p("--", j["Name"], "corridas:", len(lista))
    p(f"   {'inicio':<19} {'estado':<10} {'reloj':>6} {'ejec':>6} {'DPU-h':>6} {'worker':>8}  fase ventana periodo lote error")
    por_defecto = {k.lstrip("-"): v for k, v in (j.get("DefaultArguments") or {}).items()}
    for r in lista:
        a = {**por_defecto, **argumentos(r)}
        corridas.append((j["Name"], r, a))
        error = limpiar((r.get("ErrorMessage") or "").replace("\n", " "))[:160]
        p(f"   {str(r.get('StartedOn'))[:19]:<19} {r['JobRunState']:<10} {minutos(reloj(r)):>6} "
          f"{minutos(r.get('ExecutionTime')):>6} {dpu_horas(r):>6.2f} {str(r.get('WorkerType')) + 'x' + str(r.get('NumberOfWorkers')):>8}  "
          f"{a.get('FASE', '-')} {a.get('VENTANA_ID', '-')} {a.get('PERIODO_NEGOCIO', '-')} {a.get('LOTE_CARGUE_ID', '-')} {error}")
p("-- corridas de", JOB_EMISIONES, "con una configuracion de cedidas")
try:
    for r in corridas_de(JOB_EMISIONES):
        a = argumentos(r)
        if any(FILTRO in str(v).lower() for v in a.values()):
            p("  ", str(r.get("StartedOn"))[:19], r["JobRunState"], minutos(reloj(r)), "min",
              {k: v for k, v in a.items() if FILTRO in str(v).lower()}, limpiar(r.get("ErrorMessage") or "")[:160])
except Exception as exc:
    p("   no se pudo leer:", type(exc).__name__)

titulo("4. Resumen por job y fase (reloj de cada corrida)")
por_fase = defaultdict(list)
for nombre, r, a in corridas:
    por_fase[(nombre, a.get("FASE", "-"))].append((r, a))
for (nombre, fase), items in sorted(por_fase.items()):
    ok = [r for r, _ in items if r["JobRunState"] == "SUCCEEDED"]
    ventanas = sorted({a.get("VENTANA_ID", "-") for _, a in items})
    p(f"{nombre} | {fase:<22} | corridas {len(items):>3} ok {len(ok):>3} | ventanas {','.join(ventanas)[:40]:<12} | "
      f"OK: {resumen([reloj(r) for r in ok])} | DPU-h ok {sum(dpu_horas(r) for r in ok):.2f}")

titulo("5. Resumen por lote (todas las fases de un lote)")
por_lote = defaultdict(list)
for nombre, r, a in corridas:
    if a.get("LOTE_CARGUE_ID"):
        por_lote[(nombre, a["LOTE_CARGUE_ID"])].append((r, a))
lotes = sorted(por_lote.items(), key=lambda x: min(r["StartedOn"] for r, _ in x[1]), reverse=True)[:MAX_LOTES]
for (nombre, lote), items in lotes:
    inicio = min(r["StartedOn"] for r, _ in items)
    fines = [r["CompletedOn"] for r, _ in items if r.get("CompletedOn")]
    ok = [(r, a) for r, a in items if r["JobRunState"] == "SUCCEEDED"]
    fases_ok = sorted({a.get("FASE") or "-" for _, a in ok})
    estados = defaultdict(int)
    for r, _ in items:
        estados[r["JobRunState"]] += 1
    total_reloj = (max(fines) - inicio).total_seconds() if fines else None
    p(f"{nombre} | lote {lote} | periodo {items[0][1].get('PERIODO_NEGOCIO')} | inicio {str(inicio)[:19]} | "
      f"reloj {minutos(total_reloj)} min | suma ejec {minutos(sum(r.get('ExecutionTime') or 0 for r, _ in items))} min | "
      f"DPU-h {sum(dpu_horas(r) for r, _ in items):.2f} | corridas {dict(estados)} | fases ok {len(fases_ok)}: {','.join(fases_ok)}")
    ultima = {}
    for r, a in ok:
        clave = (a.get("FASE") or "-", a.get("VENTANA_ID") or "-")
        if clave not in ultima or r["StartedOn"] > ultima[clave]["StartedOn"]:
            ultima[clave] = r
    if not ultima or set(ultima) == {("-", "-")}:
        continue
    p("   -- cadena completa: ultima corrida exitosa de cada fase y ventana")
    por_fase_lote = defaultdict(list)
    for (fase, _), r in ultima.items():
        por_fase_lote[fase].append(r)
    for fase, rs in sorted(por_fase_lote.items()):
        p(f"      {fase:<28} corridas {len(rs):>3} | suma {minutos(sum(reloj(r) or 0 for r in rs)):>7} min | "
          f"DPU-h {sum(dpu_horas(r) for r in rs):>7.2f} | de {str(min(r['StartedOn'] for r in rs))[:19]} a "
          f"{str(max(r['CompletedOn'] for r in rs if r.get('CompletedOn')))[:19]}")
    elegidas = list(ultima.values())
    p(f"      TOTAL                        corridas {len(elegidas):>3} | suma {minutos(sum(reloj(r) or 0 for r in elegidas)):>7} min | "
      f"DPU-h {sum(dpu_horas(r) for r in elegidas):>7.2f}")

titulo("6. Step Functions con '" + FILTRO + "' en el nombre o en su definicion")
maquinas = []
for pagina in sfn.get_paginator("list_state_machines").paginate():
    for m in pagina["stateMachines"]:
        if FILTRO in m["name"].lower():
            maquinas.append(m)
            continue
        try:
            texto = sfn.describe_state_machine(stateMachineArn=m["stateMachineArn"])["definition"]
        except Exception:
            continue
        if FILTRO in texto.lower():
            maquinas.append(m)


def recorrer_estados(estados, nivel, salida):
    for nombre, e in estados.items():
        recurso = e.get("Resource", "")
        job = ((e.get("Parameters") or e.get("Arguments") or {}).get("JobName")) or ""
        extra = ""
        if e.get("Type") == "Map":
            extra = f" MaxConcurrency={e.get('MaxConcurrency')}"
        salida.append(f"{'   ' * nivel}{nombre} [{e.get('Type')}] {recurso.rsplit(':', 1)[-1]} {job}{extra}")
        for rama in e.get("Branches", []):
            recorrer_estados(rama.get("States", {}), nivel + 1, salida)
        interno = e.get("ItemProcessor") or e.get("Iterator")
        if interno:
            recorrer_estados(interno.get("States", {}), nivel + 1, salida)


def tiempos_por_estado(arn):
    entradas, totales = {}, defaultdict(list)
    eventos = 0
    for pagina in sfn.get_paginator("get_execution_history").paginate(executionArn=arn):
        for ev in pagina["events"]:
            eventos += 1
            detalle_in = ev.get("stateEnteredEventDetails")
            detalle_out = ev.get("stateExitedEventDetails")
            if detalle_in:
                entradas.setdefault(detalle_in["name"], []).append(ev["timestamp"])
            elif detalle_out and entradas.get(detalle_out["name"]):
                totales[detalle_out["name"]].append((ev["timestamp"] - entradas[detalle_out["name"]].pop(0)).total_seconds())
        if eventos >= MAX_EVENTOS_SFN:
            break
    return totales, eventos


for m in maquinas:
    p("--", m["name"])
    try:
        definicion = json.loads(sfn.describe_state_machine(stateMachineArn=m["stateMachineArn"])["definition"])
        lineas = []
        recorrer_estados(definicion.get("States", {}), 1, lineas)
        for linea in lineas:
            p(linea)
    except Exception as exc:
        p("   definicion no disponible:", type(exc).__name__)
    ejecuciones = sfn.list_executions(stateMachineArn=m["stateMachineArn"], maxResults=EJECUCIONES_SFN)["executions"]
    for e in ejecuciones:
        d = (e["stopDate"] - e["startDate"]).total_seconds() if e.get("stopDate") else None
        p(f"   {str(e['startDate'])[:19]}  {e['status']:<10} {minutos(d):>7} min  {e['name']}")
    p("   SUCCEEDED:", resumen([(e["stopDate"] - e["startDate"]).total_seconds() for e in ejecuciones if e["status"] == "SUCCEEDED"]))
    for e in ejecuciones[:HISTORIAL_SFN]:
        totales, eventos = tiempos_por_estado(e["executionArn"])
        p(f"   -- tiempos por estado de {e['name']} ({eventos} eventos)")
        for nombre, valores in sorted(totales.items(), key=lambda x: -sum(x[1])):
            p(f"      {nombre:<40} {resumen(valores)}")
if not maquinas:
    p("ninguna Step Function encontrada")

titulo("7. Configuracion de extraccion usada")
configs = {}
for nombre, r, a in corridas:
    uri = a.get("RUTA_CONFIG_EXTRACCION")
    if uri and uri not in configs:
        try:
            configs[uri] = leer_json(uri)
        except Exception as exc:
            configs[uri] = None
            p("--", uri, "no se pudo leer:", type(exc).__name__)
for j in jobs:
    uri = (j.get("DefaultArguments") or {}).get("--RUTA_CONFIG_EXTRACCION")
    if uri and uri not in configs:
        try:
            configs[uri] = leer_json(uri)
        except Exception as exc:
            configs[uri] = None
            p("--", uri, "no se pudo leer:", type(exc).__name__)
for uri, cfg in configs.items():
    if not cfg:
        continue
    p("--", uri)
    p("   version_contrato:", cfg.get("version_contrato"), "| ventanas:", cfg.get("ventanas"),
      "| estrategia_llaves:", cfg.get("estrategia_llaves"), "| lectura_completa:", cfg.get("lectura_completa"))
    conexion = {k: v for k, v in (cfg.get("conexion") or {}).items() if not CLAVE_SENSIBLE.search(k)}
    p("   conexion:", conexion)
    p("   dependencia_emisiones:", cfg.get("dependencia_emisiones"))
    p("   salida:", cfg.get("salida"))
    for fase, f in (cfg.get("fases") or {}).items():
        p("   fase", fase, f)
    for fuente, f in (cfg.get("fuentes") or {}).items():
        p(f"   fuente {fuente:<32} tabla={f.get('tabla')} ventana_columna={f.get('ventana_columna')} "
          f"columnas={len(f.get('columnas') or [])} full_scan_partitions={f.get('full_scan_partitions')}")
    p("   claves de primer nivel:", sorted(cfg.keys()))
    p("   JSON completo:")
    for linea in json.dumps(cfg, ensure_ascii=False, indent=1, default=str).splitlines():
        p("   |", linea)

titulo("8. Archivos de control por fase (ultimos " + str(LOTES_CON_CONTROL) + " lotes)")
lotes_recientes = [lote for (_, lote), _ in lotes][:LOTES_CON_CONTROL]
p(f"{'lote':<16} {'fase':<22} {'v':>2} {'dataset':<32} {'filas':>12} {'metodo':<34} {'llaves':>10} {'grupos':>6}  escrito")
controles_leidos = set()
for nombre, r, a in corridas:
    if a.get("LOTE_CARGUE_ID") not in lotes_recientes or r["JobRunState"] != "SUCCEEDED" or not a.get("FASE"):
        continue
    cfg = configs.get(a.get("RUTA_CONFIG_EXTRACCION"))
    plantilla = ((cfg or {}).get("salida") or {}).get("control_fase")
    if not plantilla:
        p(a.get("LOTE_CARGUE_ID"), a.get("FASE"), "sin plantilla control_fase")
        continue
    datos = dict(a)
    datos["JOB_NAME"] = nombre
    uri = render(plantilla, datos)
    if uri in controles_leidos:
        continue
    controles_leidos.add(uri)
    try:
        control = leer_json(uri)
    except Exception as exc:
        p(a.get("LOTE_CARGUE_ID"), a.get("FASE"), "control no leido", uri, type(exc).__name__)
        continue
    for dataset, d in (control.get("datasets") or {}).items():
        p(f"{str(a.get('LOTE_CARGUE_ID')):<16} {str(a.get('FASE')):<22} {str(a.get('VENTANA_ID')):>2} {dataset:<32} "
          f"{str(d.get('filas')):>12} {str(d.get('metodo_extraccion', '-')):<34} {str(d.get('llaves', '-')):>10} "
          f"{str(d.get('grupos', '-')):>6}  {str(control.get('fecha_utc'))[:19]}")

titulo("9. Dependencia de Emisiones (READY y tablas em_*)")
vistas = set()
for nombre, r, a in corridas:
    cfg = configs.get(a.get("RUTA_CONFIG_EXTRACCION"))
    dep = (cfg or {}).get("dependencia_emisiones") or {}
    if not dep.get("ruta_base"):
        continue
    base = render(dep["ruta_base"], a)
    if base in vistas:
        continue
    vistas.add(base)
    p("--", base, "| periodo", a.get("PERIODO_NEGOCIO"))
    try:
        ready_uri = render(render(dep.get("ready", ""), {"RUTA_BASE": base}), a)
        p("   READY", ready_uri, leer_json(ready_uri))
    except Exception as exc:
        p("   READY no leido:", type(exc).__name__)
    for em in EM_DATASETS:
        b, k = separar_s3(f"{base.rstrip('/')}/{em}/")
        objetos, tamano, fechas, subcarpetas = 0, 0, [], set()
        try:
            for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=b, Prefix=k):
                for o in pagina.get("Contents", []):
                    objetos += 1
                    tamano += o["Size"]
                    fechas.append(o["LastModified"])
                    resto = o["Key"][len(k):].split("/")
                    if len(resto) > 1:
                        subcarpetas.add(resto[0])
        except Exception as exc:
            p(f"   {em:<11} no se pudo listar:", type(exc).__name__)
            continue
        rango = f"{str(min(fechas))[:19]} .. {str(max(fechas))[:19]}" if fechas else "-"
        p(f"   {em:<11} objetos {objetos:>6} | {tamano / 1048576:>9.1f} MB | escritos {rango} | subcarpetas {sorted(subcarpetas)[:5]}")

titulo("10. Validacion tecnica: contrato que espera")
for j in jobs:
    uris = {(j.get("DefaultArguments") or {}).get("--RUTA_CONFIG_VALIDACION")}
    uris |= {a.get("RUTA_CONFIG_VALIDACION") for nombre, r, a in corridas if nombre == j["Name"]}
    for uri in sorted(u for u in uris if u):
        p("--", j["Name"], uri)
        try:
            cfg = leer_json(uri)
        except Exception as exc:
            p("   no se pudo leer:", type(exc).__name__)
            continue
        ruta = (cfg.get("parametros_extraccion") or {}).get("ruta")
        p("   parametros_extraccion.ruta:", ruta)
        try:
            pe = leer_json(ruta)
            p("   claves:", sorted(pe.keys()))
            p("   estado_extraccion:", pe.get("estado_extraccion"), "| lote:", pe.get("lote_cargue_id"),
              "| datasets_extraidos:", len(pe.get("datasets_extraidos") or []), "| estado_validacion:", pe.get("estado_validacion"))
        except Exception as exc:
            p("   archivo no leido:", type(exc).__name__)
EOF
echo "Listo: $OUT"
