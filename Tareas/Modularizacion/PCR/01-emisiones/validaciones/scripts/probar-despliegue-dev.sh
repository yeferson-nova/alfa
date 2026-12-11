#!/usr/bin/env bash
# Prueba en DEV de la version modular del proceso de extraccion de Emisiones.
#   bash probar-despliegue-dev.sh                          -> verificar (solo lectura)
#   bash probar-despliegue-dev.sh subir-paquete modulos.zip -> sube el paquete de prueba (no cambia el job)
#   bash probar-despliegue-dev.sh ejecutar [PLAN] [ID]     -> verificar, respaldar, configurar con el PLAN y lanzar el job
#   bash probar-despliegue-dev.sh seguir <JobRunId> [JobRunId de referencia] -> estado, eventos, respaldo y comparacion
#
# PLAN es un nombre o un archivo .json. Sin PLAN se usa linea-base. Cambios solo en el JSON de esta ejecucion (cnf-mallas no se toca):
#   linea-base        la configuracion tal como la deja la configuradora
#   concurrencia      + casos en paralelo, CASCADA_POR_FASE en paralelo, tope de 9 sesiones (CONCURRENCIA_PRUEBA)
#   sombra            + filtro_spark en SOMBRA (filtro_spark_bloques.py y tamanos-oracle-acsele.json en la carpeta)
#   diagnostico       sombra + concurrencia + medir_lectura (equivalencia; el tiempo total no sirve de medida)
#   lectura-paralela  concurrencia + medir_lectura + lectura_paralela de lectura-paralela-prueba.json
#   tiempo            concurrencia + lectura_paralela, sin sombra ni medir_lectura (ejecucion limpia de tiempo)
#   mi-plan.json      {"sombra": bool, "concurrencia": true | {...}, "medir_lectura": bool,
#                      "lectura_paralela": "archivo.json" | {"caso": {"tabla_relativa": {bloque}}},
#                      "filtro_spark": "archivo.json" | {"caso": {"tabla_relativa": {bloque filtro_spark}}},
#                      "configuracion_base": "pruebas-modular/<fecha>",  (sin configuradora: toma los
#                      config-original-<caso>.json de ese respaldo y les pone lote e id nuevos, como la configuradora)
#                      "paquete_prueba": true}  (usa el modulos.zip subido con subir-paquete aunque el job ya tenga
#                      --extra-py-files; sin ese zip no se lanza nada)
# Los modos viejos siguen: ejecutar-sombra, ejecutar-concurrencia, ejecutar-diagnostico, ejecutar-lectura-paralela [ID].
# Antes de escribir se valida todo (archivos, casos, tablas, bloques) y despues la configuracion de prueba con el
# codigo del job (el mismo modulos.zip de la ejecucion); si algo falla no se escribe ni se lanza nada.
# Salida: probar-despliegue-dev-<modo>-<fecha>.txt -> guardarla en ../salidas/
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
MODO="${1:-verificar}"
SUFIJO=""
if [ "$MODO" = "ejecutar" ] && [ -n "$2" ]; then SUFIJO="-$(basename "${2%.json}")"; fi
OUT="probar-despliegue-dev-${MODO}${SUFIJO}-$(date +%Y%m%d-%H%M%S).txt"
python3 - "$@" 2>&1 <<'EOF' | sed -E 's/(^|[^0-9])[0-9]{12}([^0-9]|$)/\1************\2/g' | tee "$OUT"
import copy, hashlib, io, json, os, sys, zipfile
from datetime import datetime, timezone
import boto3

JOB = "niif-dev-extraccion-estandar-emisiones"
CONFIGURADORA = "niif-dev-configuration-general"
MAQUINA = "niif-dev-emisiones"
MARCA_MODULAR = "emissions_extraction.config.composition"
MODULO_CLAVE = "emissions_extraction/config/composition.py"
GRUPO_SALIDA = "/aws-glue/jobs/output"
GRUPO_ERROR = "/aws-glue/jobs/error"
CARPETA_PRUEBAS = "pruebas-modular"
CARPETA_PAQUETE_MANUAL = "pruebas-manuales"
NOMBRE_PAQUETE = "modulos.zip"
EVENTOS_CLAVE = ("EJECUCION_ID_RESUELTO", "EMISIONES_INICIO", "CASO_EXTRACCION_OK",
                 "EMISIONES_EXTRACCION_OK", "ADVERTENCIA_NUCLEO_COMUN_SQL_DIFERENTE", "CONCURRENCIA_APLICADA",
                 "ADVERTENCIA_METRICAS_NO_PUBLICADAS")
ESTADOS_ACTIVOS = ("STARTING", "RUNNING", "STOPPING", "WAITING")
ESTADOS_FALLIDOS = ("FAILED", "ERROR", "TIMEOUT", "STOPPED")
ARCHIVO_LECTURA_PARALELA = "lectura-paralela-prueba.json"
MODULO_SOMBRA = "filtro_spark_bloques.py"
MARCA_RUTA_PARTICIONADA = "lote_cargue_id="
MAX_VERSIONES_RESPALDO = 20
TOLERANCIA_TABLA_VIVA = 0.0001
TABLAS_COMPARADAS = 25
# Casos en paralelo y 3 tablas a la vez tambien en las fases CASCADA_POR_FASE. Tope de 9 sesiones: el pico de la
# version anterior (3 tablas de PCR Vida, 2 de ellas con 4 particiones). Una tabla con 4 particiones toma 4 sesiones.
CONCURRENCIA_PRUEBA = {
    "casos_en_paralelo": True,
    "nucleo_en_paralelo": True,
    "modos_paralelos": ["PARALELO", "PARALLEL", "CASCADA_POR_FASE"],
    "max_concurrencia_jdbc": 3,
    "max_sesiones_oracle": 9,
}
PLANES = {
    "linea-base": {},
    "concurrencia": {"concurrencia": True},
    "sombra": {"sombra": True},
    "diagnostico": {"sombra": True, "concurrencia": True, "medir_lectura": True},
    "lectura-paralela": {"concurrencia": True, "medir_lectura": True, "lectura_paralela": ARCHIVO_LECTURA_PARALELA},
    "tiempo": {"concurrencia": True, "lectura_paralela": ARCHIVO_LECTURA_PARALELA},
}
MODOS_VIEJOS = {"ejecutar-sombra": "sombra", "ejecutar-concurrencia": "concurrencia",
                "ejecutar-diagnostico": "diagnostico", "ejecutar-lectura-paralela": "lectura-paralela"}
CLAVES_PLAN = ("sombra", "concurrencia", "medir_lectura", "lectura_paralela", "filtro_spark", "configuracion_base",
               "paquete_prueba")
PREFIJO_CONFIG_ORIGINAL = "config-original-"
ORDEN_CASOS = ("pcr_vida", "generales", "satelites")
CAMPOS_BASE = ("nombre_caso", "periodo_negocio", "lote_cargue_id", "id_ejecucion", "archivo_activo_uri")
CLAVES_RANGO = ("columna_particion", "limite_inferior", "limite_superior")
MIN_PARTICIONES = 2
CLAVES_FILTRO = ("modo", "consulta_lectura", "cruces", "distinct", "max_filas")
MODOS_FILTRO = ("SOMBRA", "ACTIVO", "APAGADO")
ARCHIVO_CODIGO_JOB = "codigo-job.zip"

args = sys.argv[1:]
modo = args[0] if args else "verificar"
glue, s3 = boto3.client("glue"), boto3.client("s3")
sfn, lam, logs = boto3.client("stepfunctions"), boto3.client("lambda"), boto3.client("logs")


def partir(uri):
    sin = uri.replace("s3://", "", 1)
    return sin.split("/", 1)[0], sin.split("/", 1)[1]


def leer_s3(uri):
    b, k = partir(uri)
    return s3.get_object(Bucket=b, Key=k)["Body"].read()


def sha(data):
    return hashlib.sha256(data).hexdigest()[:12]


def veredicto(ok, texto):
    print(("PASS " if ok else "FAIL ") + texto)
    return ok


def guardar(carpeta, nombre, contenido):
    with open(os.path.join(carpeta, nombre), "w", encoding="utf-8") as f:
        json.dump(contenido, f, ensure_ascii=False, indent=1)


def uri_paquete_manual(script):
    return script.rsplit("/", 1)[0] + f"/{CARPETA_PAQUETE_MANUAL}/{NOMBRE_PAQUETE}"


def revisar_zip(uri, data):
    z = zipfile.ZipFile(io.BytesIO(data))
    tiene = MODULO_CLAVE in z.namelist()
    print("  ", uri, "->", "contiene el paquete" if tiene else "no contiene el paquete", "| sha256:", sha(data))
    if tiene:
        for n in sorted(n for n in z.namelist() if n.endswith(".py")):
            print("     ", n, sha(z.read(n)))
    return tiene


def subir_paquete():
    if len(args) < 2 or not os.path.isfile(args[1]):
        print("Uso: bash probar-despliegue-dev.sh subir-paquete modulos.zip (el zip en la carpeta actual)")
        return
    data = open(args[1], "rb").read()
    print("== Paquete local", args[1])
    if not revisar_zip(args[1], data):
        print("FAIL el zip no trae", MODULO_CLAVE, "en la raiz; no se sube.")
        return
    script = glue.get_job(JobName=JOB)["Job"]["Command"]["ScriptLocation"]
    destino = uri_paquete_manual(script)
    b, k = partir(destino)
    try:
        s3.put_object(Bucket=b, Key=k, Body=data)
    except Exception as exc:
        print("FAIL no se pudo subir:", type(exc).__name__, str(exc)[:200])
        return
    veredicto(sha(leer_s3(destino)) == sha(data), f"paquete de prueba en {destino}")
    print("La definicion del job no se toca. Siguiente: bash probar-despliegue-dev.sh ejecutar")


def verificar(forzar_paquete=False):
    print("== 1. Definicion del job", JOB)
    job = glue.get_job(JobName=JOB)["Job"]
    da = job.get("DefaultArguments", {})
    script = job["Command"]["ScriptLocation"]
    print("glue:", job.get("GlueVersion"), "| worker:", job.get("WorkerType"), "x", job.get("NumberOfWorkers"),
          "| timeout:", job.get("Timeout"), "| concurrencia:", job.get("ExecutionProperty", {}).get("MaxConcurrentRuns"))
    print("script:", script)
    print("--extra-py-files:", da.get("--extra-py-files", "(no tiene)"))
    print("--additional-python-modules:", da.get("--additional-python-modules", "(no tiene)"))

    print("\n== 2. Script desplegado")
    b, k = partir(script)
    meta = s3.head_object(Bucket=b, Key=k)
    cuerpo = leer_s3(script)
    modular = MARCA_MODULAR.encode() in cuerpo
    print("modificado:", meta["LastModified"].isoformat(), "| bytes:", len(cuerpo), "| sha256:", sha(cuerpo))
    print("version:", "MODULAR (script delgado)" if modular else "ANTERIOR (script unico)")

    print("\n== 3. Paquete emissions_extraction en S3")
    prefijo = k.rsplit("/", 1)[0] + "/"
    claves = []
    for p in s3.get_paginator("list_objects_v2").paginate(Bucket=b, Prefix=prefijo):
        claves += [o["Key"] for o in p.get("Contents", [])]
    sueltos = sorted(x for x in claves if "/emissions_extraction/" in x and x.endswith(".py"))
    zips = [x for x in claves if x.endswith((".zip", ".whl"))]
    print("objetos bajo el prefijo:", len(claves), "| .py del paquete sueltos:", len(sueltos), "| zip/whl:", zips or "(ninguno)")
    for x in sueltos:
        print("  ", x[len(prefijo):], sha(s3.get_object(Bucket=b, Key=x)["Body"].read()))

    print("\n== 4. El job puede importar el paquete (--extra-py-files)")
    importable = False
    paquete_codigo = None
    for uri in [u.strip() for u in da.get("--extra-py-files", "").split(",") if u.strip()]:
        try:
            if revisar_zip(uri, leer_s3(uri)):
                importable, paquete_codigo = True, paquete_codigo or uri
        except Exception as exc:
            print("  ", uri, "-> no se pudo leer:", type(exc).__name__)
    paquete_ejecucion = None
    if not importable or forzar_paquete:
        manual = uri_paquete_manual(script)
        print("  paquete de prueba (solo para la ejecucion):")
        try:
            if revisar_zip(manual, leer_s3(manual)):
                paquete_ejecucion = paquete_codigo = manual
        except Exception as exc:
            print("  ", manual, "-> no existe o no se pudo leer:", type(exc).__name__)

    print("\n== 5. Ejecuciones del job desde el despliegue")
    runs = glue.get_job_runs(JobName=JOB, MaxResults=10)["JobRuns"]
    en_curso = [r for r in runs if r["JobRunState"] in ESTADOS_ACTIVOS]
    for r in runs:
        if r["StartedOn"] >= meta["LastModified"]:
            print(r["Id"], r["JobRunState"], r["StartedOn"].isoformat(), f"{r.get('ExecutionTime', 0)/60:.0f} min",
                  (r.get("ErrorMessage") or "")[:300])
    print("en curso:", len(en_curso))

    print("\n== 6. Step Function", MAQUINA)
    sm = next((m for p in sfn.get_paginator("list_state_machines").paginate() for m in p["stateMachines"]
               if m["name"] == MAQUINA), None)
    corriendo = sfn.list_executions(stateMachineArn=sm["stateMachineArn"], statusFilter="RUNNING")["executions"] if sm else []
    print("existe:", bool(sm), "| ejecuciones en curso:", len(corriendo))

    print("\n== Veredicto")
    a = veredicto(modular, "el script desplegado es la version modular")
    c = veredicto((importable and not forzar_paquete) or bool(paquete_ejecucion),
                  "el paquete llega al job por --extra-py-files" + (" (paquete de prueba en la ejecucion)" if paquete_ejecucion else ""))
    d = veredicto(not en_curso and not corriendo, "no hay ejecuciones en curso del job ni de la Step Function")
    if modular and not importable:
        print("ALERTA: la definicion del job no tiene el paquete; la malla fallara al arrancar "
              "(ModuleNotFoundError: emissions_extraction) hasta que DevOps lo agregue a la IaC.")
    return a and c and d, runs, paquete_ejecucion, paquete_codigo


def rutas_actuales(runs):
    for r in runs:
        valor = r.get("Arguments", {}).get("--RUTAS_CONFIG_EXTRACCION")
        if valor:
            return json.loads(valor)
    return []


def escrito_por_extraccion(parametros):
    rutas = [d.get("ruta_dataset_destino") or "" for d in parametros.get("datasets_extraidos", [])]
    return bool(rutas) and not any(MARCA_RUTA_PARTICIONADA in r for r in rutas)


def parametros_de_extraccion(ruta_param):
    b, k = partir(ruta_param)
    try:
        versiones = [v for v in s3.list_object_versions(Bucket=b, Prefix=k).get("Versions", []) if v["Key"] == k]
    except Exception:
        versiones = []
    for v in sorted(versiones, key=lambda v: v["LastModified"], reverse=True)[:MAX_VERSIONES_RESPALDO]:
        datos = json.loads(s3.get_object(Bucket=b, Key=k, VersionId=v["VersionId"])["Body"].read())
        if escrito_por_extraccion(datos):
            return datos, "version de la extraccion del " + v["LastModified"].strftime("%Y-%m-%d %H:%M")
    return json.loads(leer_s3(ruta_param)), "archivo vivo (no hay version escrita por la extraccion)"


def respaldar(rutas, carpeta):
    respaldo = {}
    for uri in rutas:
        cfg = json.loads(leer_s3(uri))
        caso = cfg.get("nombre_caso") or uri.rstrip("/").split("/")[-2]
        ruta_param = cfg.get("rutas", {}).get("ruta_parametros_extraccion")
        param, origen = parametros_de_extraccion(ruta_param) if ruta_param else ({}, "sin ruta de parametros")
        respaldo[caso] = {"configuracion": cfg, "ruta_parametros": ruta_param, "parametros": param, "origen": origen}
        print("respaldo", caso, "| lote anterior:", param.get("lote_cargue_id"), "| datasets:",
              len(param.get("datasets_extraidos", [])), "|", origen)
    guardar(carpeta, "antes.json", respaldo)
    return respaldo


def tablas_de_config(cfg):
    for fase in cfg.get("nucleo_comun", {}).get("fases", []):
        yield from fase.get("tablas", [])
    for ciclo in cfg.get("ciclos", []):
        for segmento in ciclo.get("segmentos", []):
            yield from segmento.get("tablas", [])


def aplicar_lectura_paralela(cfg, bloques):
    aplicadas = []
    for tabla in tablas_de_config(cfg):
        bloque = bloques.get(tabla.get("tabla_relativa"))
        if bloque is not None:
            tabla["lectura_paralela"] = dict(bloque)
            aplicadas.append(tabla["tabla_relativa"])
    return aplicadas


def errores_bloque(nombre, bloque):
    if not isinstance(bloque, dict) or not isinstance(bloque.get("habilitada"), bool):
        return [f"{nombre}: el bloque necesita 'habilitada' true o false"]
    if not bloque["habilitada"]:
        return []
    errores = [f"{nombre}: falta '{k}'" for k in CLAVES_RANGO if bloque.get(k) in (None, "")]
    try:
        if int(bloque.get("numero_particiones", 0)) < MIN_PARTICIONES:
            errores.append(f"{nombre}: numero_particiones debe ser {MIN_PARTICIONES} o mas")
        if not errores and int(bloque["limite_inferior"]) >= int(bloque["limite_superior"]):
            errores.append(f"{nombre}: limite_inferior debe ser menor que limite_superior")
    except (TypeError, ValueError):
        errores.append(f"{nombre}: numero_particiones y limites deben ser enteros")
    return errores


def errores_filtro(nombre, bloque):
    if not isinstance(bloque, dict):
        return [f"{nombre}: el bloque filtro_spark debe ser un objeto"]
    errores = [f"{nombre}: clave desconocida '{k}' en filtro_spark (validas: {', '.join(CLAVES_FILTRO)})"
               for k in bloque if k not in CLAVES_FILTRO]
    modo = str(bloque.get("modo", "")).strip().upper()
    if modo not in MODOS_FILTRO:
        errores.append(f"{nombre}: modo debe ser uno de {', '.join(MODOS_FILTRO)}")
    if modo == "APAGADO":
        return errores
    if not isinstance(bloque.get("consulta_lectura"), str) or not bloque["consulta_lectura"].strip():
        errores.append(f"{nombre}: falta consulta_lectura")
    cruces = bloque.get("cruces")
    if not isinstance(cruces, list) or not cruces:
        errores.append(f"{nombre}: cruces debe ser una lista con al menos un cruce")
        cruces = []
    for cruce in cruces:
        mapeo = cruce.get("mapeo") if isinstance(cruce, dict) else None
        if not isinstance(cruce, dict) or not str(cruce.get("origen", "")).strip():
            errores.append(f"{nombre}: cada cruce necesita origen")
        elif not isinstance(mapeo, list) or not mapeo or not all(
                isinstance(m, dict) and str(m.get("origen", "")).strip() and str(m.get("destino", "")).strip() for m in mapeo):
            errores.append(f"{nombre}: el cruce con {cruce.get('origen')} necesita mapeo con origen y destino")
    if "distinct" in bloque and not isinstance(bloque["distinct"], bool):
        errores.append(f"{nombre}: distinct debe ser true o false")
    if "max_filas" in bloque and (isinstance(bloque["max_filas"], bool) or not isinstance(bloque["max_filas"], int)
                                   or bloque["max_filas"] < 1):
        errores.append(f"{nombre}: max_filas debe ser un entero positivo")
    return errores


def leer_json_local(nombre, errores):
    if not os.path.isfile(nombre):
        errores.append(f"falta {nombre} en la carpeta actual")
        return None
    try:
        with open(nombre, encoding="utf-8") as f:
            return json.load(f)
    except ValueError as exc:
        errores.append(f"{nombre} no es un JSON valido: {exc}")
        return None


def cargar_base(carpeta, errores):
    if not os.path.isdir(carpeta):
        errores.append(f"configuracion_base: no existe la carpeta {carpeta}")
        return None
    base = {}
    for archivo in sorted(os.listdir(carpeta)):
        if not (archivo.startswith(PREFIJO_CONFIG_ORIGINAL) and archivo.endswith(".json")):
            continue
        cfg = leer_json_local(os.path.join(carpeta, archivo), errores)
        if not isinstance(cfg, dict):
            continue
        faltan = [k for k in CAMPOS_BASE if cfg.get(k) in (None, "")]
        if faltan:
            errores.append(f"configuracion_base: {archivo} no trae {faltan}")
            continue
        base[cfg["nombre_caso"]] = cfg
    if not base:
        errores.append(f"configuracion_base: {carpeta} no tiene archivos {PREFIJO_CONFIG_ORIGINAL}<caso>.json")
    elif len({c["periodo_negocio"] for c in base.values()}) != 1:
        errores.append("configuracion_base: los casos tienen periodos distintos")
    return base


def configs_desde_base(base):
    ahora = datetime.now(timezone.utc)
    periodo = next(iter(base.values()))["periodo_negocio"]
    lote = int(ahora.strftime("%Y%m%d%H%M%S"))
    id_ejecucion = f"EMISIONES-{periodo}-{ahora.strftime('%Y%m%dT%H%M%SZ')}"
    configs = {}
    for caso in [c for c in ORDEN_CASOS if c in base] + [c for c in base if c not in ORDEN_CASOS]:
        cfg = copy.deepcopy(base[caso])
        cfg["lote_cargue_id"], cfg["id_ejecucion"] = lote, id_ejecucion
        configs[cfg["archivo_activo_uri"]] = cfg
    return configs, {"rutasConfigExtraccion": list(configs), "periodoNegocio": periodo,
                     "loteCargueId": lote, "idEjecucion": id_ejecucion}


def cargar_plan(nombre):
    errores = []
    crudo = dict(PLANES[nombre]) if nombre in PLANES else leer_json_local(nombre, errores)
    if crudo is None:
        return None, errores
    if not isinstance(crudo, dict):
        return None, [f"{nombre}: el plan debe ser un objeto JSON"]
    errores += [f"{nombre}: clave desconocida '{k}' (validas: {', '.join(CLAVES_PLAN)})" for k in crudo if k not in CLAVES_PLAN]
    plan = {"nombre": nombre, "sombra": bool(crudo.get("sombra")), "medir_lectura": bool(crudo.get("medir_lectura")),
            "concurrencia": None, "lectura_paralela": None, "filtro_spark": None, "configuracion_base": None,
            "paquete_prueba": bool(crudo.get("paquete_prueba"))}
    base = crudo.get("configuracion_base")
    if base not in (None, False, ""):
        if not isinstance(base, str):
            errores.append(f"{nombre}: 'configuracion_base' debe ser la carpeta de un respaldo (pruebas-modular/<fecha>)")
        else:
            plan["_base"] = cargar_base(base, errores)
            plan["configuracion_base"] = base
    concurrencia = crudo.get("concurrencia")
    if concurrencia is True:
        plan["concurrencia"] = dict(CONCURRENCIA_PRUEBA)
    elif isinstance(concurrencia, dict):
        plan["concurrencia"] = dict(concurrencia)
    elif concurrencia not in (None, False):
        errores.append(f"{nombre}: 'concurrencia' debe ser true, false o un objeto")
    lectura = crudo.get("lectura_paralela")
    if isinstance(lectura, str):
        lectura = leer_json_local(lectura, errores)
    if lectura not in (None, False):
        if not isinstance(lectura, dict) or not all(isinstance(v, dict) for v in lectura.values()):
            errores.append("lectura_paralela debe ser {caso: {tabla_relativa: bloque}}")
        else:
            for caso, tablas in lectura.items():
                for tabla, bloque in tablas.items():
                    errores += errores_bloque(f"{caso}/{tabla}", bloque)
            plan["lectura_paralela"] = lectura
    filtros = crudo.get("filtro_spark")
    if isinstance(filtros, str):
        filtros = leer_json_local(filtros, errores)
    if filtros not in (None, False):
        if not isinstance(filtros, dict) or not filtros or not all(isinstance(v, dict) and v for v in filtros.values()):
            errores.append("filtro_spark debe ser {caso: {tabla_relativa: bloque}}")
        else:
            for caso, tablas in filtros.items():
                for tabla, bloque in tablas.items():
                    errores += errores_filtro(f"{caso}/{tabla}", bloque)
            plan["filtro_spark"] = filtros
    if plan["sombra"]:
        for archivo in (MODULO_SOMBRA,):
            if not os.path.isfile(archivo):
                errores.append(f"la sombra necesita {archivo} en la carpeta actual")
        if not errores:
            sys.path.insert(0, os.getcwd())
            import filtro_spark_bloques as fsb
            plan["_fsb"] = fsb
            if not os.path.isfile(fsb.TAMANOS):
                errores.append(f"la sombra necesita {fsb.TAMANOS} en la carpeta actual")
            else:
                plan["_tamanos"] = fsb.cargar_tamanos(os.path.join(os.getcwd(), fsb.TAMANOS))
    return plan, errores


def control_del_plan(plan):
    control = dict(plan["concurrencia"] or {})
    if plan["medir_lectura"]:
        control["medir_lectura"] = True
    return control


def resumen_plan(plan):
    lectura = plan["lectura_paralela"] or {}
    activas = sum(1 for t in lectura.values() for b in t.values() if b.get("habilitada"))
    apagadas = sum(1 for t in lectura.values() for b in t.values() if not b.get("habilitada"))
    filtros = [f"{caso}/{tabla} {str(b.get('modo')).upper()}"
               for caso, tablas in (plan["filtro_spark"] or {}).items() for tabla, b in tablas.items()]
    return (f"plan {plan['nombre']} | sombra {'si' if plan['sombra'] else 'no'} | medir_lectura "
            f"{'si' if plan['medir_lectura'] else 'no'} | concurrencia "
            f"{json.dumps(plan['concurrencia'], ensure_ascii=False) if plan['concurrencia'] else 'la de la configuracion'}"
            f" | lectura_paralela: {activas} tablas con particiones, {apagadas} apagadas"
            f" | filtro_spark propio: {', '.join(filtros) if filtros else 'ninguno'}"
            f" | paquete: {'el de prueba (subir-paquete)' if plan['paquete_prueba'] else 'el del job'}"
            f" | configuracion: {('base ' + plan['configuracion_base'] + ' (SIN configuradora)') if plan['configuracion_base'] else 'la de la configuradora'}")


def aplicar_filtro_spark(cfg, bloques):
    aplicadas, pisadas = [], []
    for tabla in tablas_de_config(cfg):
        bloque = bloques.get(tabla.get("tabla_relativa"))
        if bloque is not None:
            if tabla.get("filtro_spark"):
                pisadas.append(tabla["tabla_relativa"])
            tabla["filtro_spark"] = copy.deepcopy(bloque)
            aplicadas.append(tabla["tabla_relativa"])
    return aplicadas, pisadas


def cargar_codigo_job(uri, carpeta):
    destino = os.path.abspath(os.path.join(carpeta, ARCHIVO_CODIGO_JOB))
    with open(destino, "wb") as f:
        f.write(leer_s3(uri))
    sys.path.insert(0, destino)
    from emissions_extraction.domain import configuration, execution, period, spark_filter, sql_compiler
    return configuration, execution, period, spark_filter, sql_compiler


def validar_con_codigo(nuevas, uri_paquete, carpeta):
    if not uri_paquete:
        return ["no hay paquete del job para validar la configuracion de prueba"]
    try:
        configuration, execution, period, spark_filter, sql_compiler = cargar_codigo_job(uri_paquete, carpeta)
    except Exception as exc:
        return [f"no se pudo cargar el codigo del job de {uri_paquete}: {type(exc).__name__} {exc}"]
    errores, normalizadas = [], []
    for uri, cfg in nuevas.items():
        caso = cfg.get("nombre_caso")
        try:
            normal = configuration.normalize_config(copy.deepcopy(cfg), uri)
            configuration.validate_config(normal)
            normalizadas.append(normal)
        except Exception as exc:
            errores.append(f"{caso}: el job rechazaria la configuracion: {exc}")
            continue
        inicio, fin = period.month_window(normal["periodo_negocio"])
        for tabla in tablas_de_config(normal):
            spec = spark_filter.filter_spec(tabla)
            if spec is None:
                continue
            pendientes = sql_compiler.unresolved_markers(sql_compiler.render_sql(spec.read_sql, normal, inicio, fin))
            if pendientes:
                errores.append(f"{caso}/{tabla.get('tabla_relativa')}: consulta_lectura con marcadores que el job no "
                               f"reemplaza: {pendientes}")
    if not errores:
        try:
            configuration.validate_unique_cases(normalizadas)
            execution.validate_execution(normalizadas)
        except Exception as exc:
            errores.append(f"el job rechazaria el conjunto de casos: {exc}")
    return errores


def preparar(configs, plan):
    nuevas, detalle, errores = {}, {}, []
    por_caso = {cfg.get("nombre_caso"): uri for uri, cfg in configs.items()}
    for clave in ("lectura_paralela", "filtro_spark"):
        for caso in (plan[clave] or {}):
            if caso not in por_caso:
                errores.append(f"el caso {caso} de {clave} no esta activo (activos: {sorted(por_caso)})")
    control = control_del_plan(plan)
    for uri, original in configs.items():
        caso = original.get("nombre_caso")
        cfg = copy.deepcopy(original)
        info = {}
        if plan["sombra"]:
            bloques, reporte = plan["_fsb"].generar(cfg, plan["_tamanos"])
            cfg, en_sombra = plan["_fsb"].aplicar(cfg, bloques)
            info["sombra"] = {"tablas": en_sombra, "contextos": list(bloques["contextos_spark"]), "bloques": bloques, "reporte": reporte}
        bloques_lectura = (plan["lectura_paralela"] or {}).get(caso)
        if bloques_lectura:
            aplicadas = aplicar_lectura_paralela(cfg, bloques_lectura)
            errores += [f"{caso}/{t}: la tabla no esta en la configuracion del caso" for t in bloques_lectura if t not in aplicadas]
            info["lectura_paralela"] = {t: bloques_lectura[t] for t in aplicadas}
        bloques_filtro = (plan["filtro_spark"] or {}).get(caso)
        if bloques_filtro:
            aplicadas, pisadas = aplicar_filtro_spark(cfg, bloques_filtro)
            errores += [f"{caso}/{t}: la tabla no esta en la configuracion del caso" for t in bloques_filtro if t not in aplicadas]
            errores += [f"{caso}/{t}: ya tiene filtro_spark (de la configuracion o de la sombra); quitar uno de los dos"
                        for t in pisadas]
            info["filtro_spark"] = {t: bloques_filtro[t] for t in aplicadas}
        if control:
            cfg.setdefault("control_extraccion", {}).update(control)
            info["control_extraccion"] = control
        nuevas[uri], detalle[caso] = cfg, info
    return nuevas, detalle, errores


def plan_y_id():
    resto = args[1:]
    if modo in MODOS_VIEJOS:
        return MODOS_VIEJOS[modo], (resto[0] if resto else None)
    if resto and (resto[0] in PLANES or resto[0].endswith(".json")):
        return resto[0], (resto[1] if len(resto) > 1 else None)
    return "linea-base", (resto[0] if resto else None)


def ejecutar():
    nombre_plan, id_ejecucion = plan_y_id()
    print("== 0. Plan de la ejecucion")
    plan, errores = cargar_plan(nombre_plan)
    for e in errores:
        print("   ", e)
    if errores:
        print("FAIL el plan tiene errores; no se lanza nada.")
        return
    print("  ", resumen_plan(plan))
    print()
    listo, runs, paquete_ejecucion, paquete_codigo = verificar(plan["paquete_prueba"])
    if not listo:
        print("\nNo se lanza nada: el veredicto tiene FAIL.")
        return
    marca = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    carpeta = os.path.join(CARPETA_PRUEBAS, marca)
    os.makedirs(carpeta, exist_ok=True)
    print("\n== 7. Respaldo de la configuracion y del runtime anteriores ->", carpeta)
    respaldar(rutas_actuales(runs), carpeta)

    if plan["configuracion_base"]:
        print("\n== 8. Configuracion base SIN configuradora:", plan["configuracion_base"])
        configs, res = configs_desde_base(plan["_base"])
        rutas = res["rutasConfigExtraccion"]
        for uri, cfg in configs.items():
            print(f"   {cfg['nombre_caso']}: {uri} | tablas {sum(1 for _ in tablas_de_config(cfg))} | "
                  f"lote base {plan['_base'][cfg['nombre_caso']]['lote_cargue_id']} -> {cfg['lote_cargue_id']}")
        print("periodo:", res["periodoNegocio"], "| lote nuevo:", res["loteCargueId"],
              "| id nuevo:", res["idEjecucion"], "| casos:", len(rutas))
    else:
        print("\n== 8. Configuradora (como el paso 1 de la Step Function, sin ejecutar la malla)")
        resp = lam.invoke(FunctionName=CONFIGURADORA, Payload=json.dumps({"codigoMalla": "EMISIONES"}).encode())
        cuerpo = json.loads(resp["Payload"].read())
        if resp.get("FunctionError"):
            print("FAIL la configuradora respondio con error:", json.dumps(cuerpo)[:500])
            return
        res = cuerpo["resultado"]
        rutas = res["rutasConfigExtraccion"]
        print("periodo:", res.get("periodoNegocio"), "| lote:", res.get("loteCargueId"),
              "| id configuradora:", res.get("idEjecucion"), "| casos:", len(rutas))
        configs = {uri: json.loads(leer_s3(uri)) for uri in rutas}

    print("\n== 8b. Ajustes del plan en el JSON de esta ejecucion (cnf-mallas no se toca)")
    nuevas, detalle, errores = preparar(configs, plan)
    for e in errores:
        print("   ", e)
    if errores:
        print("FAIL el plan no encaja con la configuracion de la configuradora; no se escribe ni se lanza nada.")
        return
    print("\n== 8c. Validacion de la configuracion de prueba con el codigo del job:", paquete_codigo)
    errores = validar_con_codigo(nuevas, paquete_codigo, carpeta)
    for e in errores:
        print("   ", e)
    if errores:
        print("FAIL el job rechazaria la configuracion de prueba; no se escribe ni se lanza nada.")
        return
    veredicto(True, f"el codigo del job acepta las {len(nuevas)} configuraciones de prueba")
    escritas = []
    for uri, cfg in nuevas.items():
        caso = cfg.get("nombre_caso", "caso")
        info = detalle[caso]
        guardar(carpeta, f"config-original-{caso}.json", configs[uri])
        if "sombra" in info:
            guardar(carpeta, f"filtro-spark-{caso}.json", {"bloques": info["sombra"]["bloques"], "reporte": info["sombra"]["reporte"]})
            print(f"   {caso}: {info['sombra']['tablas']} tablas en SOMBRA | contextos: {info['sombra']['contextos']}")
        for tabla, bloque in (info.get("lectura_paralela") or {}).items():
            print(f"   {caso}/{tabla}: lectura_paralela {json.dumps(bloque, ensure_ascii=False)}")
        if "lectura_paralela" in info:
            guardar(carpeta, f"lectura-paralela-{caso}.json", info["lectura_paralela"])
        for tabla, bloque in (info.get("filtro_spark") or {}).items():
            print(f"   {caso}/{tabla}: filtro_spark {str(bloque.get('modo')).upper()} | cruces "
                  f"{[(x.get('origen'), [(m.get('origen'), m.get('destino')) for m in x.get('mapeo', [])]) for x in bloque.get('cruces', [])]}")
        if "filtro_spark" in info:
            guardar(carpeta, f"filtro-spark-plan-{caso}.json", info["filtro_spark"])
        if "control_extraccion" in info:
            print(f"   {caso}: control_extraccion con {sorted(info['control_extraccion'])}")
        if cfg == configs[uri] and not plan["configuracion_base"]:
            print(f"   {caso}: sin cambios")
            continue
        guardar(carpeta, f"config-prueba-{caso}.json", cfg)
        cuerpo_cfg = json.dumps(cfg, ensure_ascii=False).encode("utf-8")
        b, k = partir(uri)
        s3.put_object(Bucket=b, Key=k, Body=cuerpo_cfg)
        escritas.append((caso, uri, sha(cuerpo_cfg)))
    guardar(carpeta, "plan.json", {k: v for k, v in plan.items() if not k.startswith("_")})
    if escritas:
        ok = all([veredicto(sha(leer_s3(uri)) == huella, f"{caso}: el JSON en S3 es el de la prueba")
                  for caso, uri, huella in escritas])
        if not ok:
            print("No se lanza nada: S3 no quedo con la configuracion de la prueba.")
            return

    print("\n== 9. Lanzar el job")
    argumentos = {"--RUTAS_CONFIG_EXTRACCION": json.dumps(rutas)}
    if id_ejecucion:
        argumentos["--EJECUCION_ID"] = id_ejecucion
    if paquete_ejecucion:
        argumentos["--extra-py-files"] = paquete_ejecucion
        print("paquete solo para esta ejecucion:", paquete_ejecucion)
    run_id = glue.start_job_run(JobName=JOB, Arguments=argumentos)["JobRunId"]
    estado = {"job_run_id": run_id, "plan": plan["nombre"], "paquete_ejecucion": paquete_ejecucion,
              "lote": res.get("loteCargueId"), "periodo": res.get("periodoNegocio"),
              "id_configuradora": res.get("idEjecucion"), "id_enviado": argumentos.get("--EJECUCION_ID"),
              "rutas": rutas, "carpeta": carpeta}
    guardar(carpeta, "estado.json", estado)
    print("JobRunId:", run_id)
    print("Seguimiento: bash probar-despliegue-dev.sh seguir", run_id)


def eventos(run_id):
    vistos = []
    for secuencia in (f"eventos/EMISIONES/{JOB}/{run_id}", run_id):
        vistos.extend(eventos_de_secuencia(secuencia))
    return vistos


def eventos_de_secuencia(secuencia):
    vistos = []
    token = None
    while True:
        kw = {"logGroupName": GRUPO_SALIDA, "logStreamNames": [secuencia], "filterPattern": '"evento"'}
        if token:
            kw["nextToken"] = token
        try:
            page = logs.filter_log_events(**kw)
        except logs.exceptions.ResourceNotFoundException:
            return vistos
        for e in page.get("events", []):
            for linea in e["message"].splitlines():
                inicio = linea.find("{")
                if inicio < 0:
                    continue
                try:
                    vistos.append(json.loads(linea[inicio:]))
                except ValueError:
                    pass
        token = page.get("nextToken")
        if not token:
            return vistos


def minutos_por_paso(ev):
    return {f"{e.get('paso')}/{e.get('caso')}": round(e["duracion_ms"] / 60000, 1) for e in ev
            if e.get("evento") in ("PASO_FIN", "COMPONENTE_FIN") and e.get("paso") in ("extraer_nucleo", "extraer_caso", "extraccion_emisiones")
            and isinstance(e.get("duracion_ms"), (int, float))}


def fin_de_tablas(ev):
    return [e for e in ev if e.get("evento") == "PASO_FIN" and e.get("paso") == "extraer_tabla"]


def carpeta_de_ejecucion(run_id):
    if not os.path.isdir(CARPETA_PRUEBAS):
        return None
    for d in sorted(os.listdir(CARPETA_PRUEBAS)):
        ruta = os.path.join(CARPETA_PRUEBAS, d, "estado.json")
        if os.path.exists(ruta) and json.load(open(ruta, encoding="utf-8"))["job_run_id"] == run_id:
            return os.path.dirname(ruta)
    return None


def minutos(ms):
    return "-" if ms is None else f"{ms / 60000:.1f}"


def comparar_con_referencia(ev, ref_id):
    print("\n== 2d. Comparacion por tabla con la ejecucion de referencia", ref_id)
    try:
        ref = glue.get_job_run(JobName=JOB, RunId=ref_id)["JobRun"]
    except Exception as exc:
        print("   no se pudo leer la ejecucion de referencia:", type(exc).__name__)
        return
    ev_ref = eventos(ref_id)
    print(f"   referencia: {ref['JobRunState']} | minutos {ref.get('ExecutionTime', 0) / 60:.1f} | DPU-seg {ref.get('DPUSeconds')}")
    print("   minutos por paso ahora:     ", minutos_por_paso(ev))
    print("   minutos por paso referencia:", minutos_por_paso(ev_ref))
    antes = {(e.get("caso"), e.get("tabla_relativa")): e for e in fin_de_tablas(ev_ref)}
    ahora = sorted(fin_de_tablas(ev), key=lambda e: e.get("duracion_ms") or 0, reverse=True)[:TABLAS_COMPARADAS]
    for e in ahora:
        r = antes.get((e.get("caso"), e.get("tabla_relativa"))) or {}
        print(f"   {e.get('caso')}/{e.get('tabla_relativa')}: ahora {minutos(e.get('duracion_ms'))} min"
              f" (lectura {minutos(e.get('duracion_lectura_ms'))}) | referencia {minutos(r.get('duracion_ms'))} min"
              f" (lectura {minutos(r.get('duracion_lectura_ms'))}) | filas {r.get('filas_salida')} -> {e.get('filas_salida')}")


def comparar_con_respaldo(carpeta):
    print("\n== 3. Comparacion con la ejecucion anterior (respaldo)")
    antes = json.load(open(os.path.join(carpeta, "antes.json"), encoding="utf-8"))
    todo_ok = True
    for caso, previo in antes.items():
        nuevo = json.loads(leer_s3(previo["ruta_parametros"]))
        a = {d.get("tabla_relativa"): d for d in previo["parametros"].get("datasets_extraidos", [])}
        n = {d.get("tabla_relativa"): d for d in nuevo.get("datasets_extraidos", [])}
        faltan = sorted(set(a) ^ set(n))
        distintas, vivas = [], []
        for t in sorted(set(a) & set(n)):
            x, y = a[t].get("total_registros"), n[t].get("total_registros")
            if x == y:
                continue
            relativa = abs((y or 0) - (x or 0)) / max(x or 0, 1)
            (vivas if isinstance(x, int) and isinstance(y, int) and relativa <= TOLERANCIA_TABLA_VIVA else distintas).append((t, x, y))
        destinos = [t for t in sorted(set(a) & set(n)) if a[t].get("ruta_dataset_destino") != n[t].get("ruta_dataset_destino")]
        print(f"-- {caso}: estado={nuevo.get('estado_extraccion')} lote={nuevo.get('lote_cargue_id')} id={nuevo.get('id_ejecucion')}")
        print(f"   respaldo: lote {previo['parametros'].get('lote_cargue_id')} | {previo.get('origen', 'archivo vivo')}")
        print(f"   tablas antes={len(a)} ahora={len(n)} | solo en una={len(faltan)} | filas distintas={len(distintas)}"
              f" | diferencia de tabla viva={len(vivas)} | ruta Silver distinta={len(destinos)} (informativo)")
        for t in faltan:
            print(f"   solo en {'antes' if t in a else 'ahora'}: {t}")
        for t, x, y in distintas[:20]:
            print(f"   filas  {t}: {x} -> {y}")
        for t, x, y in vivas:
            print(f"   AVISO  {t}: {x} -> {y} (menos de {TOLERANCIA_TABLA_VIVA:.2%}: datos nuevos en la Oracle)")
        for t in destinos[:5]:
            print(f"   silver {t}: {a[t].get('ruta_dataset_destino')} -> {n[t].get('ruta_dataset_destino')}")
        todo_ok = veredicto(not faltan and not distintas,
                            f"{caso}: mismas tablas y filas que la ejecucion anterior"
                            + (f" ({len(vivas)} con aviso de tabla viva)" if vivas else "")) and todo_ok
    return todo_ok


def seguir():
    if len(args) < 2:
        print("Uso: bash probar-despliegue-dev.sh seguir <JobRunId> [JobRunId de referencia]")
        return
    run_id = args[1]
    r = glue.get_job_run(JobName=JOB, RunId=run_id)["JobRun"]
    carpeta = carpeta_de_ejecucion(run_id)
    print("== 1. Ejecucion", run_id)
    print("estado:", r["JobRunState"], "| inicio:", r["StartedOn"].isoformat(),
          "| minutos:", f"{r.get('ExecutionTime', 0)/60:.1f}", "| DPU-seg:", r.get("DPUSeconds"))
    print("argumentos:", {k: v for k, v in r.get("Arguments", {}).items() if k in ("--EJECUCION_ID",)} or "(sin --EJECUCION_ID)")
    if carpeta and os.path.exists(os.path.join(carpeta, "plan.json")):
        print("plan:", resumen_plan(json.load(open(os.path.join(carpeta, "plan.json"), encoding="utf-8"))))
    if r.get("ErrorMessage"):
        print("error:", r["ErrorMessage"][:800])

    print("\n== 2. Eventos del log")
    ev = eventos(run_id)
    for e in ev:
        if e.get("evento") in EVENTOS_CLAVE:
            resumen = {k: v for k, v in e.items() if k not in ("datasets_extraidos", "runtimes")}
            print(json.dumps(resumen, ensure_ascii=False)[:600])
    por_estado = {}
    for t in (e for e in ev if e.get("evento") == "TABLA_FIN"):
        clave = (t.get("caso"), t.get("estado"))
        por_estado[clave] = por_estado.get(clave, 0) + 1
    print("TABLA_FIN por caso y estado:", {f"{a}/{b}": n for (a, b), n in sorted(por_estado.items(), key=str)})
    fin_tabla = fin_de_tablas(ev)
    por_resultado = {}
    for e in fin_tabla:
        clave = (e.get("caso"), e.get("resultado"))
        por_resultado[clave] = por_resultado.get(clave, 0) + 1
    print("Tablas por caso y resultado (PASO_FIN):", {f"{a}/{b}": n for (a, b), n in sorted(por_resultado.items(), key=str)})
    pasos = minutos_por_paso(ev)
    if pasos:
        print("Minutos por paso:", pasos)
    lentas = sorted(fin_tabla, key=lambda e: e.get("duracion_ms") or 0, reverse=True)[:10]
    if lentas:
        print("Tablas mas lentas:", [f"{e.get('caso')}/{e.get('tabla_relativa')} {round((e.get('duracion_ms') or 0) / 60000, 1)} min" for e in lentas])
    medidas = [e for e in fin_tabla if isinstance(e.get("duracion_lectura_ms"), (int, float))]
    if medidas:
        lectura = sum(e["duracion_lectura_ms"] for e in medidas) / 60000
        escritura = sum(e.get("duracion_escritura_ms") or 0 for e in medidas) / 60000
        print(f"\n== 2c. Lectura y escritura (medir_lectura): {len(medidas)} tablas | lectura {lectura:.1f} min | escritura {escritura:.1f} min")
        for e in sorted(medidas, key=lambda e: e["duracion_lectura_ms"], reverse=True)[:15]:
            print(f"   {e.get('caso')}/{e.get('tabla_relativa')}: lectura {e['duracion_lectura_ms'] / 60000:.1f} min"
                  f" | escritura {(e.get('duracion_escritura_ms') or 0) / 60000:.1f} min | filas {e.get('filas_salida')}")
    contextos = [e for e in ev if e.get("evento") in ("CONTEXTO_SPARK_CARGADO", "ADVERTENCIA_CONTEXTO_SPARK_EXCEDIDO")]
    pasos_ctx = {(e.get("caso"), e.get("contexto")): e.get("duracion_ms") for e in ev
                 if e.get("evento") == "PASO_FIN" and e.get("paso") == "cargar_contexto"}
    iguales = [e for e in ev if e.get("evento") == "EQUIVALENCIA_FILTRO_SPARK"]
    distintas = [e for e in ev if e.get("evento") == "ADVERTENCIA_EQUIVALENCIA_FILTRO_SPARK"]
    respaldos = [e for e in ev if e.get("evento") == "ADVERTENCIA_FILTRO_SPARK_RESPALDO"]
    fallidas = [e for e in ev if e.get("evento") == "ADVERTENCIA_FILTRO_SPARK_SOMBRA_FALLIDA"]
    errores_tabla = [e for e in ev if e.get("evento") == "ERROR_CLASIFICADO"]
    if contextos or iguales or distintas or respaldos or fallidas:
        print("\n== 2b. Filtro en Spark (modo SOMBRA)")
        for e in contextos:
            ms = pasos_ctx.get((e.get("caso"), e.get("contexto")))
            print(f"   contexto {e.get('caso')}/{e.get('contexto')}: {e.get('filas')} filas"
                  f"{'' if ms is None else f' en {ms/60000:.1f} min'}{' EXCEDIDO' if 'EXCEDIDO' in e['evento'] else ''}")
        print(f"   tablas equivalentes: {len(iguales)} | distintas: {len(distintas)} | respaldo a la SQL: {len(respaldos)}"
              f" | sombra fallida: {len(fallidas)}")
        for e in fallidas:
            print(f"   SOMBRA FALLIDA {e.get('caso')}/{e.get('tabla_relativa')}: {e.get('error_tipo')} {e.get('error_detalle')}")
        for e in distintas:
            print(f"   DISTINTA {e.get('caso')}/{e.get('tabla_relativa')}: sql={e.get('filas_sql')} spark={e.get('filas_spark')}"
                  f" solo_sql={e.get('solo_sql')} solo_spark={e.get('solo_spark')}")
        for e in respaldos:
            print(f"   RESPALDO {e.get('caso')}/{e.get('tabla_relativa')}: {e.get('motivo')}")
        veredicto(bool(iguales) and not distintas and not respaldos and not fallidas,
                  "todas las tablas en SOMBRA dan las mismas filas que la SQL")
    for e in errores_tabla:
        print(f"   ERROR {e.get('paso')} {e.get('caso')}/{e.get('tabla_relativa')}: {e.get('error_codigo')} "
              f"{e.get('error_tipo')} {e.get('error_detalle')}")
    if len(args) > 2:
        comparar_con_referencia(ev, args[2])

    if r["JobRunState"] in ESTADOS_FALLIDOS:
        print("\n== 3. Errores del driver")
        try:
            page = logs.filter_log_events(logGroupName=GRUPO_ERROR, logStreamNames=[run_id],
                                          filterPattern='?Error ?Exception ?Traceback', limit=30)
            for e in page.get("events", []):
                print(" ", e["message"].strip()[:300])
        except logs.exceptions.ResourceNotFoundException:
            print("sin log de errores")
        return
    if r["JobRunState"] != "SUCCEEDED" or not carpeta:
        print("\nLa comparacion con el respaldo se hace cuando la ejecucion termina en SUCCEEDED y existe su respaldo.")
        return
    comparar_con_respaldo(carpeta)


ACCIONES = {"verificar": lambda: verificar(), "subir-paquete": subir_paquete, "ejecutar": ejecutar, "seguir": seguir}
ACCIONES.update({viejo: ejecutar for viejo in MODOS_VIEJOS})
ACCIONES.get(modo, lambda: print("modo no valido:", modo, "| validos:", ", ".join(ACCIONES)))()
EOF
echo "Salida: $OUT"
