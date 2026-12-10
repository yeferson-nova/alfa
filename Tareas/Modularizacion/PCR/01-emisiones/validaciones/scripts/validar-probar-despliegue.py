#!/usr/bin/env python3
# Valida probar-despliegue-dev.sh sin AWS: corre su Python contra un AWS simulado y revisa cada plan y el seguimiento.
#   python validar-probar-despliegue.py --src SRC                -> configuraciones sinteticas
#   python validar-probar-despliegue.py --src SRC --configs DIR  -> ademas, los planes contra los JSON reales
#   SRC: carpeta src/ del job (con emissions_extraction/); el modulos.zip simulado se arma con ese codigo.
#   DIR: carpeta con pcr_vida/, generales/ y satelites/ (config_extraccion_<caso>.json).
import base64, io, json, os, shutil, subprocess, sys, tempfile, zipfile

AQUI = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(AQUI, "probar-despliegue-dev.sh")
LECTURA = os.path.join(AQUI, "lectura-paralela-prueba.json")
SOMBRA = os.path.join(AQUI, "filtro_spark_bloques.py")
BUCKET_ASSETS = "assets-dev"
BUCKET_CFG = "cfg-dev"
SCRIPT_URI = f"s3://{BUCKET_ASSETS}/glue/pcr/script.py"
PAQUETE_KEY = "glue/pcr/pruebas-manuales/modulos.zip"
CASOS = ("pcr_vida", "generales", "satelites")
SQL_SOMBRA = ("SELECT T.* FROM {SCHEMA}.TABLAX T WHERE EXISTS (SELECT 1 FROM (SELECT C.ID OPERATIONPK FROM "
              "{SCHEMA}.CONTEXTOPERATION C) U WHERE T.OPERATIONPK = U.OPERATIONPK)")

FAKE_BOTO3 = r'''
import atexit, base64, json, os
from datetime import datetime
_RUTA = os.environ["FAKE_AWS"]
st = json.load(open(_RUTA, encoding="utf-8"))
atexit.register(lambda: json.dump(st, open(_RUTA, "w", encoding="utf-8"), ensure_ascii=False))


def _dt(s):
    return datetime.fromisoformat(s)


class _Body:
    def __init__(self, data):
        self._d = data

    def read(self):
        return self._d


class _Pag:
    def __init__(self, fn):
        self.fn = fn

    def paginate(self, **kw):
        yield self.fn(**kw)


class _Base:
    def get_paginator(self, nombre):
        return _Pag(getattr(self, nombre))


class _S3(_Base):
    def _v(self, b, k):
        return st["s3"].get(f"{b}/{k}", [])

    def get_object(self, Bucket, Key, VersionId=None):
        vs = self._v(Bucket, Key)
        if not vs:
            raise KeyError(f"NoSuchKey {Bucket}/{Key}")
        v = next(x for x in vs if x["id"] == VersionId) if VersionId else vs[-1]
        return {"Body": _Body(base64.b64decode(v["b64"]))}

    def head_object(self, Bucket, Key):
        return {"LastModified": _dt(self._v(Bucket, Key)[-1]["fecha"])}

    def put_object(self, Bucket, Key, Body, **kw):
        vs = st["s3"].setdefault(f"{Bucket}/{Key}", [])
        vs.append({"id": f"v{len(vs) + 1}", "fecha": st["ahora"], "b64": base64.b64encode(Body).decode()})
        st["escrituras"].append(f"{Bucket}/{Key}")

    def list_object_versions(self, Bucket, Prefix):
        return {"Versions": [{"Key": Prefix, "VersionId": v["id"], "LastModified": _dt(v["fecha"])}
                             for v in reversed(self._v(Bucket, Prefix))]}

    def list_objects_v2(self, Bucket, Prefix):
        return {"Contents": [{"Key": k.split("/", 1)[1]} for k in st["s3"] if k.startswith(f"{Bucket}/{Prefix}")]}


def _run(r):
    r = dict(r)
    r["StartedOn"] = _dt(r["StartedOn"])
    return r


class _Glue(_Base):
    def get_job(self, JobName):
        return {"Job": st["glue"]["job"]}

    def get_job_runs(self, JobName, MaxResults=10):
        return {"JobRuns": [_run(r) for r in st["glue"]["runs"]]}

    def get_job_run(self, JobName, RunId):
        return {"JobRun": _run(next(r for r in st["glue"]["runs"] if r["Id"] == RunId))}

    def start_job_run(self, JobName, Arguments):
        rid = f"jr_prueba{len(st['lanzadas']) + 1}"
        st["lanzadas"].append({"Id": rid, "Arguments": Arguments})
        return {"JobRunId": rid}


class _Lambda(_Base):
    def invoke(self, FunctionName, Payload):
        st["invocaciones"] += 1
        if st.get("configuradora_falla"):
            return {"FunctionError": "Unhandled", "Payload": _Body(json.dumps(
                {"errorMessage": "generales: fases invalidas [4, 5, 6, 7, 8, 9, 10]", "errorType": "ValueError"}).encode())}
        s3 = _S3()
        for uri, cfg in st["configuradora"].items():
            b, k = uri.replace("s3://", "").split("/", 1)
            s3.put_object(Bucket=b, Key=k, Body=json.dumps(cfg).encode())
        return {"Payload": _Body(json.dumps({"resultado": {"rutasConfigExtraccion": list(st["configuradora"]),
                                                           "periodoNegocio": "202606", "loteCargueId": 20261128000000,
                                                           "idEjecucion": "EMISIONES-PRUEBA"}}).encode())}


class _NoExiste(Exception):
    pass


class _Logs(_Base):
    class exceptions:
        ResourceNotFoundException = _NoExiste

    def filter_log_events(self, logGroupName, logStreamNames, **kw):
        if logStreamNames[0] not in st["logs"]:
            raise _NoExiste()
        return {"events": [{"message": json.dumps(e)} for e in st["logs"][logStreamNames[0]]]}


class _Sfn(_Base):
    def list_state_machines(self, **kw):
        return {"stateMachines": [{"name": "niif-dev-emisiones", "stateMachineArn": "arn:sm"}]}

    def list_executions(self, stateMachineArn, statusFilter):
        return {"executions": st["sfn_corriendo"]}


def client(nombre, **kw):
    return {"s3": _S3, "glue": _Glue, "lambda": _Lambda, "logs": _Logs, "stepfunctions": _Sfn}[nombre]()
'''


def b64(data):
    return base64.b64encode(data if isinstance(data, bytes) else json.dumps(data).encode()).decode()


def tabla(relativa, nombre, lectura=None, sql="SELECT 1 FROM DUAL", fase=4):
    return {"tabla": nombre, "tabla_relativa": relativa, "consulta_sql": sql, "fase": fase,
            "lectura_paralela": lectura or {"habilitada": False, "numero_particiones": "1"}}


IDENTIDAD_CONFIGURADORA = {"periodo_negocio": "202606", "lote_cargue_id": 20261128000000, "id_ejecucion": "EMISIONES-PRUEBA"}


def base_caso(caso, carpeta, ciclos):
    return {"nombre_caso": caso, **IDENTIDAD_CONFIGURADORA,
            "archivo_activo_uri": f"s3://{BUCKET_CFG}/{caso}/config_extraccion_{caso}.json",
            "fuente": {"connection_name": "conexion-oracle", "schema": "ACSELE_ALFA"},
            "rutas": {"ruta_parametros_extraccion": f"s3://{BUCKET_ASSETS}/{carpeta}/parametros_extraccion.json",
                      "s3_bronze_base": f"s3://bronce/{carpeta}/", "s3_bronze_comun": "s3://bronce/comun/"},
            "nucleo_comun": {"fases": [{"fase": 1, "tablas": [tabla("acsele_alfa/prepolicy", "PREPOLICY", fase=1),
                                                             tabla("acsele_alfa/eventdco", "EVENTDCO", fase=1)]}]},
            "ciclos": [{"segmentos": [{"tablas": ciclos}]}]}


def configs_sinteticas():
    rango_malo = {"habilitada": True, "columna_particion": "OPERATIONPK", "limite_inferior": "0",
                  "limite_superior": "70000000000", "numero_particiones": "4"}
    pcr = base_caso("pcr_vida", "pcr-vida", [
        tabla("acsele_alfa/insuranceobjectdco", "INSURANCEOBJECTDCO", fase=5),
        tabla("acsele_alfa/oavdeudores", "OAVDEUDORES", fase=6),
        tabla("acsele_alfa/thirdpartymovementpolicy", "THIRDPARTYMOVEMENTPOLICY", fase=9),
        tabla("acsele_alfa/urvdeudores", "URVDEUDORES"),
        tabla("acsele_alfa/stpo_policyparticipationdco", "STPO_POLICYPARTICIPATIONDCO", rango_malo, fase=7),
        tabla("acsele_alfa/prethirdparty", "PRETHIRDPARTY", rango_malo, fase=7),
        tabla("acsele_alfa/tablax", "TABLAX", sql=SQL_SOMBRA)])
    pcr["control_extraccion"] = {"contar_registros": True}
    gen = base_caso("generales", "generales", [tabla("stpo_policyparticipationdco", "STPO_POLICYPARTICIPATIONDCO"),
                                               tabla("tablax", "TABLAX", sql=SQL_SOMBRA)])
    sat = base_caso("satelites", "satelites", [tabla("preagreement", "PREAGREEMENT")])
    return {"pcr_vida": pcr, "generales": gen, "satelites": sat}


def configs_reales(carpeta):
    return {caso: json.load(open(os.path.join(carpeta, caso, f"config_extraccion_{caso}.json"), encoding="utf-8")) for caso in CASOS}


def parametros(caso, lote, filas, particionada=False):
    ruta = "s3://silver/x/" + (f"periodo_negocio=202606/lote_cargue_id={lote}/caso_uso={caso}/data/" if particionada else "")
    return {"lote_cargue_id": lote, "estado_extraccion": "SUCCESS", "id_ejecucion": f"ID-{lote}",
            "datasets_extraidos": [{"tabla_relativa": t, "total_registros": n, "ruta_dataset_destino": ruta + t + "/"} for t, n in filas.items()]}


FILAS = {"pcr_vida": {"acsele_alfa/stps_relationagreementpolicy": 18579125, "acsele_alfa/prepolicy": 3928567},
         "generales": {"stpo_policyparticipationdco": 17272245},
         "satelites": {"preagreement": 154, "property": 212290}}


PAQUETE = {}


def paquete_del_job(src):
    zip_mem = io.BytesIO()
    with zipfile.ZipFile(zip_mem, "w") as z:
        raiz = os.path.join(src, "emissions_extraction")
        for carpeta, _, archivos in os.walk(raiz):
            for nombre in archivos:
                if nombre.endswith(".py"):
                    ruta = os.path.join(carpeta, nombre)
                    z.write(ruta, os.path.relpath(ruta, src).replace(os.sep, "/"))
    return zip_mem.getvalue()


def estado_inicial(configs):
    zip_mem = io.BytesIO(PAQUETE["zip"])
    uris = {caso: f"s3://{BUCKET_CFG}/{caso}/config_extraccion_{caso}.json" for caso in configs}
    s3 = {f"{BUCKET_ASSETS}/glue/pcr/script.py": [{"id": "v1", "fecha": "2026-11-27T18:49:00+00:00",
                                                    "b64": b64(b"from emissions_extraction.config.composition import x")}],
          f"{BUCKET_ASSETS}/{PAQUETE_KEY}": [{"id": "v1", "fecha": "2026-11-27T18:50:00+00:00", "b64": b64(zip_mem.getvalue())}]}
    for caso, cfg in configs.items():
        s3[uris[caso].replace("s3://", "")] = [{"id": "v1", "fecha": "2026-11-27T18:57:00+00:00", "b64": b64(cfg)}]
        clave = cfg["rutas"]["ruta_parametros_extraccion"].replace("s3://", "")
        s3[clave] = [{"id": "v1", "fecha": "2026-11-27T22:17:00+00:00", "b64": b64(parametros(caso, 20261127185730, FILAS[caso]))}]
    externo = parametros("pcr_vida", 20261125200536, {"acsele_alfa/stps_relationagreementpolicy": 1}, particionada=True)
    s3[f"{BUCKET_ASSETS}/pcr-vida/parametros_extraccion.json"].append({"id": "v2", "fecha": "2026-11-27T23:00:00+00:00", "b64": b64(externo)})
    return {"ahora": "2026-11-28T00:00:00+00:00", "escrituras": [], "lanzadas": [], "invocaciones": 0, "sfn_corriendo": [],
            "logs": {}, "s3": s3, "configuradora": {uris[c]: configs[c] for c in configs},
            "glue": {"job": {"Command": {"ScriptLocation": SCRIPT_URI}, "DefaultArguments": {}, "GlueVersion": "4.0"},
                     "runs": [{"Id": "jr_anterior", "JobRunState": "SUCCEEDED", "StartedOn": "2026-11-27T18:57:33+00:00",
                               "ExecutionTime": 11988, "Arguments": {"--RUTAS_CONFIG_EXTRACCION": json.dumps(list(uris.values()))}}]}}


class Banco:
    def __init__(self, configs, tamanos=None):
        self.dir = tempfile.mkdtemp(prefix="probar-despliegue-")
        self.fake = os.path.join(self.dir, "_fake")
        os.makedirs(self.fake)
        open(os.path.join(self.fake, "boto3.py"), "w", encoding="utf-8").write(FAKE_BOTO3)
        texto = open(SCRIPT, encoding="utf-8").read()
        cuerpo = texto[texto.index("\n", texto.index("<<'EOF'")) + 1:]
        self.py = os.path.join(self.fake, "script_pruebas.py")
        open(self.py, "w", encoding="utf-8").write(cuerpo[:cuerpo.index("\nEOF\n") + 1])
        self.estado_ruta = os.path.join(self.fake, "estado.json")
        json.dump(estado_inicial(configs), open(self.estado_ruta, "w", encoding="utf-8"))
        for origen in (LECTURA, SOMBRA):
            shutil.copy(origen, self.dir)
        json.dump(tamanos or {"TABLAX": 100}, open(os.path.join(self.dir, "tamanos-oracle-acsele.json"), "w"))

    def estado(self):
        return json.load(open(self.estado_ruta, encoding="utf-8"))

    def cambiar(self, fn):
        st = self.estado()
        fn(st)
        json.dump(st, open(self.estado_ruta, "w", encoding="utf-8"))

    def correr(self, *argumentos):
        env = dict(os.environ, FAKE_AWS=self.estado_ruta, PYTHONPATH=self.fake, PYTHONIOENCODING="utf-8")
        p = subprocess.run([sys.executable, self.py, *argumentos], cwd=self.dir, env=env, capture_output=True, text=True, encoding="utf-8")
        return p.stdout + p.stderr

    def config(self, caso):
        st = self.estado()
        return json.loads(base64.b64decode(st["s3"][f"{BUCKET_CFG}/{caso}/config_extraccion_{caso}.json"][-1]["b64"]))

    def escribir(self, nombre, contenido):
        json.dump(contenido, open(os.path.join(self.dir, nombre), "w", encoding="utf-8"))

    def cerrar(self):
        shutil.rmtree(self.dir, ignore_errors=True)


RESULTADOS = []


def comprobar(nombre, condicion, salida=""):
    RESULTADOS.append((nombre, bool(condicion)))
    print(("PASS " if condicion else "FAIL ") + nombre)
    if not condicion and salida:
        print("   ---- salida ----\n   " + salida[-3000:].replace("\n", "\n   "))


def tablas(cfg):
    for fase in cfg.get("nucleo_comun", {}).get("fases", []):
        yield from fase.get("tablas", [])
    for ciclo in cfg.get("ciclos", []):
        for seg in ciclo.get("segmentos", []):
            yield from seg.get("tablas", [])


def por_relativa(cfg):
    return {t["tabla_relativa"]: t for t in tablas(cfg)}


def escrituras_de_prueba(st):
    return [e for e in st["escrituras"] if e.startswith(BUCKET_CFG)][len(CASOS):]


TAMANOS = {}


def lanzar(configs, *argumentos, preparar=None):
    banco = Banco(configs, TAMANOS.get(id(configs)))
    if preparar:
        preparar(banco)
    salida = banco.correr(*argumentos)
    return banco, salida, banco.estado()


def escenarios_ejecutar(configs, etiqueta):
    lectura = json.load(open(LECTURA, encoding="utf-8"))
    conc = ("casos_en_paralelo", "nucleo_en_paralelo", "modos_paralelos", "max_concurrencia_jdbc", "max_sesiones_oracle")

    b, out, st = lanzar(configs, "verificar")
    comprobar(f"{etiqueta} verificar: solo lectura y PASS", st["escrituras"] == [] and not st["lanzadas"] and out.count("PASS ") == 3, out)
    b.cerrar()

    b, out, st = lanzar(configs, "ejecutar")
    estado = json.load(open(os.path.join(b.dir, "pruebas-modular", os.listdir(os.path.join(b.dir, "pruebas-modular"))[0], "estado.json")))
    antes = json.load(open(os.path.join(os.path.dirname(os.path.join(b.dir, "pruebas-modular", os.listdir(os.path.join(b.dir, "pruebas-modular"))[0], "x")), "antes.json")))
    comprobar(f"{etiqueta} linea-base: lanza sin tocar las configuraciones",
              len(st["lanzadas"]) == 1 and escrituras_de_prueba(st) == [] and estado["plan"] == "linea-base"
              and all(b.config(c) == configs[c] for c in configs), out)
    comprobar(f"{etiqueta} linea-base: usa el paquete de prueba y no manda --EJECUCION_ID",
              st["lanzadas"][0]["Arguments"].get("--extra-py-files", "").endswith(PAQUETE_KEY)
              and "--EJECUCION_ID" not in st["lanzadas"][0]["Arguments"], out)
    comprobar(f"{etiqueta} respaldo: toma la version escrita por la extraccion, no la reescrita despues",
              antes["pcr_vida"]["parametros"]["lote_cargue_id"] == 20261127185730 and "extraccion" in antes["pcr_vida"]["origen"], out)
    b.cerrar()

    b, out, st = lanzar(configs, "ejecutar", "diagnostico")
    pcr = b.config("pcr_vida")
    todas = [b.config(c) for c in CASOS]
    comprobar(f"{etiqueta} diagnostico: sombra + concurrencia + medir_lectura, sin lectura_paralela",
              len(st["lanzadas"]) == 1 and any("filtro_spark" in t for c in todas for t in tablas(c))
              and all(c["control_extraccion"].get("medir_lectura") is True for c in todas)
              and pcr["control_extraccion"].get("medir_lectura") is True
              and all(k in pcr["control_extraccion"] for k in conc)
              and por_relativa(pcr)["acsele_alfa/prepolicy"]["lectura_paralela"] == por_relativa(configs["pcr_vida"])["acsele_alfa/prepolicy"]["lectura_paralela"], out)
    comprobar(f"{etiqueta} diagnostico: lo que queda en S3 es lo que se guardo como config-prueba",
              "FAIL" not in out and out.count("el JSON en S3 es el de la prueba") == len(CASOS), out)
    b.cerrar()

    b, out, st = lanzar(configs, "ejecutar", "lectura-paralela")
    pcr, gen, sat = b.config("pcr_vida"), b.config("generales"), b.config("satelites")
    esperadas = all(por_relativa(c)[t]["lectura_paralela"] == blq
                    for caso, c in (("pcr_vida", pcr), ("generales", gen)) for t, blq in lectura[caso].items())
    comprobar(f"{etiqueta} lectura-paralela: los bloques del archivo quedan tal cual en sus tablas", len(st["lanzadas"]) == 1 and esperadas, out)
    comprobar(f"{etiqueta} lectura-paralela: medir_lectura y concurrencia, sin sombra",
              all(c["control_extraccion"].get("medir_lectura") is True for c in (pcr, gen, sat))
              and not any("filtro_spark" in t for c in (pcr, gen, sat) for t in tablas(c)), out)
    otras = [t for t in tablas(pcr) if t["tabla_relativa"] not in lectura["pcr_vida"]]
    originales = por_relativa(configs["pcr_vida"])
    comprobar(f"{etiqueta} lectura-paralela: las demas tablas no cambian",
              all(t == originales[t["tabla_relativa"]] for t in otras), out)
    b.cerrar()

    b, out, st = lanzar(configs, "ejecutar", "tiempo", "EMI-TIEMPO")
    pcr = b.config("pcr_vida")
    comprobar(f"{etiqueta} tiempo: lectura_paralela + concurrencia, sin medir_lectura ni sombra, con --EJECUCION_ID",
              len(st["lanzadas"]) == 1 and "medir_lectura" not in pcr["control_extraccion"]
              and pcr["control_extraccion"].get("casos_en_paralelo") is True
              and por_relativa(pcr)["acsele_alfa/insuranceobjectdco"]["lectura_paralela"] == lectura["pcr_vida"]["acsele_alfa/insuranceobjectdco"]
              and not any("filtro_spark" in t for t in tablas(pcr))
              and st["lanzadas"][0]["Arguments"].get("--EJECUCION_ID") == "EMI-TIEMPO", out)
    b.cerrar()

    b, out, st = lanzar(configs, "ejecutar-diagnostico", "EMI-VIEJO")
    comprobar(f"{etiqueta} modo viejo ejecutar-diagnostico sigue igual y pasa el ID",
              len(st["lanzadas"]) == 1 and st["lanzadas"][0]["Arguments"].get("--EJECUCION_ID") == "EMI-VIEJO"
              and b.config("pcr_vida")["control_extraccion"].get("medir_lectura") is True, out)
    b.cerrar()

    b, out, st = lanzar(configs, "ejecutar-lectura-paralela")
    comprobar(f"{etiqueta} modo viejo ejecutar-lectura-paralela sigue igual",
              len(st["lanzadas"]) == 1 and por_relativa(b.config("pcr_vida"))["acsele_alfa/prepolicy"]["lectura_paralela"]["habilitada"] is True, out)
    b.cerrar()

    plan = {"sombra": True, "lectura_paralela": {"generales": lectura["generales"]}}
    b, out, st = lanzar(configs, "ejecutar", "mi-plan.json", preparar=lambda x: x.escribir("mi-plan.json", plan))
    gen = b.config("generales")
    comprobar(f"{etiqueta} plan propio: sombra y lectura_paralela juntas en el mismo caso, control sin tocar",
              len(st["lanzadas"]) == 1 and any("filtro_spark" in t for t in tablas(gen))
              and por_relativa(gen)["stpo_policyparticipationdco"]["lectura_paralela"] == lectura["generales"]["stpo_policyparticipationdco"]
              and gen.get("control_extraccion") == configs["generales"].get("control_extraccion"), out)
    b.cerrar()

    def copiar_v2(x):
        for nombre in ("plan-tiempo-v2.json", "lectura-paralela-v2.json"):
            x.escribir(nombre, json.load(open(os.path.join(AQUI, nombre), encoding="utf-8")))
    b, out, st = lanzar(configs, "ejecutar", "plan-tiempo-v2.json", preparar=copiar_v2)
    pcr, gen = por_relativa(b.config("pcr_vida")), por_relativa(b.config("generales"))
    comprobar(f"{etiqueta} plan-tiempo-v2.json: 2 tablas partidas en PCR Vida, 6 apagadas, Generales partida, sin medir_lectura",
              len(st["lanzadas"]) == 1
              and pcr["acsele_alfa/thirdpartymovementpolicy"]["lectura_paralela"]["habilitada"] is True
              and pcr["acsele_alfa/prepolicy"]["lectura_paralela"]["habilitada"] is True
              and pcr["acsele_alfa/oavdeudores"]["lectura_paralela"]["habilitada"] is False
              and gen["stpo_policyparticipationdco"]["lectura_paralela"]["habilitada"] is True
              and not b.config("pcr_vida")["control_extraccion"].get("medir_lectura"), out)
    b.cerrar()

    def copiar_final(x):
        for nombre in ("plan-final.json", "lectura-paralela-final.json"):
            x.escribir(nombre, json.load(open(os.path.join(AQUI, nombre), encoding="utf-8")))
    final = json.load(open(os.path.join(AQUI, "lectura-paralela-final.json"), encoding="utf-8"))
    b, out, st = lanzar(configs, "ejecutar", "plan-final.json", preparar=copiar_final)
    pcr, gen = b.config("pcr_vida"), b.config("generales")
    partidas = sorted(t["tabla_relativa"] for t in tablas(pcr) if t.get("lectura_paralela", {}).get("habilitada"))
    comprobar(f"{etiqueta} plan-final.json: 4 tablas partidas en PCR Vida + Generales, oavdeudores y eventdco sin partir, "
              f"sin sombra ni medir_lectura, validado por el codigo del job",
              len(st["lanzadas"]) == 1
              and partidas == sorted(t for t, blq in final["pcr_vida"].items() if blq["habilitada"])
              and por_relativa(gen)["stpo_policyparticipationdco"]["lectura_paralela"] == final["generales"]["stpo_policyparticipationdco"]
              and not any("filtro_spark" in t for c in (pcr, gen) for t in tablas(c))
              and "medir_lectura" not in pcr["control_extraccion"]
              and "el codigo del job acepta las 3 configuraciones" in out, out)
    b.cerrar()

    def preparar_base(x):
        copiar_final(x)
        os.makedirs(os.path.join(x.dir, "respaldo-base"))
        for caso, cfg in configs.items():
            x.escribir(os.path.join("respaldo-base", f"config-original-{caso}.json"), cfg)
        x.escribir("plan-base.json", {"concurrencia": True, "lectura_paralela": "lectura-paralela-final.json",
                                      "configuracion_base": "respaldo-base"})
        x.cambiar(lambda st: st.update(configuradora_falla=True))
    b, out, st = lanzar(configs, "ejecutar", "plan-base.json", preparar=preparar_base)
    nuevas = {c: b.config(c) for c in CASOS}
    lotes = {nuevas[c]["lote_cargue_id"] for c in CASOS}
    ids = {nuevas[c]["id_ejecucion"] for c in CASOS}
    lote = next(iter(lotes))
    comprobar(f"{etiqueta} configuracion_base: lanza sin invocar la configuradora, con lote e id nuevos iguales en los 3 casos",
              len(st["lanzadas"]) == 1 and st["invocaciones"] == 0 and len(lotes) == 1 and len(ids) == 1
              and lote != IDENTIDAD_CONFIGURADORA["lote_cargue_id"] and len(str(lote)) == 14
              and next(iter(ids)) == f"EMISIONES-202606-{str(lote)[:8]}T{str(lote)[8:]}Z"
              and json.loads(st["lanzadas"][0]["Arguments"]["--RUTAS_CONFIG_EXTRACCION"])
              == [configs[c]["archivo_activo_uri"] for c in CASOS], out)
    comprobar(f"{etiqueta} configuracion_base: mismas tablas y SQL que la base; solo cambian identidad y plan; validado por el job",
              all([t["tabla_relativa"] for t in tablas(nuevas[c])] == [t["tabla_relativa"] for t in tablas(configs[c])]
                  and [t.get("consulta_sql") for t in tablas(nuevas[c])] == [t.get("consulta_sql") for t in tablas(configs[c])]
                  for c in CASOS)
              and "el codigo del job acepta las 3 configuraciones" in out
              and out.count("el JSON en S3 es el de la prueba") == len(CASOS), out)
    b.cerrar()

    def copiar_sombra_oav(x):
        for nombre in ("plan-sombra-oav.json", "filtro-spark-oav.json", "lectura-paralela-v2.json"):
            x.escribir(nombre, json.load(open(os.path.join(AQUI, nombre), encoding="utf-8")))
    filtro_oav = json.load(open(os.path.join(AQUI, "filtro-spark-oav.json"), encoding="utf-8"))["pcr_vida"]["acsele_alfa/oavdeudores"]
    b, out, st = lanzar(configs, "ejecutar", "plan-sombra-oav.json", preparar=copiar_sombra_oav)
    pcr = b.config("pcr_vida")
    carpeta = os.path.join(b.dir, "pruebas-modular", os.listdir(os.path.join(b.dir, "pruebas-modular"))[0])
    comprobar(f"{etiqueta} plan-sombra-oav.json: oavdeudores con su filtro_spark en SOMBRA y nada mas con filtro",
              len(st["lanzadas"]) == 1 and por_relativa(pcr)["acsele_alfa/oavdeudores"].get("filtro_spark") == filtro_oav
              and [t["tabla_relativa"] for t in tablas(pcr) if "filtro_spark" in t] == ["acsele_alfa/oavdeudores"]
              and os.path.isfile(os.path.join(carpeta, "filtro-spark-plan-pcr_vida.json")), out)
    comprobar(f"{etiqueta} plan-sombra-oav.json: el codigo del job valida las 3 configuraciones antes de escribir",
              "8c. Validacion" in out and "el codigo del job acepta las 3 configuraciones" in out
              and out.index("el codigo del job acepta") < out.index("el JSON en S3 es el de la prueba"), out)
    b.cerrar()


def escenarios_fallas(configs):
    lectura = json.load(open(LECTURA, encoding="utf-8"))

    def sin_efectos(st, configuradora):
        return not st["lanzadas"] and escrituras_de_prueba(st) == [] and st["invocaciones"] == configuradora

    b, out, st = lanzar(configs, "ejecutar", "otro.json", preparar=lambda x: x.escribir("otro.json", {"sombre": True}))
    comprobar("plan con clave mal escrita: FAIL antes de tocar nada", "clave desconocida 'sombre'" in out and sin_efectos(st, 0), out)
    b.cerrar()

    malo = {"lectura_paralela": {"pcr_vida": {"acsele_alfa/prepolicy": {"habilitada": True, "columna_particion": "PK",
                                                                        "limite_inferior": "9", "limite_superior": "1", "numero_particiones": "4"}}}}
    b, out, st = lanzar(configs, "ejecutar", "malo.json", preparar=lambda x: x.escribir("malo.json", malo))
    comprobar("bloque con limites invertidos: FAIL antes de tocar nada", "limite_inferior debe ser menor" in out and sin_efectos(st, 0), out)
    b.cerrar()

    malo = {"lectura_paralela": {"pcr_vida": {"acsele_alfa/prepolicy": {"habilitada": True, "columna_particion": "PK",
                                                                        "limite_inferior": "1", "limite_superior": "9", "numero_particiones": "1"}}}}
    b, out, st = lanzar(configs, "ejecutar", "malo.json", preparar=lambda x: x.escribir("malo.json", malo))
    comprobar("bloque con una sola particion: FAIL antes de tocar nada", "numero_particiones debe ser" in out and sin_efectos(st, 0), out)
    b.cerrar()

    b, out, st = lanzar(configs, "ejecutar", "lectura-paralela", preparar=lambda x: os.remove(os.path.join(x.dir, "lectura-paralela-prueba.json")))
    comprobar("falta lectura-paralela-prueba.json: FAIL antes de tocar nada", "falta lectura-paralela-prueba.json" in out and sin_efectos(st, 0), out)
    b.cerrar()

    b, out, st = lanzar(configs, "ejecutar", "sombra", preparar=lambda x: os.remove(os.path.join(x.dir, "tamanos-oracle-acsele.json")))
    comprobar("sombra sin tamanos-oracle-acsele.json: FAIL antes de tocar nada", "tamanos-oracle-acsele.json" in out and sin_efectos(st, 0), out)
    b.cerrar()

    otra = {"lectura_paralela": {"pcr_vida": {"acsele_alfa/no_existe": lectura["pcr_vida"]["acsele_alfa/prepolicy"]}}}
    b, out, st = lanzar(configs, "ejecutar", "otra.json", preparar=lambda x: x.escribir("otra.json", otra))
    comprobar("tabla que no esta en la configuracion: FAIL sin escribir ni lanzar",
              "acsele_alfa/no_existe: la tabla no esta" in out and sin_efectos(st, 1)
              and all(b.config(c) == configs[c] for c in configs), out)
    b.cerrar()

    otra = {"lectura_paralela": {"previsional": {"x": {"habilitada": False}}}}
    b, out, st = lanzar(configs, "ejecutar", "otra.json", preparar=lambda x: x.escribir("otra.json", otra))
    comprobar("caso que no esta activo: FAIL sin escribir ni lanzar", "el caso previsional" in out and sin_efectos(st, 1), out)
    b.cerrar()

    def en_curso(x):
        x.cambiar(lambda st: st["glue"]["runs"].insert(0, {"Id": "jr_vivo", "JobRunState": "RUNNING", "StartedOn": "2026-11-27T23:00:00+00:00"}))
    b, out, st = lanzar(configs, "ejecutar", "tiempo", preparar=en_curso)
    comprobar("ejecucion en curso: no lanza ni configura", "No se lanza nada" in out and sin_efectos(st, 0), out)
    b.cerrar()

    b, out, st = lanzar(configs, "ejecutar-algo")
    comprobar("modo no valido: avisa y no hace nada", "modo no valido" in out and sin_efectos(st, 0), out)
    b.cerrar()

    lectura_oav = ("SELECT T.PK FROM {SCHEMA}.OAVDEUDORES T WHERE T.PK > 0 "
                   "AND '{START}' < '{END}'")
    cruce_iod = [{"origen": "acsele_alfa/insuranceobjectdco", "mapeo": [{"origen": "DCOID", "destino": "PK"}]}]

    def plan_filtro(caso, tabla_rel, bloque, extra=None):
        return {"filtro_spark": {caso: {tabla_rel: bloque}}, **(extra or {})}

    def con_plan(plan):
        return lambda x: x.escribir("f.json", plan)

    casos_antes = [
        ("filtro_spark con modo desconocido", {"modo": "PRUEBA", "consulta_lectura": lectura_oav, "cruces": cruce_iod},
         "modo debe ser uno de"),
        ("filtro_spark sin cruces", {"modo": "SOMBRA", "consulta_lectura": lectura_oav}, "cruces debe ser una lista"),
        ("filtro_spark con mapeo incompleto", {"modo": "SOMBRA", "consulta_lectura": lectura_oav,
                                               "cruces": [{"origen": "acsele_alfa/insuranceobjectdco", "mapeo": [{"origen": "DCOID"}]}]},
         "necesita mapeo con origen y destino"),
        ("filtro_spark con clave mal escrita", {"modo": "SOMBRA", "consulta_lectura": lectura_oav, "cruces": cruce_iod, "distint": True},
         "clave desconocida 'distint'"),
    ]
    for nombre, bloque, texto in casos_antes:
        b, out, st = lanzar(configs, "ejecutar", "f.json", preparar=con_plan(plan_filtro("pcr_vida", "acsele_alfa/oavdeudores", bloque)))
        comprobar(f"{nombre}: FAIL antes de tocar nada", texto in out and sin_efectos(st, 0), out)
        b.cerrar()

    bueno = {"modo": "SOMBRA", "consulta_lectura": lectura_oav, "cruces": cruce_iod}
    casos_despues = [
        ("filtro_spark en una tabla que no esta en la configuracion",
         plan_filtro("pcr_vida", "acsele_alfa/no_existe", bueno), "acsele_alfa/no_existe: la tabla no esta"),
        ("filtro_spark que cruza con una tabla de una fase posterior: lo rechaza el codigo del job",
         plan_filtro("pcr_vida", "acsele_alfa/oavdeudores",
                     dict(bueno, cruces=[{"origen": "acsele_alfa/thirdpartymovementpolicy", "mapeo": [{"origen": "PK", "destino": "PK"}]}])),
         "no se extrae en una fase anterior"),
        ("filtro_spark con un marcador que el job no reemplaza",
         plan_filtro("pcr_vida", "acsele_alfa/oavdeudores", dict(bueno, consulta_lectura=lectura_oav + " AND {PRODUCTOS} IS NOT NULL")),
         "marcadores que el job no reemplaza"),
        ("filtro_spark en una tabla del nucleo: lo rechaza el codigo del job",
         plan_filtro("pcr_vida", "acsele_alfa/prepolicy", bueno), "no aplica a tablas del nucleo comun"),
        ("filtro_spark propio sobre una tabla que la sombra ya filtra",
         plan_filtro("pcr_vida", "acsele_alfa/tablax", bueno, {"sombra": True}), "ya tiene filtro_spark"),
    ]
    for nombre, plan, texto in casos_despues:
        b, out, st = lanzar(configs, "ejecutar", "f.json", preparar=con_plan(plan))
        comprobar(f"{nombre}: FAIL sin escribir ni lanzar", texto in out and sin_efectos(st, 1)
                  and all(b.config(c) == configs[c] for c in configs), out)
        b.cerrar()

    b, out, st = lanzar(configs, "ejecutar", "tiempo", preparar=lambda x: x.cambiar(lambda s: s.update(configuradora_falla=True)))
    comprobar("configuradora con error (como el 30 nov): FAIL sin escribir ni lanzar",
              "FAIL la configuradora respondio con error" in out and "fases invalidas" in out and sin_efectos(st, 1), out)
    b.cerrar()

    def base_con(archivos, plan_base="respaldo-base"):
        def preparar_x(x):
            os.makedirs(os.path.join(x.dir, "respaldo-base"), exist_ok=True)
            for nombre, contenido in archivos.items():
                x.escribir(os.path.join("respaldo-base", nombre), contenido)
            x.escribir("f.json", {"configuracion_base": plan_base})
        return preparar_x
    sin_uri = {k: v for k, v in configs["pcr_vida"].items() if k != "archivo_activo_uri"}
    otro_periodo = dict(configs["generales"], periodo_negocio="202607")
    for nombre, prep, texto in [
        ("configuracion_base con carpeta que no existe", base_con({}, "no-existe"), "no existe la carpeta no-existe"),
        ("configuracion_base sin archivos config-original", base_con({}), "no tiene archivos config-original-"),
        ("configuracion_base sin archivo_activo_uri", base_con({"config-original-pcr_vida.json": sin_uri}), "no trae ['archivo_activo_uri']"),
        ("configuracion_base con periodos distintos",
         base_con({"config-original-pcr_vida.json": configs["pcr_vida"], "config-original-generales.json": otro_periodo}),
         "periodos distintos"),
    ]:
        b, out, st = lanzar(configs, "ejecutar", "f.json", preparar=prep)
        comprobar(f"{nombre}: FAIL antes de tocar nada", texto in out and sin_efectos(st, 0), out)
        b.cerrar()

    def paquete_sin_codigo(x):
        zip_mem = io.BytesIO()
        with zipfile.ZipFile(zip_mem, "w") as z:
            z.writestr("emissions_extraction/config/composition.py", "x = 1\n")
        x.cambiar(lambda st: st["s3"][f"{BUCKET_ASSETS}/{PAQUETE_KEY}"].append(
            {"id": "v9", "fecha": "2026-11-28T00:00:00+00:00", "b64": b64(zip_mem.getvalue())}))
    b, out, st = lanzar(configs, "ejecutar", "tiempo", preparar=paquete_sin_codigo)
    comprobar("paquete sin el codigo de validacion: FAIL sin escribir ni lanzar",
              "no se pudo cargar el codigo del job" in out and sin_efectos(st, 1), out)
    b.cerrar()

    paquete_job = "glue/pcr/modulos.zip"

    def job_con_paquete(plan, con_zip_prueba=True):
        def preparar_x(x):
            def ajustar(st):
                st["s3"][f"{BUCKET_ASSETS}/{paquete_job}"] = [{"id": "v1", "fecha": "2026-11-27T18:49:00+00:00",
                                                               "b64": b64(PAQUETE["zip"])}]
                st["glue"]["job"]["DefaultArguments"]["--extra-py-files"] = f"s3://{BUCKET_ASSETS}/{paquete_job}"
                if not con_zip_prueba:
                    del st["s3"][f"{BUCKET_ASSETS}/{PAQUETE_KEY}"]
            x.cambiar(ajustar)
            x.escribir("f.json", plan)
        return preparar_x

    b, out, st = lanzar(configs, "ejecutar", "f.json", preparar=job_con_paquete({"paquete_prueba": True}))
    comprobar("paquete_prueba: con --extra-py-files en el job, lanza con el zip de subir-paquete",
              len(st["lanzadas"]) == 1
              and st["lanzadas"][0]["Arguments"].get("--extra-py-files", "").endswith(PAQUETE_KEY), out)
    b.cerrar()
    b, out, st = lanzar(configs, "ejecutar", "f.json", preparar=job_con_paquete({}))
    comprobar("sin paquete_prueba: con --extra-py-files en el job, no cambia el paquete",
              len(st["lanzadas"]) == 1 and "--extra-py-files" not in st["lanzadas"][0]["Arguments"], out)
    b.cerrar()
    b, out, st = lanzar(configs, "ejecutar", "f.json",
                        preparar=job_con_paquete({"paquete_prueba": True}, con_zip_prueba=False))
    comprobar("paquete_prueba sin el zip de subir-paquete: FAIL sin escribir ni lanzar", sin_efectos(st, 0), out)
    b.cerrar()


def evento_tabla(caso, t, ms, lect, filas):
    return {"evento": "PASO_FIN", "paso": "extraer_tabla", "caso": caso, "tabla_relativa": t, "resultado": "OK",
            "duracion_ms": ms, "duracion_lectura_ms": lect, "duracion_escritura_ms": 1000, "filas_salida": filas}


def escenarios_seguir(configs):
    b = Banco(configs)
    b.correr("ejecutar", "lectura-paralela")
    rid = b.estado()["lanzadas"][0]["Id"]

    def terminar(st, estado):
        st["glue"]["runs"].insert(0, {"Id": rid, "JobRunState": estado, "StartedOn": "2026-11-28T00:01:00+00:00",
                                      "ExecutionTime": 6000, "DPUSeconds": 100000.0})
        st["logs"][rid] = [evento_tabla("pcr_vida", "acsele_alfa/insuranceobjectdco", 900000, 840000, 3703183),
                           {"evento": "PASO_FIN", "paso": "extraer_caso", "caso": "pcr_vida", "duracion_ms": 5400000}]
        st["logs"]["jr_anterior"] = [evento_tabla("pcr_vida", "acsele_alfa/insuranceobjectdco", 2916000, 2892000, 3703183),
                                     {"evento": "PASO_FIN", "paso": "extraer_caso", "caso": "pcr_vida", "duracion_ms": 11952000}]

    b.cambiar(lambda st: terminar(st, "RUNNING"))
    out = b.correr("seguir", rid, "jr_anterior")
    comprobar("seguir en curso: muestra plan y comparacion con la referencia, sin comparar respaldo",
              "plan lectura-paralela" in out and "48.6 min" in out and "15.0 min" in out
              and "La comparacion con el respaldo se hace cuando" in out, out)

    def nuevos(st):
        st["glue"]["runs"][0]["JobRunState"] = "SUCCEEDED"
        filas = {c: dict(v) for c, v in FILAS.items()}
        filas["pcr_vida"]["acsele_alfa/stps_relationagreementpolicy"] += 6
        filas["generales"]["stpo_policyparticipationdco"] -= 50000
        del filas["satelites"]["property"]
        for caso in CASOS:
            clave = configs[caso]["rutas"]["ruta_parametros_extraccion"].replace("s3://", "")
            st["s3"][clave].append({"id": "v9", "fecha": st["ahora"], "b64": b64(parametros(caso, 20261128000000, filas[caso]))})
    b.cambiar(nuevos)
    out = b.correr("seguir", rid)
    comprobar("seguir: +6 filas en 18,5 M es aviso de tabla viva y PASS",
              "PASS pcr_vida: mismas tablas y filas que la ejecucion anterior (1 con aviso de tabla viva)" in out, out)
    comprobar("seguir: 50 mil filas menos es FAIL", "FAIL generales" in out and "17272245 -> 17222245" in out, out)
    comprobar("seguir: tabla que desaparece es FAIL", "FAIL satelites" in out and "solo en antes: property" in out, out)
    comprobar("seguir: respaldo contra la version de la extraccion (rutas iguales)",
              "ruta Silver distinta=0" in out and "lote 20261127185730" in out, out)
    b.cerrar()

    b = Banco(configs)
    out = b.correr("seguir")
    comprobar("seguir sin JobRunId: muestra el uso", "Uso: bash probar-despliegue-dev.sh seguir" in out, out)
    b.cerrar()


def main(argv):
    if "--src" not in argv:
        print("uso: python validar-probar-despliegue.py --src DIR_SRC_DEL_JOB [--configs DIR]")
        return 2
    PAQUETE["zip"] = paquete_del_job(argv[argv.index("--src") + 1])
    comprobar("el paquete del job armado desde --src trae el codigo de validacion",
              "emissions_extraction/domain/configuration.py" in zipfile.ZipFile(io.BytesIO(PAQUETE["zip"])).namelist())
    comprobar("bash -n del script", subprocess.run([shutil.which("bash") or "bash", "-n", SCRIPT]).returncode == 0)
    sinteticas = configs_sinteticas()
    escenarios_ejecutar(sinteticas, "[sinteticas]")
    escenarios_fallas(sinteticas)
    escenarios_seguir(sinteticas)
    if "--configs" in argv:
        reales = configs_reales(argv[argv.index("--configs") + 1])
        for caso, cfg in reales.items():
            cfg.setdefault("rutas", {})["ruta_parametros_extraccion"] = sinteticas[caso]["rutas"]["ruta_parametros_extraccion"]
            cfg.update(IDENTIDAD_CONFIGURADORA)
            cfg["archivo_activo_uri"] = f"s3://{BUCKET_CFG}/{caso}/config_extraccion_{caso}.json"
        TAMANOS[id(reales)] = json.load(open(os.path.join(AQUI, "tamanos-oracle-acsele.json"), encoding="utf-8"))
        escenarios_ejecutar(reales, "[reales]")
    malos = [n for n, ok in RESULTADOS if not ok]
    print(f"\n{len(RESULTADOS) - len(malos)} de {len(RESULTADOS)} comprobaciones en PASS")
    return 1 if malos else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
