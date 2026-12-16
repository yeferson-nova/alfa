#!/usr/bin/env bash
# Verifica en DEV, solo lectura, que todo lo de Emisiones quedo desplegado antes de ejecutar la malla.
#   bash verificar-despliegue-emisiones-dev.sh
# Revisa: jobs de Glue y sus paquetes, configuracion en S3, cnf-mallas, configuradora, Step Function,
# permiso de metricas y PROGRAMACION#EMISIONES. No escribe nada. No imprime cuentas, URL firmadas ni correos.
# Salida: verificar-despliegue-emisiones-dev-<fecha>.txt -> guardarla en ../salidas/
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
OUT="verificar-despliegue-emisiones-dev-$(date +%Y%m%d-%H%M%S).txt"
python3 - 2>&1 <<'EOF' | sed -E 's/(^|[^0-9])[0-9]{12}([^0-9]|$)/\1************\2/g' | tee "$OUT"
import io, json, re, urllib.request, zipfile
import boto3

ENV = "dev"
BUCKET = f"niif-{ENV}-assets"
TABLAS_IVA = {"OPENITEM", "OPENITEMREFERENCE", "UAADETAIL", "PROPERTY", "STCA_DOCTYPE", "STST_SYSTEMPROPERTY"}
JOBS = {
    f"niif-{ENV}-extraccion-estandar-emisiones": ("emissions_extraction", ["EJECUCION_ID_RESUELTO", "KEY_PROBE_IDLE_SECONDS", "NIIF17/Extraccion"]),
    f"niif-{ENV}-val-tecnica-emisiones": ("emissions_validation", ["EJECUCION_ID_RESUELTO", "NIIF17/ValidacionTecnica"]),
    f"niif-{ENV}-silver-vida": ("emissions_silver", ["EJECUCION_ID_RESUELTO", "NIIF17/PreparacionSilver", "def control_uri", "def intermediary_vat"]),
    f"niif-{ENV}-silver-generales": ("emissions_silver", ["EJECUCION_ID_RESUELTO", "NIIF17/PreparacionSilver", "def control_uri", "def intermediary_vat"]),
    f"niif-{ENV}-silver-satelites": ("emissions_silver", ["EJECUCION_ID_RESUELTO", "NIIF17/PreparacionSilver", "def control_uri", "def intermediary_vat"]),
}
SILVER_ESPERADO = {
    "PreparacionSilver_PCR_VIDA": f"s3://{BUCKET}/pcr-vida/config_silver_pcr_vida.json",
    "PreparacionSilver_GENERALES": f"s3://{BUCKET}/generales/config_silver_generales.json",
    "PreparacionSilver_SATELITES": f"s3://{BUCKET}/satelites/config_silver_satelites.json",
}
fallas = []
s3 = boto3.client("s3")
glue = boto3.client("glue")
iam = boto3.client("iam")


def resultado(ok, texto):
    print(("  OK     " if ok else "  FALTA  ") + texto)
    if not ok:
        fallas.append(texto)


def leer_s3(uri):
    bucket, key = uri[5:].split("/", 1)
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def textos_zip(contenido):
    with zipfile.ZipFile(io.BytesIO(contenido)) as z:
        nombres = z.namelist()
        codigo = "\n".join(z.read(n).decode("utf-8", "ignore") for n in nombres if n.endswith(".py"))
    return nombres, codigo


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


print("== 1. Jobs de Glue y paquetes")
roles = set()
for job, (paquete, marcas) in JOBS.items():
    try:
        datos = glue.get_job(JobName=job)["Job"]
    except Exception as error:
        resultado(False, f"{job}: no se pudo leer ({type(error).__name__})")
        continue
    roles.add(datos["Role"].split("/")[-1])
    script = datos["Command"]["ScriptLocation"]
    extra = datos.get("DefaultArguments", {}).get("--extra-py-files", "")
    print(f"  {job}\n    script: {script}\n    --extra-py-files: {extra or '(no tiene)'}\n    modificado: {datos.get('LastModifiedOn')}")
    try:
        resultado(paquete in leer_s3(script).decode("utf-8", "ignore"), f"{job}: el script importa {paquete}")
    except Exception as error:
        resultado(False, f"{job}: no se pudo leer el script ({type(error).__name__})")
    if not extra:
        resultado(False, f"{job}: sin --extra-py-files")
        continue
    for uri in [u.strip() for u in extra.split(",") if u.strip()]:
        try:
            cabecera = s3.head_object(Bucket=uri[5:].split("/", 1)[0], Key=uri[5:].split("/", 1)[1])
            nombres, codigo = textos_zip(leer_s3(uri))
        except Exception as error:
            resultado(False, f"{job}: no se pudo leer {uri} ({type(error).__name__})")
            continue
        print(f"    paquete {uri} | subido {cabecera['LastModified']} | {sorted({n.split('/')[0] for n in nombres if '/' in n})}")
        for marca in marcas:
            resultado(marca in codigo, f"{job}: el paquete trae '{marca}'")

print("\n== 2. Configuracion en S3")
for caso in ("pcr-vida", "generales", "satelites"):
    uri = f"s3://{BUCKET}/{caso}/config_silver_{caso.replace('-', '_')}.json"
    try:
        config = json.loads(leer_s3(uri).decode("utf-8-sig"))
        resultado(True, f"{uri} existe")
        if caso != "pcr-vida":
            resultado("iva_comision_intermediario" in config, f"{uri}: trae iva_comision_intermediario")
    except Exception as error:
        resultado(False, f"{uri} ({type(error).__name__})")
try:
    texto = leer_s3(f"s3://{BUCKET}/emisiones/emisiones.json").decode("utf-8-sig")
    resultado("%,.0f" in texto and "%,.7f" not in texto, "emisiones/emisiones.json: resumen en pesos sin decimales (%,.0f)")
    resultado(not re.search(r"COALESCE\(\s*[\w.\"]+\s*,\s*7\s*\)|\)\s*,\s*7\s*\)", texto), "emisiones/emisiones.json: sin COALESCE ni ROUND con 7")
    resultado("ProteccionFinanciera" in texto, "emisiones/emisiones.json: incluye ProteccionFinanciera (55059)")
except Exception as error:
    resultado(False, f"emisiones/emisiones.json ({type(error).__name__})")
for caso in ("generales", "satelites"):
    uri = f"s3://{BUCKET}/{caso}/config_extraccion_{caso}.json"
    try:
        revisar_fases(uri, json.loads(leer_s3(uri).decode("utf-8-sig")))
    except Exception as error:
        resultado(False, f"{uri} ({type(error).__name__})")

print("\n== 3. cnf-mallas (la configuradora publica desde aqui)")
cnf = boto3.resource("dynamodb").Table(f"niif-{ENV}-cnf-mallas")
for malla in ("GENERALES", "SATELITES"):
    item = cnf.get_item(Key={"PK": f"MALLA#{malla}", "SK": "CICLO#001"}, ConsistentRead=True).get("Item")
    if not item:
        resultado(False, f"cnf-mallas MALLA#{malla}/CICLO#001 no existe")
        continue
    revisar_fases(f"cnf-mallas MALLA#{malla}/CICLO#001", json.loads(json.dumps(item, default=str)))

print("\n== 4. Configuradora")
lam = boto3.client("lambda")
try:
    funcion = lam.get_function(FunctionName=f"niif-{ENV}-configuration-general")
    print(f"  modificada: {funcion['Configuration']['LastModified']}")
    with urllib.request.urlopen(funcion["Code"]["Location"]) as respuesta:
        _, codigo = textos_zip(respuesta.read())
    resultado("def received_execution_id" in codigo, "configuradora: usa el idEjecucion que llega en el evento")
except Exception as error:
    resultado(False, f"configuradora ({type(error).__name__})")

print("\n== 5. Step Function")
sfn = boto3.client("stepfunctions")
cuenta = boto3.client("sts").get_caller_identity()["Account"]
try:
    maquina = sfn.describe_state_machine(stateMachineArn=f"arn:aws:states:us-east-1:{cuenta}:stateMachine:niif-{ENV}-emisiones")
    estados = {}

    def recorrer(definicion):
        for nombre, estado in definicion.get("States", {}).items():
            estados[nombre] = estado
            for rama in estado.get("Branches", []):
                recorrer(rama)

    recorrer(json.loads(maquina["definition"]))
    payload = estados.get("ConfigurarEmisiones", {}).get("Parameters", {}).get("Payload", {})
    resultado(payload.get("idEjecucion.$") == "$$.Execution.Name", "ConfigurarEmisiones: Payload con idEjecucion.$ = $$.Execution.Name (pedido a DevOps)")
    for tarea, ruta in SILVER_ESPERADO.items():
        argumentos = estados.get(tarea, {}).get("Parameters", {}).get("Arguments", {})
        resultado(argumentos.get("--RUTA_CONFIG_SILVER") == ruta, f"{tarea}: --RUTA_CONFIG_SILVER = {argumentos.get('--RUTA_CONFIG_SILVER')}")
    sin_id = [n for n, e in estados.items() if "glue:startJobRun" in str(e.get("Resource")) and e.get("Parameters", {}).get("Arguments", {}).get("--EJECUCION_ID.$") != "$$.Execution.Name"]
    resultado(not sin_id, f"todas las tareas de Glue con --EJECUCION_ID" + (f" | faltan {sin_id}" if sin_id else ""))
    nivel = maquina.get("loggingConfiguration", {}).get("level", "OFF")
    resultado(nivel != "OFF", f"logs de la Step Function: nivel {nivel} (pedido a DevOps)")
    resultado(maquina.get("tracingConfiguration", {}).get("enabled", False), "X-Ray de la Step Function encendido (pedido a DevOps)")
except Exception as error:
    resultado(False, f"Step Function ({type(error).__name__})")

print("\n== 6. Permiso de metricas NIIF17/* en los roles de los jobs")
for rol in sorted(roles):
    documentos = []
    for politica in iam.list_attached_role_policies(RoleName=rol)["AttachedPolicies"]:
        version = iam.get_policy(PolicyArn=politica["PolicyArn"])["Policy"]["DefaultVersionId"]
        documentos.append(iam.get_policy_version(PolicyArn=politica["PolicyArn"], VersionId=version)["PolicyVersion"]["Document"])
    for nombre in iam.list_role_policies(RoleName=rol)["PolicyNames"]:
        documentos.append(iam.get_role_policy(RoleName=rol, PolicyName=nombre)["PolicyDocument"])
    condiciones = []
    for documento in documentos:
        sentencias = documento.get("Statement", [])
        for sentencia in sentencias if isinstance(sentencias, list) else [sentencias]:
            acciones = sentencia.get("Action", [])
            acciones = acciones if isinstance(acciones, list) else [acciones]
            if any(a in ("cloudwatch:PutMetricData", "cloudwatch:*", "*") for a in acciones):
                condiciones.append(json.dumps(sentencia.get("Condition", {})))
    resultado(any("NIIF17/*" in c and "StringLike" in c for c in condiciones), f"rol {rol}: PutMetricData admite NIIF17/* | {condiciones}")

print("\n== 7. PROGRAMACION#EMISIONES")
prg = boto3.resource("dynamodb").Table(f"niif-{ENV}-prg-programaciones")
item = prg.get_item(Key={"PK": "PROGRAMACION#EMISIONES", "SK": "METADATA"}, ConsistentRead=True).get("Item") or {}
campos = ["activo", "periodoNegocio", "modoEjecucion", "casosActivos", "scheduleEstado", "scheduleState", "scheduleName", "scheduleExpression", "scheduleTimezone", "filtrosComunes"]
for campo in campos:
    print(f"  {campo}: {json.dumps(item.get(campo), default=str)}")
filtros = item.get("filtros") or {}
for caso, valor in filtros.items():
    print(f"  filtros.{caso}: productos={json.dumps((valor or {}).get('productos'), default=str)} companias={json.dumps((valor or {}).get('companias'), default=str)}")
resultado(bool(item), "PROGRAMACION#EMISIONES existe")
resultado("idEjecucion" not in item and "loteCargueId" not in item, "sin idEjecucion ni loteCargueId fijos")
productos_generales = [str(p) for p in ((filtros.get("generales") or {}).get("productos") or [])]
resultado(not productos_generales or "55059" in productos_generales, "Generales incluye Proteccion Financiera (55059) o no filtra productos")

print("\n== Resumen")
print(f"  {len(fallas)} puntos por revisar" if fallas else "  todo OK")
for falla in fallas:
    print(f"  - {falla}")
EOF
echo "Salida guardada en $OUT"
