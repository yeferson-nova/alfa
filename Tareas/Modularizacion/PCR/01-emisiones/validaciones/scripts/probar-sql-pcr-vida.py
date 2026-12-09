# Prueba en una sesion de Glue (DEV) de las SQL reescritas de PCR Vida.
# Lee la configuracion publicada, arma la SQL de hoy y la nueva, y mide filas, huella y minutos.
# No escribe en S3 ni en DynamoDB. Solo imprime conteos y huellas, nunca datos.
# Uso: primer statement = este archivo; luego medir("URVDEUDORES", "hoy"), medir("URVDEUDORES", "nueva"),
#      medir("INSURANCEOBJECTDCO", "hoy"), medir("INSURANCEOBJECTDCO", "nueva"), medir_oav_superconjunto(),
#      opcional medir("OAVDEUDORES", "hoy"), y resumen().

import hashlib
import json
import re
import time
from datetime import datetime

import boto3
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CONFIG_S3 = "s3://niif-dev-assets/pcr-vida/config_extraccion_pcr_vida.json"
AMBIENTE = "dev"
FETCHSIZE = "50000"
HUELLAS_ANALIZADAS = {
    "URVDEUDORES": "7ed094158996",
    "INSURANCEOBJECTDCO": "4b069115d3d9",
    "OAVDEUDORES": "1878be44478b",
}
PARTICIONES = {
    "URVDEUDORES": ("PK", "64597840901", "64758387847", 4),
    "INSURANCEOBJECTDCO": ("OPERATIONPK", "1058383073", "1062367824", 4),
}
HINT = re.compile(r"/\*\+.*?\*/", re.S)
MARCADOR = re.compile(r"\{[A-Z_]+\}")

spark = SparkSession.builder.getOrCreate()
RESULTADOS = {}
DCOIDS = {}


def leer_s3(uri):
    bucket, llave = uri[5:].split("/", 1)
    return json.loads(boto3.client("s3").get_object(Bucket=bucket, Key=llave)["Body"].read())


def tablas_con_sql(nodo):
    if isinstance(nodo, dict):
        if "consulta_sql" in nodo and "tabla" in nodo:
            yield nodo
        for valor in nodo.values():
            yield from tablas_con_sql(valor)
    elif isinstance(nodo, list):
        for valor in nodo:
            yield from tablas_con_sql(valor)


def huella_sql(sql):
    return hashlib.sha256(" ".join(sql.split()).encode()).hexdigest()[:12]


def ventana(periodo):
    anio, mes = int(periodo[:4]), int(periodo[4:6])
    inicio = datetime(anio, mes, 1)
    fin = datetime(anio + (mes == 12), mes % 12 + 1, 1)
    return inicio, fin


def renderizar(sql):
    reemplazos = {
        "{SCHEMA}": ESQUEMA,
        "{START}": INICIO.strftime("%Y-%m-%d %H:%M:%S"),
        "{END}": FIN.strftime("%Y-%m-%d %H:%M:%S"),
        "{START_DATE}": INICIO.strftime("%Y-%m-%d"),
        "{END_DATE}": FIN.strftime("%Y-%m-%d"),
        "{PERIODO_NEGOCIO}": str(CONFIG["periodo_negocio"]),
    }
    salida = HINT.sub("", sql)
    for marcador, valor in reemplazos.items():
        salida = salida.replace(marcador, valor)
    pendientes = MARCADOR.findall(salida)
    if pendientes:
        raise ValueError("Marcadores sin reemplazar: " + ", ".join(sorted(set(pendientes))))
    return salida


def opciones_jdbc(nombre_conexion):
    props = boto3.client("glue").get_connection(Name=nombre_conexion)["Connection"]["ConnectionProperties"]
    usuario, clave = props.get("USERNAME"), props.get("PASSWORD")
    if props.get("SECRET_ID"):
        secreto = json.loads(boto3.client("secretsmanager").get_secret_value(SecretId=props["SECRET_ID"])["SecretString"])
        usuario = secreto.get("username") or secreto.get("user")
        clave = secreto.get("password") or secreto.get("passwd")
    return {
        "url": props["JDBC_CONNECTION_URL"],
        "driver": props.get("JDBC_DRIVER_CLASS_NAME", "oracle.jdbc.OracleDriver"),
        "user": usuario,
        "password": clave,
    }


def urv_sin_distinct(sql):
    nueva, cambios = re.subn(r"SELECT\s+DISTINCT\s+U\.\*", "SELECT U.*", sql, count=1)
    if cambios != 1:
        raise ValueError("URVDEUDORES: no se encontro SELECT DISTINCT U.*")
    return nueva


def insurance_min_analitico(sql):
    columnas = re.match(r"\s*SELECT\s+(.*?)\s+FROM\s", sql, re.S).group(1)
    pivote = re.search(r"JOIN\s+\((SELECT\s+DISTINCT\s+C\.ID\s+OPERATIONPK.*?)\)\s*U\s+ON\s+U\.OPERATIONPK\s*=\s*I\.OPERATIONPK", sql, re.S)
    if not pivote or "T.STATUS=1" not in sql.replace(" ", ""):
        raise ValueError("INSURANCEOBJECTDCO: la SQL no tiene la forma analizada")
    internas = ", ".join(c.strip().replace("T.", "I.", 1) for c in columnas.split(","))
    externas = ", ".join(c.strip().replace("T.", "Z.", 1) for c in columnas.split(","))
    return (
        f"SELECT {externas} FROM ("
        f"SELECT {internas}, MIN(I.AGREGATEDOBJECTID) OVER (PARTITION BY I.OPERATIONPK, I.AGREGATEDPARENTID) MIN_OBJ "
        f"FROM {ESQUEMA}.INSURANCEOBJECTDCO I "
        f"WHERE EXISTS (SELECT 1 FROM ({pivote.group(1)}) U "
        f"WHERE U.OPERATIONPK = I.OPERATIONPK AND U.RISK_ID = I.AGREGATEDPARENTID)) Z "
        f"WHERE Z.AGREGATEDOBJECTID = Z.MIN_OBJ AND Z.STATUS = 1"
    )


def oav_superconjunto(sql):
    columnas = re.match(r"\s*SELECT\s+(.*?)\s+FROM\s", sql, re.S).group(1)
    return (
        f"SELECT {columnas} FROM {ESQUEMA}.OAVDEUDORES T WHERE EXISTS ("
        f"SELECT 1 FROM {ESQUEMA}.INSURANCEOBJECTDCO I JOIN {ESQUEMA}.CONTEXTOPERATION C ON C.ID = I.OPERATIONPK "
        f"WHERE I.DCOID = T.PK AND I.STATUS = 1 AND C.STATUS IN (2) "
        f"AND C.TIME_STAMP >= TO_DATE('{INICIO:%Y-%m-%d %H:%M:%S}','YYYY-MM-DD HH24:MI:SS') "
        f"AND C.TIME_STAMP < TO_DATE('{FIN:%Y-%m-%d %H:%M:%S}','YYYY-MM-DD HH24:MI:SS'))"
    )


def leer(sql, particion=None):
    lector = spark.read.format("jdbc").options(**JDBC).option("dbtable", f"({sql}) Q").option("fetchsize", FETCHSIZE)
    if particion:
        columna, inferior, superior, numero = particion
        lector = (lector.option("partitionColumn", columna).option("lowerBound", inferior)
                  .option("upperBound", superior).option("numPartitions", str(numero)))
    return lector.load()


def huella(frame):
    columnas = sorted(frame.columns)
    fila = (frame.select(F.xxhash64(*[F.col(c) for c in columnas]).cast("decimal(38,0)").alias("h"))
            .agg(F.count(F.lit(1)).alias("filas"), F.sum("h").alias("suma")).collect()[0])
    return fila["filas"], hashlib.sha256(str(fila["suma"]).encode()).hexdigest()[:12]


def imprimir(tabla, version, filas, firma, minutos, particiones):
    print(f"{tabla:<20} {version:<14} filas={filas:>10}  huella={firma}  minutos={minutos:6.1f}  particiones={particiones}")


def medir(tabla, version):
    sql = SQL[tabla][version]
    particion = PARTICIONES.get(tabla)
    frame = leer(sql, particion)
    guardar_dcoid = tabla == "INSURANCEOBJECTDCO"
    if guardar_dcoid:
        frame = frame.persist(StorageLevel.MEMORY_AND_DISK)
    inicio = time.time()
    filas, firma = huella(frame)
    minutos = (time.time() - inicio) / 60
    if guardar_dcoid:
        DCOIDS[version] = frame.select("DCOID").distinct().persist(StorageLevel.MEMORY_AND_DISK)
        DCOIDS[version].count()
        frame.unpersist()
    RESULTADOS[(tabla, version)] = (filas, firma, minutos)
    imprimir(tabla, version, filas, firma, minutos, particion[3] if particion else 1)


def medir_oav_superconjunto():
    if not DCOIDS:
        raise ValueError("Primero medir INSURANCEOBJECTDCO (hoy o nueva)")
    origen = "nueva" if "nueva" in DCOIDS else "hoy"
    frame = leer(SQL["OAVDEUDORES"]["superconjunto"]).persist(StorageLevel.MEMORY_AND_DISK)
    inicio = time.time()
    filas_amplias = frame.count()
    minutos = (time.time() - inicio) / 60
    filtrado = frame.join(DCOIDS[origen].withColumnRenamed("DCOID", "PK"), "PK", "left_semi")
    filas, firma = huella(filtrado)
    frame.unpersist()
    RESULTADOS[("OAVDEUDORES", "superconjunto")] = (filas, firma, minutos)
    print(f"OAVDEUDORES          lectura amplia filas={filas_amplias:>10}  minutos={minutos:6.1f}  (DCOID de insuranceobjectdco {origen})")
    imprimir("OAVDEUDORES", "filtrada Spark", filas, firma, minutos, 1)


def resumen():
    print("=" * 100)
    for tabla, nueva in (("URVDEUDORES", "nueva"), ("INSURANCEOBJECTDCO", "nueva"), ("OAVDEUDORES", "superconjunto")):
        hoy, otra = RESULTADOS.get((tabla, "hoy")), RESULTADOS.get((tabla, nueva))
        for version, dato in (("hoy", hoy), (nueva, otra)):
            if dato:
                imprimir(tabla, version, dato[0], dato[1], dato[2], "-")
        if hoy and otra:
            igual = "IGUAL" if hoy[:2] == otra[:2] else "DISTINTA"
            print(f"  -> resultado {igual}; diferencia {otra[2] - hoy[2]:+.1f} min")
    print("=" * 100)


CONFIG = leer_s3(CONFIG_S3)
ESQUEMA = CONFIG["fuente"]["schema"]
INICIO, FIN = ventana(str(CONFIG["periodo_negocio"]))
JDBC = opciones_jdbc(CONFIG["fuente"]["connection_name"].replace("{env}", AMBIENTE))
ORIGINALES = {str(t["tabla"]).upper(): t["consulta_sql"] for t in tablas_con_sql(CONFIG) if str(t["tabla"]).upper() in HUELLAS_ANALIZADAS}
faltan = sorted(set(HUELLAS_ANALIZADAS) - set(ORIGINALES))
if faltan:
    raise ValueError("No estan en la configuracion: " + ", ".join(faltan))
SQL = {
    "URVDEUDORES": {"hoy": renderizar(ORIGINALES["URVDEUDORES"])},
    "INSURANCEOBJECTDCO": {"hoy": renderizar(ORIGINALES["INSURANCEOBJECTDCO"])},
    "OAVDEUDORES": {"hoy": renderizar(ORIGINALES["OAVDEUDORES"])},
}
print(f"Configuracion: {CONFIG_S3}")
print(f"Periodo {CONFIG['periodo_negocio']}  ventana {INICIO} a {FIN}  esquema {ESQUEMA}")
for tabla, sql in ORIGINALES.items():
    actual = huella_sql(sql)
    estado = "IGUAL a la analizada" if actual == HUELLAS_ANALIZADAS[tabla] else f"DISTINTA (analizada {HUELLAS_ANALIZADAS[tabla]})"
    print(f"{tabla:<20} huella SQL {actual}  {estado}")

for tabla, version, armar in (
    ("URVDEUDORES", "nueva", urv_sin_distinct),
    ("INSURANCEOBJECTDCO", "nueva", insurance_min_analitico),
    ("OAVDEUDORES", "superconjunto", oav_superconjunto),
):
    try:
        SQL[tabla][version] = armar(SQL[tabla]["hoy"])
        print(f"{tabla:<20} {version} armada")
    except Exception as error:
        print(f"{tabla:<20} {version} NO armada: {error}")
        print("  inicio de la SQL de hoy: " + " ".join(SQL[tabla]["hoy"].split())[:400])
print("Listo para medir")
