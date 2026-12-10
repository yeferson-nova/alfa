# Mide en una sesion de Glue (DEV) las SQL de extraccion publicadas, tabla por tabla.
# Lee la configuracion de los 3 casos, arma la SQL como el job y mide filas, huella y minutos.
# No escribe en DynamoDB. Solo escribe en S3 si se usa lote(); guarda conteos y huellas, nunca datos.
# Uso: primer statement = este archivo; luego listar("pcr_vida"), medir("pcr_vida", "URVDEUDORES"),
#      medir("pcr_vida", "URVDEUDORES", hints=True) y resumen().
#      rango_real("pcr_vida", "STPO_POLICYPARTICIPATIONDCO") consulta MIN y MAX de la columna de particion.
#      medir(..., particiones=4) parte la lectura con ese rango real en lugar del configurado.
#      partes("pcr_vida", "STPO_POLICYPARTICIPATIONDCO") muestra los bloques WITH que encuentra, sin ejecutar.
#      medir_partes("pcr_vida", "STPO_POLICYPARTICIPATIONDCO") cuenta filas de cada bloque WITH y de la consulta final.
#      lote([dict(caso=..., nombre=..., ...)], destino="s3://...", sesion=SID) ejecuta varias mediciones
#      sin supervision, corta cada una al limite, guarda las lineas en S3 y al final intenta cerrar la sesion.
#      Un paso con accion="medir_partes" mide por partes, con el limite aplicado a cada parte.

import hashlib
import json
import re
import threading
import time
from datetime import datetime

import boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CASOS = {"pcr_vida": "pcr-vida", "generales": "generales", "satelites": "satelites"}
BUCKET = "niif-dev-assets"
AMBIENTE = "dev"
FETCHSIZE = "50000"
HINT = re.compile(r"/\*\+.*?\*/", re.S)
MARCADOR = re.compile(r"\{[A-Z_]+\}")

spark = SparkSession.builder.getOrCreate()
RESULTADOS = []
REGISTRO = []


def leer_s3(llave):
    return json.loads(boto3.client("s3").get_object(Bucket=BUCKET, Key=llave)["Body"].read())


def tablas_con_sql(nodo):
    if isinstance(nodo, dict):
        if "tabla" in nodo and "estrategia_lectura" in nodo:
            yield nodo
        for valor in nodo.values():
            yield from tablas_con_sql(valor)
    elif isinstance(nodo, list):
        for valor in nodo:
            yield from tablas_con_sql(valor)


def ventana(periodo):
    anio, mes = int(periodo[:4]), int(periodo[4:6])
    return datetime(anio, mes, 1), datetime(anio + (mes == 12), mes % 12 + 1, 1)


def renderizar(config, sql, hints):
    inicio, fin = ventana(str(config["periodo_negocio"]))
    reemplazos = {
        "{SCHEMA}": config["fuente"]["schema"],
        "{START}": inicio.strftime("%Y-%m-%d %H:%M:%S"),
        "{END}": fin.strftime("%Y-%m-%d %H:%M:%S"),
        "{START_DATE}": inicio.strftime("%Y-%m-%d"),
        "{END_DATE}": fin.strftime("%Y-%m-%d"),
        "{PERIODO_NEGOCIO}": str(config["periodo_negocio"]),
    }
    salida = sql if hints else HINT.sub("", sql)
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


def columna_particion(tabla):
    lectura = tabla.get("lectura_paralela") or {}
    return lectura.get("partitionColumn") or lectura.get("columna_particion")


def rango_real(caso, nombre, origen=None):
    tabla = TABLAS[caso][nombre.upper()]
    columna = columna_particion(tabla)
    if not columna:
        raise ValueError(f"{nombre} no tiene columna de particion en lectura_paralela")
    esquema = CONFIGS[caso]["fuente"]["schema"]
    consulta = f"SELECT MIN({columna}) MINIMO, MAX({columna}) MAXIMO FROM {esquema}.{origen or nombre.upper()}"
    inicio = time.time()
    fila = spark.read.format("jdbc").options(**JDBC).option("query", consulta).load().collect()[0]
    minimo, maximo = int(fila["MINIMO"]), int(fila["MAXIMO"])
    registrar(f"{nombre.upper()} {columna}: minimo={minimo} maximo={maximo} configurado={particion_de(tabla)} "
              f"minutos={(time.time() - inicio) / 60:.1f}")
    return columna, minimo, maximo


def particion_de(tabla):
    lectura = tabla.get("lectura_paralela") or {}
    columna = columna_particion(tabla)
    inferior = lectura.get("lowerBound") or lectura.get("limite_inferior")
    superior = lectura.get("upperBound") or lectura.get("limite_superior")
    numero = int(lectura.get("numero_particiones") or 1)
    if lectura.get("habilitada") and columna and inferior is not None and superior is not None and numero > 1:
        return str(columna), str(inferior), str(superior), numero
    return None


def huella(frame):
    columnas = sorted(frame.columns)
    fila = (frame.select(F.xxhash64(*[F.col(c) for c in columnas]).cast("decimal(38,0)").alias("h"))
            .agg(F.count(F.lit(1)).alias("filas"), F.sum("h").alias("suma")).collect()[0])
    return fila["filas"], hashlib.sha256(str(fila["suma"]).encode()).hexdigest()[:12]


def listar(caso):
    for nombre, tabla in sorted(TABLAS[caso].items(), key=lambda x: (int(x[1].get("fase") or 0), x[0])):
        sql = tabla.get("consulta_sql") or ""
        print(f"fase {tabla.get('fase')!s:>2}  {nombre:<32} {tabla.get('estrategia_lectura'):<26} "
              f"sql={len(sql):>5}  hints={'si' if HINT.search(sql) else 'no'}  particion={particion_de(tabla) is not None}")


def medir(caso, nombre, hints=False, particiones=None, origen=None):
    tabla = TABLAS[caso][nombre.upper()]
    if not tabla.get("consulta_sql"):
        raise ValueError(f"{nombre} no tiene consulta_sql (estrategia {tabla.get('estrategia_lectura')})")
    sql = renderizar(CONFIGS[caso], tabla["consulta_sql"], hints)
    particion = particion_de(tabla)
    if particiones:
        columna, minimo, maximo = rango_real(caso, nombre, origen)
        particion = (str(columna), str(minimo), str(maximo + 1), int(particiones))
    lector = spark.read.format("jdbc").options(**JDBC).option("dbtable", f"({sql}) Q").option("fetchsize", FETCHSIZE)
    if particion:
        columna, inferior, superior, numero = particion
        lector = (lector.option("partitionColumn", columna).option("lowerBound", inferior)
                  .option("upperBound", superior).option("numPartitions", str(numero)))
    inicio = time.time()
    filas, firma = huella(lector.load())
    minutos = (time.time() - inicio) / 60
    modo = ("con hints" if hints else "sin hints") + (" rango real" if particiones else "")
    fila = (caso, nombre.upper(), modo, filas, firma, minutos, particion[3] if particion else 1)
    RESULTADOS.append(fila)
    imprimir(*fila)


def dividir_with(sql):
    texto = sql.strip()
    if not re.match(r"WITH\b", texto, re.I):
        return [], texto
    encabezado = re.compile(r"\s*,?\s*(\w+)\s*(?:\([^()]*\))?\s*AS\s*\(", re.I)
    bloques, posicion = [], 4
    while True:
        coincidencia = encabezado.match(texto, posicion)
        if not coincidencia:
            break
        indice, profundidad, en_literal = coincidencia.end(), 1, False
        while profundidad:
            caracter = texto[indice]
            if en_literal:
                en_literal = caracter != "'"
            elif caracter == "'":
                en_literal = True
            elif caracter == "(":
                profundidad += 1
            elif caracter == ")":
                profundidad -= 1
            indice += 1
        bloques.append((coincidencia.group(1).upper(), texto[:indice]))
        posicion = indice
    return bloques, texto[posicion:].strip()


def partes(caso, nombre, hints=False):
    tabla = TABLAS[caso][nombre.upper()]
    bloques, final = dividir_with(renderizar(CONFIGS[caso], tabla["consulta_sql"], hints))
    for bloque, cabeza in bloques:
        print(f"bloque {bloque:<12} sql={len(cabeza):>6}")
    print(f"final  {'':<12} sql={len(final):>6}  inicia: {final[:60]!r}")
    return bloques, final


def contar(sql):
    fila = spark.read.format("jdbc").options(**JDBC).option("query", sql).option("fetchsize", FETCHSIZE).load().collect()[0]
    return int(fila[0])


def medir_partes(caso, nombre, hints=False, limite_minutos=None, al_terminar_parte=None):
    bloques, final = partes(caso, nombre, hints)
    cabeza_completa = bloques[-1][1] if bloques else ""
    consultas = [(bloque, f"{cabeza} SELECT COUNT(*) N FROM {bloque}") for bloque, cabeza in bloques]
    consultas.append(("FINAL", f"{cabeza_completa} SELECT COUNT(*) N FROM ({final}) F"))
    modo = "con hints" if hints else "sin hints"
    for parte, consulta in consultas:
        inicio = time.time()
        try:
            filas = con_limite(lambda: contar(consulta), limite_minutos) if limite_minutos else contar(consulta)
        except Exception as error:
            registrar(f"{caso:<10} {nombre.upper():<32} {modo:<10} parte={parte:<8} FALLO tras "
                      f"{(time.time() - inicio) / 60:.1f} min: {type(error).__name__}: {str(error)[:200]}")
            if al_terminar_parte:
                al_terminar_parte()
            return
        registrar(f"{caso:<10} {nombre.upper():<32} {modo:<10} parte={parte:<8} filas={filas:>12}  "
                  f"minutos={(time.time() - inicio) / 60:6.1f}")
        if al_terminar_parte:
            al_terminar_parte()


def imprimir(caso, nombre, modo, filas, firma, minutos, particiones):
    registrar(f"{caso:<10} {nombre:<32} {modo:<20} filas={filas:>10}  huella={firma}  minutos={minutos:6.1f}  particiones={particiones}")


def registrar(linea):
    REGISTRO.append(linea)
    print(linea)


def guardar(destino):
    bucket, llave = destino.replace("s3://", "", 1).split("/", 1)
    boto3.client("s3").put_object(Bucket=bucket, Key=llave, Body=("\n".join(REGISTRO) + "\n").encode("utf-8"))


def con_limite(funcion, limite_minutos):
    contexto = spark.sparkContext
    grupo = f"lote-{int(time.time())}"
    contexto.setJobGroup(grupo, grupo, interruptOnCancel=True)
    temporizador = threading.Timer(limite_minutos * 60, lambda: contexto.cancelJobGroup(grupo))
    temporizador.start()
    try:
        return funcion()
    finally:
        temporizador.cancel()


def lote(pasos, destino, limite_minutos=60, sesion=None):
    registrar(f"inicio lote {datetime.utcnow():%Y-%m-%d %H:%M:%S} UTC  limite {limite_minutos} min por medicion")
    guardar(destino)
    for paso in pasos:
        inicio = time.time()
        argumentos = {clave: valor for clave, valor in paso.items() if clave != "accion"}
        try:
            if paso.get("accion") == "medir_partes":
                medir_partes(**argumentos, limite_minutos=limite_minutos, al_terminar_parte=lambda: guardar(destino))
            else:
                con_limite(lambda: medir(**argumentos), limite_minutos)
        except Exception as error:
            registrar(f"FALLO {paso} tras {(time.time() - inicio) / 60:.1f} min: {type(error).__name__}: {str(error)[:300]}")
        guardar(destino)
    registrar(f"fin lote {datetime.utcnow():%Y-%m-%d %H:%M:%S} UTC")
    guardar(destino)
    if sesion:
        try:
            boto3.client("glue").stop_session(Id=sesion)
        except Exception as error:
            registrar(f"No se pudo cerrar la sesion: {type(error).__name__}")
            guardar(destino)


def resumen():
    print("=" * 110)
    for fila in RESULTADOS:
        imprimir(*fila)
    print("=" * 110)


CONFIGS = {caso: leer_s3(f"{carpeta}/config_extraccion_{caso}.json") for caso, carpeta in CASOS.items()}
TABLAS = {caso: {str(t["tabla"]).upper(): t for t in tablas_con_sql(cfg)} for caso, cfg in CONFIGS.items()}
JDBC = opciones_jdbc(CONFIGS["pcr_vida"]["fuente"]["connection_name"].replace("{env}", AMBIENTE))
for caso, cfg in CONFIGS.items():
    con_sql = sum(1 for t in TABLAS[caso].values() if t.get("consulta_sql"))
    print(f"{caso:<10} periodo {cfg.get('periodo_negocio')}  tablas {len(TABLAS[caso])}  con SQL {con_sql}")
print("Listo para medir")
