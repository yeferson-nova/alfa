#!/usr/bin/env python3
"""Extractor estandar de Emisiones NIIF"""

import calendar
import hashlib
import html
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from copy import deepcopy
from datetime import datetime, timezone

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel

REGION = os.environ.get(
    "AWS_REGION",
    os.environ.get(
        "AWS_DEFAULT_REGION",
        "us-east-1",
    ),
)



REQUIRED_ARGS = ["JOB_NAME", "RUTAS_CONFIG_EXTRACCION"]
args = getResolvedOptions(sys.argv, REQUIRED_ARGS)

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

s3 = boto3.client("s3")
glue = boto3.client("glue")
# universos Oracle que una tabla pide explicitamente filtrar en Spark (semijoin_en_spark)
UNIVERSOS = {}

SUPPORTED_CASES = {"pcr_vida", "generales", "satelites"}
SUPPORTED_STRATEGIES = {
    "SQL_CONFIGURADA",
    "SQL_CONFIGURADA_UNA_TABLA",
    "DIRECTA",
    "DEPENDENCIA",
}
DEFAULT_COMMON_BRONZE = (
    "s3://alfa-datalake-prd-bronce/niif/ACSELE"
)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def parse_s3_uri(uri):
    match = re.match(r"^s3://([^/]+)/(.+)$", str(uri))
    if not match:
        raise ValueError(f"URI S3 invalida: {uri}")
    return match.group(1), match.group(2)


def read_json(uri):
    bucket, key = parse_s3_uri(uri)
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    return json.loads(body.decode("utf-8"))


def write_json(uri, payload):
    bucket, key = parse_s3_uri(uri)
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def s3_exists(uri):
    bucket, key = parse_s3_uri(uri)
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except Exception as exc:
        code = str(getattr(exc, "response", {}).get("Error", {}).get("Code", ""))
        if code in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise


def month_window(period):
    if not re.fullmatch(r"\d{6}", period):
        raise ValueError(f"periodo_negocio invalido: {period}")
    year, month = int(period[:4]), int(period[4:])
    start = datetime(year, month, 1)
    if month == 12:
        end = datetime(year + 1, 1, 1)
    else:
        end = datetime(year, month + 1, 1)
    return start.strftime("%Y-%m-%d %H:%M:%S"), end.strftime("%Y-%m-%d %H:%M:%S")


def jdbc_options(connection_name):
    connection = glue.get_connection(
        Name=connection_name
    )["Connection"]

    props = connection.get(
        "ConnectionProperties",
        {},
    )

    url = props.get(
        "JDBC_CONNECTION_URL"
    )

    user = props.get("USERNAME")
    password = props.get("PASSWORD")
    secret_id = props.get("SECRET_ID")

    if not url:
        raise ValueError(
            "La Glue Connection "
            + connection_name
            + " no contiene JDBC_CONNECTION_URL"
        )

    if secret_id:
        secret_response = boto3.client(
            "secretsmanager",
            region_name=REGION,
        ).get_secret_value(
            SecretId=secret_id
        )

        secret_text = secret_response.get(
            "SecretString"
        )

        if not secret_text:
            raise ValueError(
                "El secreto de la conexion "
                + connection_name
                + " no contiene SecretString"
            )

        secret = json.loads(secret_text)

        user = (
            secret.get("username")
            or secret.get("user")
        )

        password = (
            secret.get("password")
            or secret.get("passwd")
        )

        if not user or not password:
            raise ValueError(
                "El secreto de la conexion "
                + connection_name
                + " no contiene username/password"
            )

    if not user or not password:
        raise ValueError(
            "La Glue Connection "
            + connection_name
            + " no permite resolver credenciales"
        )

    return {
        "url": url,
        "driver": props.get(
            "JDBC_DRIVER_CLASS_NAME",
            "oracle.jdbc.OracleDriver",
        ),
        "user": user,
        "password": password,
    }


def normalize_sql(text):
    return (
        html.unescape(str(text or ""))
        .replace("{schema}", "{SCHEMA}")
        .replace("\u00a0", " ")
        .strip()
    )


def table_name(table):
    value = table.get("tabla") or str(table.get("tabla_relativa", "")).strip("/").split("/")[-1]
    value = str(value).strip().upper()
    if not value:
        raise ValueError(f"Tabla sin nombre: {table}")
    return value


def table_relative(table):
    return str(table.get("tabla_relativa") or f"acsele_alfa/{table_name(table).lower()}").strip("/").lower()


def flatten_branch_tables(config):
    rows = []
    for cycle in config.get("ciclos", []):
        for segment in cycle.get("segmentos", []):
            for table in segment.get("tablas", []):
                item = deepcopy(table)
                item.setdefault("fase", item.get("orden", 1))
                item.setdefault("modo_fase", segment.get("forma", "CASCADA"))
                rows.append(item)
    return rows


def flatten_core_tables(config):
    rows = []
    for phase in sorted(config.get("nucleo_comun", {}).get("fases", []), key=lambda x: x.get("fase", 0)):
        for table in sorted(phase.get("tablas", []), key=lambda x: x.get("orden", 0)):
            item = deepcopy(table)
            item["fase"] = phase.get("fase", item.get("fase", 1))
            item["modo_fase"] = phase.get("modo", item.get("modo_fase", "CASCADA"))
            rows.append(item)
    return rows


def normalize_config(raw, uri):
    config = deepcopy(raw)
    config["_config_uri"] = uri
    config["nombre_caso"] = str(config.get("nombre_caso", "")).strip().lower()
    config["periodo_negocio"] = str(config.get("periodo_negocio", "")).strip()
    config["id_ejecucion"] = str(config.get("id_ejecucion", "")).strip()
    try:
        config["lote_cargue_id"] = int(config["lote_cargue_id"])
    except Exception as exc:
        raise ValueError(f"{uri}: lote_cargue_id debe ser numerico y efectivo") from exc
    return config


def validate_config(config):
    case = config["nombre_caso"]
    if case not in SUPPORTED_CASES:
        raise ValueError(f"Caso no soportado: {case}")
    if not config["id_ejecucion"]:
        raise ValueError(f"{case}: id_ejecucion obligatorio")
    month_window(config["periodo_negocio"])
    source = config.get("fuente", {})
    if not source.get("connection_name"):
        raise ValueError(f"{case}: fuente.connection_name obligatorio")
    routes = config.get("rutas", {})
    if not routes.get("ruta_parametros_extraccion"):
        raise ValueError(f"{case}: rutas.ruta_parametros_extraccion obligatoria")
    if not routes.get("s3_bronze_base"):
        raise ValueError(f"{case}: rutas.s3_bronze_base obligatoria")
    if not flatten_core_tables(config):
        raise ValueError(f"{case}: nucleo_comun.fases vacio")
    for table in flatten_core_tables(config) + flatten_branch_tables(config):
        strategy = table.get("estrategia_lectura", "SQL_CONFIGURADA")
        if strategy not in SUPPORTED_STRATEGIES:
            raise ValueError(f"{case}/{table_name(table)}: estrategia no soportada {strategy}")
        if strategy in {"SQL_CONFIGURADA", "SQL_CONFIGURADA_UNA_TABLA"} and not table.get("consulta_sql"):
            raise ValueError(f"{case}/{table_name(table)}: consulta_sql obligatoria")
        if strategy == "DEPENDENCIA" and not table.get("dependencias_lectura"):
            raise ValueError(f"{case}/{table_name(table)}: dependencias_lectura obligatoria")


def load_active_configs():
    try:
        uris = json.loads(args["RUTAS_CONFIG_EXTRACCION"])
    except json.JSONDecodeError as exc:
        raise ValueError("RUTAS_CONFIG_EXTRACCION debe ser una lista JSON") from exc
    if not isinstance(uris, list) or not 1 <= len(uris) <= 3:
        raise ValueError("RUTAS_CONFIG_EXTRACCION debe contener entre 1 y 3 rutas")
    configs = [normalize_config(read_json(uri), uri) for uri in uris]
    for config in configs:
        validate_config(config)
    if len({c["nombre_caso"] for c in configs}) != len(configs):
        raise ValueError("Hay casos activos duplicados")
    return configs


def core_signature(config):
    return json.dumps(
        [
            {
                "fase": t.get("fase"),
                "tabla": table_name(t),
                "relativa": table_relative(t),
                "estrategia": t.get("estrategia_lectura"),
                "sql": normalize_sql(t.get("consulta_sql")),
            }
            for t in flatten_core_tables(config)
        ],
        sort_keys=True,
    )


def validate_execution(configs):
    periods = {c["periodo_negocio"] for c in configs}
    lots = {c["lote_cargue_id"] for c in configs}
    executions = {c["id_ejecucion"] for c in configs}
    connections = {c["fuente"]["connection_name"] for c in configs}
    signatures = {core_signature(c) for c in configs}
    if len(periods) != 1 or len(lots) != 1 or len(executions) != 1:
        raise ValueError("Los casos activos deben compartir periodo, lote e id_ejecucion")
    if len(connections) != 1:
        raise ValueError(f"Los casos activos usan conexiones diferentes: {connections}")
    if len(signatures) != 1:
        raise ValueError("Los casos activos no contienen el mismo nucleo comun")
    return {
        "periodo_negocio": next(iter(periods)),
        "lote_cargue_id": next(iter(lots)),
        "id_ejecucion": next(iter(executions)),
        "connection_name": next(iter(connections)),
    }


def render_sql(sql, config, start, end):
    schema = config.get("fuente", {}).get("schema", "ACSELE_ALFA")
    replacements = {
        "{SCHEMA}": schema,
        "{START}": start,
        "{END}": end,
        "{START_DATE}": start.strftime("%Y-%m-%d") if hasattr(start, "strftime") else str(start)[:10],
        "{END_DATE}": end.strftime("%Y-%m-%d") if hasattr(end, "strftime") else str(end)[:10],
        "{PERIODO_NEGOCIO}": config["periodo_negocio"],
        "{LOTE_CARGUE_ID}": str(config["lote_cargue_id"]),
        "{ID_EJECUCION}": config["id_ejecucion"],
    }
    rendered = normalize_sql(sql)
    for token, value in replacements.items():
        rendered = rendered.replace(token, str(value))
    return rendered


def oracle_projection(table, alias="T0"):
    columns = table.get("columnas") or []
    if not columns:
        return f"{alias}.*"
    return ", ".join(f"{alias}.{str(column).upper()}" for column in columns)


def dependency_operator(dependencies):
    if len(dependencies) <= 1:
        return "AND"
    destination_sets = [tuple(sorted(m["destino"] for m in dep.get("mapeo", []))) for dep in dependencies]
    return "OR" if len(set(destination_sets)) == 1 else "AND"


def combine_dependency_groups(dependencies, branches, alias):
    # branches: (tabla_origen, alias_origen, mapeo, condiciones_extra)
    if not branches:
        return ""
    if dependency_operator(dependencies) == "OR":
        # EXISTS ... OR EXISTS ... impide el unnesting en Oracle y termina
        # sondeando la tabla origen fila a fila; IN sobre UNION ALL es el
        # mismo predicado y se resuelve con un semijoin hash.
        destinations = sorted(m["destino"] for m in branches[0][2])
        selects = []
        for origin, origin_alias, mappings, conditions in branches:
            by_destination = {m["destino"]: m["origen"] for m in mappings}
            columns = ", ".join(f"{origin_alias}.{by_destination[d]}" for d in destinations)
            where = " AND ".join(f"({value})" for value in conditions) or "1=1"
            selects.append(f"SELECT {columns} FROM {origin} {origin_alias} WHERE {where}")
        left = ", ".join(f"{alias}.{d}" for d in destinations)
        if len(destinations) > 1:
            left = f"({left})"
        return f"({left} IN ({' UNION ALL '.join(selects)}))"
    groups = []
    for origin, origin_alias, mappings, conditions in branches:
        correlations = [
            f"{origin_alias}.{m['origen']} = {alias}.{m['destino']}"
            for m in mappings
        ] + list(conditions)
        groups.append(
            f"EXISTS (SELECT 1 FROM {origin} {origin_alias} WHERE "
            + " AND ".join(f"({value})" for value in correlations)
            + ")"
        )
    return "(" + " AND ".join(groups) + ")"


def compile_dependency_sql(target, table_map, config, start, end, stack=None):
    stack = list(stack or [])
    target_key = table_relative(target)
    if target_key in stack:
        raise ValueError(f"Dependencia ciclica detectada: {' -> '.join(stack + [target_key])}")
    stack.append(target_key)
    schema = target.get("schema") or config.get("fuente", {}).get("schema", "ACSELE_ALFA")
    alias = "T0"
    predicates = []
    where = normalize_sql(target.get("where"))
    if where:
        predicates.append(where.replace("{ALIAS}", alias))
    dependencies = target.get("dependencias_lectura", [])
    branches = []
    for index, dep in enumerate(dependencies, 1):
        origin_key = str(dep.get("tabla_origen", "")).strip("/").lower()
        origin = table_map.get(origin_key)
        if not origin:
            raise ValueError(f"{target_key}: tabla_origen no configurada: {origin_key}")
        origin_schema = origin.get("schema") or config.get("fuente", {}).get("schema", "ACSELE_ALFA")
        origin_name = table_name(origin)
        origin_alias = f"D{index}"
        mappings = dep.get("mapeo", [])
        if not mappings:
            raise ValueError(f"{target_key}: dependencia sin mapeo hacia {origin_key}")
        conditions = []
        origin_where = normalize_sql(origin.get("where"))
        if origin_where:
            conditions.append(origin_where.replace("{ALIAS}", origin_alias))
        origin_dependencies = origin.get("dependencias_lectura", [])
        if origin_dependencies:
            nested = compile_dependency_predicate(
                origin,
                origin_alias,
                table_map,
                config,
                start,
                end,
                stack,
            )
            if nested:
                conditions.append(nested)
        branches.append((f"{origin_schema}.{origin_name}", origin_alias, mappings, conditions))
    combined = combine_dependency_groups(dependencies, branches, alias)
    if combined:
        predicates.append(combined)
    if not predicates:
        predicates.append("1=1")
    parallel = int(target.get("oracle_parallel", 0) or 0)

    if parallel not in {0, 2, 3, 4}:
        raise ValueError(
            f"{target_key}: oracle_parallel no permitido: {parallel}"
        )

    hint = (
        f"/*+ parallel({parallel}) */ "
        if parallel
        else ""
    )

    usar_distinct = target.get(
        "usar_distinct",
        True,
    )

    if not isinstance(usar_distinct, bool):
        raise ValueError(
            f"{target_key}: usar_distinct debe ser booleano"
        )

    distinct = (
        "DISTINCT "
        if usar_distinct
        else ""
    )

    return (
        f"SELECT {hint}{distinct}"
        f"{oracle_projection(target, alias)} "
        f"FROM {schema}.{table_name(target)} {alias} WHERE "
        + " AND ".join(f"({value})" for value in predicates)
    )


def compile_dependency_predicate(target, alias, table_map, config, start, end, stack):
    dependencies = target.get("dependencias_lectura", [])
    branches = []
    for index, dep in enumerate(dependencies, 1):
        origin_key = str(dep.get("tabla_origen", "")).strip("/").lower()
        origin = table_map.get(origin_key)
        if not origin:
            raise ValueError(f"{table_relative(target)}: origen no configurado {origin_key}")
        origin_alias = f"{alias}_D{index}"
        origin_schema = origin.get("schema") or config.get("fuente", {}).get("schema", "ACSELE_ALFA")
        conditions = []
        origin_where = normalize_sql(origin.get("where"))
        if origin_where:
            conditions.append(origin_where.replace("{ALIAS}", origin_alias))
        if origin.get("dependencias_lectura"):
            nested_stack = list(stack) + [table_relative(target)]
            nested = compile_dependency_predicate(
                origin,
                origin_alias,
                table_map,
                config,
                start,
                end,
                nested_stack,
            )
            if nested:
                conditions.append(nested)
        branches.append((f"{origin_schema}.{table_name(origin)}", origin_alias, dep.get("mapeo", []), conditions))
    return combine_dependency_groups(dependencies, branches, alias)


def compile_sql(table, table_map, config, start, end):
    strategy = table.get("estrategia_lectura", "SQL_CONFIGURADA")
    if strategy in {"SQL_CONFIGURADA", "SQL_CONFIGURADA_UNA_TABLA"}:
        return render_sql(table["consulta_sql"], config, start, end)
    if strategy == "DEPENDENCIA":
        return render_sql(
            compile_dependency_sql(table, table_map, config, start, end),
            config,
            start,
            end,
        )
    schema = table.get("schema") or config.get("fuente", {}).get("schema", "ACSELE_ALFA")
    alias = "T0"
    where = normalize_sql(table.get("where"))
    clause = "1=1" if not where else where.replace("{ALIAS}", alias)
    return (
        f"SELECT {oracle_projection(table, alias)} "
        f"FROM {schema}.{table_name(table)} {alias} WHERE {clause}"
    )


IDENTIFICADOR_ORACLE = re.compile(r"[A-Za-z][A-Za-z0-9_$#]*")


def universe_definition(table, config):
    universo_id = table.get("universo_id")
    if not universo_id:
        return None
    definition = (config.get("universos") or {}).get(universo_id)
    if definition is None:
        raise ValueError(f"{table_relative(table)}: universo no definido {universo_id}")
    return definition


def universe_in_oracle(table, config):
    definition = universe_definition(table, config)
    if definition is None:
        return False
    strategy = str(definition.get("estrategia") or "ORACLE").upper()
    if strategy != "ORACLE":
        raise ValueError(
            f"{table_relative(table)}: estrategia de universo no soportada {strategy}; "
            "el filtro debe resolverse en Oracle"
        )
    return table.get("semijoin_en_spark") is not True


def compile_universe_pushdown(table, sql, config, start, end):
    # Equivale al left_semi de Spark, pero Oracle filtra antes de transferir:
    # nunca se trae la tabla completa a Glue.
    definition = universe_definition(table, config)
    universe_sql = render_sql(definition["sql"], config, start, end)
    conditions = []
    for key in table.get("llave_universo") or []:
        left = str(key.get("columna_tabla") or "").strip().upper()
        right = str(key.get("columna_universo") or "").strip().upper()
        if not IDENTIFICADOR_ORACLE.fullmatch(left) or not IDENTIFICADOR_ORACLE.fullmatch(right):
            raise ValueError(f"{table_relative(table)}: llave_universo invalida {key}")
        conditions.append(f"U0.{right} = Q0.{left}")
    if not conditions:
        raise ValueError(f"{table_relative(table)}: llave_universo vacia")
    return (
        f"SELECT Q0.* FROM ({sql}) Q0 WHERE EXISTS ("
        f"SELECT 1 FROM ({universe_sql}) U0 WHERE {' AND '.join(conditions)})"
    )


def strip_oracle_hints(sql):
    return re.sub(r"/\*\+.*?\*/", "", sql, flags=re.S)


def read_oracle(sql, table, jdbc, config):
    if table.get("preservar_hints_oracle") is not True:
        sql = strip_oracle_hints(sql)
    source = config.get("fuente", {})
    fetchsize = str(source.get("fetchsize", 20000))
    parallel = table.get("lectura_paralela", {}) or {}
    enabled = bool(parallel.get("habilitada"))
    parts = int(parallel.get("numero_particiones") or parallel.get("numPartitions") or 0)
    # No se usa lectura hash de Glue: lee la tabla base completa, ignora la SQL
    # filtrada y no admite queryTimeout. Todo filtro debe ejecutarse en Oracle.
    options = dict(jdbc)
    options["dbtable"] = f"({sql}) Q"
    options["fetchsize"] = fetchsize
    timeout = int((config.get("control_extraccion", {}) or {}).get("query_timeout_segundos", 0) or 0)
    if timeout > 0:
        # corta una consulta colgada en vez de dejar el job esperando indefinidamente
        options["queryTimeout"] = str(timeout)
    column = parallel.get("partitionColumn") or parallel.get("columna_particion")
    lower = parallel.get("lowerBound") or parallel.get("limite_inferior")
    upper = parallel.get("upperBound") or parallel.get("limite_superior")
    if enabled and parts > 1 and column and lower is not None and upper is not None:
        options.update({"partitionColumn":str(column),"lowerBound":str(lower),"upperBound":str(upper),"numPartitions":str(min(parts,16))})
    return spark.read.format("jdbc").options(**options).load()

def common_bronze_base(config):
    return config.get("rutas", {}).get("s3_bronze_comun") or DEFAULT_COMMON_BRONZE


def output_path(config, table, common=False):
    root = common_bronze_base(config) if common else config["rutas"]["s3_bronze_base"]
    base = (
        root.rstrip("/")
        + "/"
        + table_relative(table)
        + f"/periodo_negocio={config['periodo_negocio']}"
        + f"/lote_cargue_id={config['lote_cargue_id']}"
    )
    if not common:
        base += f"/caso_uso={config['nombre_caso']}"
    return base


def silver_destination(config, table):
    relative = table_relative(table)
    explicit = table.get("ruta_dataset_destino")
    if explicit:
        return str(explicit).rstrip("/") + "/"
    routes = config.get("rutas", {})
    base = routes.get("s3_silver_base") or routes.get("s3_silver_base_path") or routes.get("s3_silver_destino")
    if base:
        return base.rstrip("/") + "/" + relative + "/"
    bronze = config["rutas"]["s3_bronze_base"].rstrip("/")
    match = re.match(r"^s3://([^/]+)/(.*)$", bronze)
    if not match:
        raise ValueError(
            f"{relative}: ruta Bronze inválida para derivar Silver: {bronze}"
        )
    bucket, prefix = match.groups()
    if not bucket.endswith("-bronce"):
        raise ValueError(
            f"{relative}: no se puede derivar s3_silver_base desde {bucket}"
        )
    silver_bucket = bucket[:-len("bronce")] + "silver"
    return f"s3://{silver_bucket}/{prefix}/{relative}/"


def checkpoint_uri(destination):
    return destination.rstrip("/") + "/_control/_SUCCESS.json"


def optional_table_result(table, config, destination, reason):
    return {
        "tabla_relativa": table_relative(table),
        "estado": "SKIPPED_NOT_AVAILABLE",
        "ruta_dataset_origen": destination.rstrip("/") + "/data/",
        "ruta_dataset_destino": silver_destination(config, table),
        "lote_cargue_id_dataset": config["lote_cargue_id"],
        "datos_nuevos": False,
        "total_registros": 0,
        "registros_excluidos_por_segmento": 0,
        "segmentacion_horizontal": table.get("segmentacion_horizontal") or {},
        "motivo": reason,
    }



def columna_real(dataframe, nombre):
    objetivo = str(nombre).upper()
    for columna in dataframe.columns:
        if str(columna).upper() == objetivo:
            return columna
    return None


def universo_uri(config, universo_id):
    base = (config.get("rutas", {}).get("s3_bronze_comun") or common_bronze_base(config)).rstrip("/")
    return (
        base
        + "/_control/universo/periodo_negocio=" + str(config["periodo_negocio"])
        + "/lote_cargue_id=" + str(config["lote_cargue_id"])
        + "/" + str(universo_id)
        + "/"
    )


def select_required(dataframe, columns, prefix):
    result = []
    for column in columns:
        actual = columna_real(dataframe, column)
        if actual is None:
            raise ValueError(
                f"{prefix}: columna requerida "
                f"no encontrada {column}"
            )
        result.append(
            F.col(actual).alias(
                str(column).upper()
            )
        )
    return dataframe.select(*result)


def load_universos(
    config,
    jdbc,
    start,
    end,
    only_ids=None,
):
    definicion = config.get("universos") or {}
    usados = sorted({
        tabla.get("universo_id")
        for tabla in flatten_core_tables(config) + flatten_branch_tables(config)
        if tabla.get("universo_id") and not universe_in_oracle(tabla, config)
    })
    if not usados:
        return {}
    faltantes = [universo for universo in usados if universo not in definicion]
    if faltantes:
        raise ValueError(f"{config['nombre_caso']}: universos no definidos en la configuracion: {faltantes}")
    usados = [universo for universo in usados if universo not in UNIVERSOS]
    if not usados:
        return {}
    if only_ids is not None:
        usados = [
            universo_id
            for universo_id in usados
            if universo_id in only_ids
        ]
    if not usados:
        return {}
    control = config.get("control_extraccion", {}) or {}
    concurrencia = int(control.get("max_concurrencia_jdbc", 3) or 3)
    sesiones = int(control.get("max_sesiones_oracle", concurrencia) or concurrencia)

    def materializar(universo_id):
        universo = definicion[universo_id]
        inicio = utc_now()
        ruta = universo_uri(config, universo_id)
        sql = render_sql(
            universo["sql"],
            config,
            start,
            end,
        )
        dataframe = read_oracle(
            sql,
            {
                "tabla_relativa": (
                    "_universo/"
                    + str(universo_id)
                )
            },
            jdbc,
            config,
        )
        dataframe = dataframe.dropDuplicates().cache()
        filas = dataframe.count()
        (
            dataframe.write
            .mode("overwrite")
            .format("parquet")
            .option("compression", "snappy")
            .save(ruta)
        )
        print(
            json.dumps(
                {
                    "evento": "UNIVERSO_OK",
                    "caso": config["nombre_caso"],
                    "universo": universo_id,
                    "filas": filas,
                    "ruta": ruta,
                    "tablas_que_lo_usan": len(universo.get("tablas") or []),
                    "fecha_inicio": inicio,
                    "fecha_fin": utc_now(),
                },
                ensure_ascii=False,
            ),
            flush=True,
        )
        if filas == 0:
            print(
                json.dumps(
                    {
                        "evento": "UNIVERSO_VACIO",
                        "caso": config["nombre_caso"],
                        "universo": universo_id,
                        "riesgo": "las tablas que usan este universo quedaran sin filas",
                    },
                    ensure_ascii=False,
                ),
                flush=True,
            )
        return universo_id, dataframe

    workers = max(1, min(concurrencia, sesiones, len(usados), 6))
    print(
        json.dumps(
            {
                "evento": "UNIVERSOS_INICIO",
                "caso": config["nombre_caso"],
                "universos": usados,
                "concurrencia": workers,
            }
        ),
        flush=True,
    )
    salida = {}
    if workers == 1:
        for universo_id in usados:
            clave, dataframe = materializar(universo_id)
            salida[clave] = dataframe
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futuros = {pool.submit(materializar, universo_id): universo_id for universo_id in usados}
            for futuro in as_completed(futuros):
                clave, dataframe = futuro.result()
                salida[clave] = dataframe
    return salida


def aplicar_universo(dataframe, table):
    universo_id = table.get("universo_id")
    conjunto = UNIVERSOS.get(universo_id)
    if conjunto is None:
        raise ValueError(f"{table_relative(table)}: universo no materializado: {universo_id}")
    llaves = table.get("llave_universo") or []
    if not llaves:
        raise ValueError(f"{table_relative(table)}: llave_universo vacia")
    for llave in llaves:
        if columna_real(dataframe, llave["columna_tabla"]) is None:
            raise ValueError(
                f"{table_relative(table)}: falta la columna {llave['columna_tabla']} para el semijoin del universo"
            )
        if columna_real(conjunto, llave["columna_universo"]) is None:
            raise ValueError(
                f"{table_relative(table)}: el universo {universo_id} no expone {llave['columna_universo']}"
            )
    derecho = conjunto
    renombradas = []
    for llave in llaves:
        # se resuelve siempre sobre 'conjunto': withColumnRenamed devuelve otro DataFrame
        columna = columna_real(conjunto, llave["columna_universo"])
        alias = "__u_" + str(llave["columna_universo"]).upper()
        if alias in renombradas:
            continue
        derecho = derecho.withColumnRenamed(columna, alias)
        renombradas.append(alias)
    derecho = derecho.select(renombradas).dropDuplicates()
    condicion = None
    for llave in llaves:
        izquierda = columna_real(dataframe, llave["columna_tabla"])
        igualdad = F.col(izquierda) == F.col("__u_" + str(llave["columna_universo"]).upper())
        condicion = igualdad if condicion is None else (condicion & igualdad)
    if table.get("broadcast_universo") is False:
        izquierda = dataframe.hint("merge")
        derecha = derecho.hint("merge")
    else:
        izquierda = dataframe
        derecha = F.broadcast(derecho)
    filtrado = izquierda.join(
        derecha,
        condicion,
        "left_semi",
    )
    print(
        json.dumps(
            {
                "evento": "SEMIJOIN_UNIVERSO",
                "tabla_relativa": table_relative(table),
                "universo": universo_id,
                "llaves": [llave["columna_tabla"] for llave in llaves],
            },
            ensure_ascii=False,
        ),
        flush=True,
    )
    return filtrado


def extraction_fingerprint(table, config, sql, pushdown):
    universe = universe_definition(table, config) if table.get("universo_id") and not pushdown else None
    return hashlib.sha256(
        json.dumps(
            {
                "sql": normalize_sql(sql),
                "universo_spark": universe,
                "llave_universo": table.get("llave_universo") if universe else None,
                "proyeccion": table.get("columnas") if table.get("proyectar_columnas") is True else None,
                "deduplicar_por": table.get("deduplicar_por") or [],
                "periodo": config["periodo_negocio"],
                "lote": config["lote_cargue_id"],
            },
            sort_keys=True,
            ensure_ascii=False,
        ).encode("utf-8")
    ).hexdigest()


def extract_table(table, config, table_map, jdbc, start, end, common=False):
    destination = output_path(config, table, common=common)
    checkpoint = checkpoint_uri(destination)
    control = config.get("control_extraccion", {})
    universo_id = table.get("universo_id")
    pushdown = universe_in_oracle(table, config)
    sql = compile_sql(table, table_map, config, start, end)
    if pushdown:
        sql = compile_universe_pushdown(table, sql, config, start, end)
    unresolved = sorted(set(re.findall(r"\{[A-Z0-9_]+\}", sql)))
    if unresolved:
        raise ValueError(f"{table_relative(table)}: marcadores SQL sin resolver: {unresolved}")
    fingerprint = extraction_fingerprint(table, config, sql, pushdown)
    if control.get("permitir_reanudacion", True) and s3_exists(checkpoint):
        previous = read_json(checkpoint)
        # Solo se reutiliza si se extrajo con la misma SQL/proyeccion; un checkpoint
        # sin huella proviene de otra version y se vuelve a extraer.
        if previous.get("huella_extraccion") == fingerprint:
            previous["estado"] = "REUSED"
            previous["datos_nuevos"] = False
            return previous
    if universo_id and not pushdown and universo_id not in UNIVERSOS:
        UNIVERSOS.update(
            load_universos(
                config,
                jdbc,
                start,
                end,
                only_ids={
                    universo_id
                },
            )
        )
    print(
        json.dumps(
            {
                "evento": "JDBC_PREPARACION",
                "caso": config["nombre_caso"],
                "tabla": table_name(table),
                "tabla_relativa": table_relative(table),
                "universo_en_oracle": universo_id if pushdown else None,
                "fecha_inicio": utc_now(),
            },
            ensure_ascii=False,
        ),
        flush=True,
    )
    try:
        dataframe = read_oracle(sql, table, jdbc, config)
    except Exception as exc:
        availability = table.get("disponibilidad", {})
        allowed = [
            str(code)
            for code in (
                availability.get("errores_permitidos")
                or availability.get("codigos_permitidos")
                or []
            )
        ]
        if (
            not availability.get("obligatoria", True)
            and allowed
            and any(code in str(exc) for code in allowed)
        ):
            result = optional_table_result(table, config, destination, str(exc))
            write_json(checkpoint, result)
            return result
        raise
    if universo_id and not pushdown:
        dataframe = aplicar_universo(dataframe, table)

    keys = [key for key in table.get("deduplicar_por", []) if key in dataframe.columns]
    if keys:
        dataframe = dataframe.dropDuplicates(keys)
    if table.get("proyectar_columnas") is True:
        if not table.get("columnas"):
            raise ValueError(f"{table_relative(table)}: proyectar_columnas sin columnas")
        # Spark empuja la proyeccion al SELECT de Oracle: solo viajan las columnas usadas.
        dataframe = select_required(dataframe, table["columnas"], table_relative(table))
    dataframe = (
        dataframe
        .withColumn("periodo_negocio", F.lit(config["periodo_negocio"]))
        .withColumn("id_ejecucion", F.lit(config["id_ejecucion"]))
        .withColumn("lote_cargue_id", F.lit(config["lote_cargue_id"]).cast("long"))
    )
    if not common:
        dataframe = dataframe.withColumn("caso_uso", F.lit(config["nombre_caso"]))
    count_rows = bool(
        control.get(
            "contar_registros",
            True,
        )
    )

    ruta_data = (
        destination.rstrip("/")
        + "/data/"
    )

    inicio_escritura = utc_now()
    print(
        json.dumps(
            {
                "evento": "ESCRITURA_INICIO",
                "caso": config["nombre_caso"],
                "tabla_relativa": table_relative(table),
                "ruta": ruta_data,
                "fecha_inicio": inicio_escritura,
            },
            ensure_ascii=False,
        ),
        flush=True,
    )
    particiones_escritura = int(control.get("particiones_escritura", 0) or 0)
    if particiones_escritura > 1 and dataframe.rdd.getNumPartitions() < particiones_escritura:
        print(
            json.dumps(
                {
                    "evento": "REPARTICION_ESCRITURA",
                    "caso": config["nombre_caso"],
                    "tabla_relativa": table_relative(table),
                    "particiones_antes": dataframe.rdd.getNumPartitions(),
                    "particiones_despues": particiones_escritura,
                },
                ensure_ascii=False,
            ),
            flush=True,
        )
        dataframe = dataframe.repartition(particiones_escritura)

    try:
        (
            dataframe.write
            .mode("overwrite")
            .format("parquet")
            .option(
                "compression",
                "snappy",
            )
            .save(ruta_data)
        )
    except Exception as exc:
        print(
            json.dumps(
                {
                    "evento": "ESCRITURA_ERROR",
                    "caso": config["nombre_caso"],
                    "tabla_relativa": table_relative(table),
                    "fecha_inicio": inicio_escritura,
                    "fecha_fin": utc_now(),
                    "tipo_error": type(exc).__name__,
                    "error": str(exc),
                },
                ensure_ascii=False,
            ),
            flush=True,
        )
        raise

    fin_escritura = utc_now()
    print(
        json.dumps(
            {
                "evento": "ESCRITURA_FIN",
                "caso": config["nombre_caso"],
                "tabla_relativa": table_relative(table),
                "fecha_inicio": inicio_escritura,
                "fecha_fin": fin_escritura,
            },
            ensure_ascii=False,
        ),
        flush=True,
    )

    inicio_conteo = utc_now()

    row_count = (
        # count() sin proyeccion: Spark lo resuelve desde el footer de los Parquet
        # (lee metadatos, no paginas de datos). selectExpr("1 AS registro") si las lee.
        spark.read
        .parquet(ruta_data)
        .count()
        if count_rows
        else None
    )

    fin_conteo = utc_now()

    result = {
        "tabla_relativa": table_relative(table),
        "estado": "COMPLETE",
        "origen_compartido": bool(common),
        "ruta_dataset_origen": ruta_data,
        "ruta_dataset_destino": silver_destination(config, table),
        "lote_cargue_id_dataset": config["lote_cargue_id"],
        "datos_nuevos": True,
        "total_registros": row_count,
        "registros_excluidos_por_segmento": 0,
        "segmentacion_horizontal": table.get("segmentacion_horizontal") or {},
        "fecha_inicio_conteo": inicio_conteo,
        "fecha_fin_conteo": fin_conteo,
        "fecha_inicio_escritura": inicio_escritura,
        "fecha_fin_escritura": fin_escritura,
        "nivel_persistencia": "NINGUNO",
        "modo_conteo": (
            "POST_ESCRITURA_S3"
            if count_rows
            else "NO_CONTAR"
        ),
        "origen_conteo": (
            "PARQUET_S3"
            if count_rows
            else None
        ),
        "fecha_fin": utc_now(),
        "huella_extraccion": fingerprint,
    }
    write_json(checkpoint, result)
    return result


def table_map_for(config):
    mapping = {}
    for table in flatten_core_tables(config) + flatten_branch_tables(config):
        mapping[table_relative(table)] = table
    return mapping


def execute_phases(tables, config, table_map, jdbc, start, end, common=False):
    results = []
    phases = sorted({int(t.get("fase", t.get("orden", 1))) for t in tables})
    control = config.get("control_extraccion", {}) or {}
    concurrencia = int(control.get("max_concurrencia_jdbc", 3) or 3)
    sesiones = int(control.get("max_sesiones_oracle", concurrencia) or concurrencia)
    maximum = max(1, min(concurrencia, sesiones, 16))
    parallel_modes = {
        str(value).upper()
        for value in (control.get("modos_paralelos") or ["PARALELO", "PARALLEL"])
    }
    for phase in phases:
        targets = [t for t in tables if int(t.get("fase", t.get("orden", 1))) == phase]
        mode = str(
            targets[0].get(
                "modo_fase",
                "CASCADA",
            )
        ).upper() if targets else "CASCADA"
        parallel = mode in parallel_modes
        required_universes = {
            table.get("universo_id")
            for table in targets
            if table.get("universo_id")
        }
        if required_universes and parallel:
            UNIVERSOS.update(
                load_universos(
                    config,
                    jdbc,
                    start,
                    end,
                    only_ids=required_universes,
                )
            )
        workers = min(maximum, len(targets)) if parallel else 1
        print(json.dumps({"evento":"FASE_INICIO","caso":config["nombre_caso"],"fase":phase,"modo":mode,"concurrencia_jdbc":workers,"tablas":[table_name(t) for t in targets]}), flush=True)
        if workers == 1:
            for table in targets:
                result = extract_table(table, config, table_map, jdbc, start, end, common=common)
                results.append(result)
                print(json.dumps({"evento":"TABLA_FIN","caso":config["nombre_caso"],**result},ensure_ascii=False),flush=True)
            continue
        ordered = {}
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(extract_table,t,config,table_map,jdbc,start,end,common):(i,t) for i,t in enumerate(targets)}
            for future in as_completed(futures):
                index, table = futures[future]
                ordered[index] = future.result()
                print(json.dumps({"evento":"TABLA_FIN","caso":config["nombre_caso"],**ordered[index]},ensure_ascii=False),flush=True)
        results.extend(ordered[i] for i in sorted(ordered))
    return results

def runtime_for(config, core_results, branch_results):
    common = []
    for source in core_results:
        item = deepcopy(source)
        item["origen_compartido"] = True
        item["ruta_dataset_destino"] = silver_destination(
            config,
            {"tabla_relativa": item["tabla_relativa"]},
        )
        common.append(item)
    datasets = common + branch_results
    expected = {table_relative(t) for t in flatten_core_tables(config) + flatten_branch_tables(config)}
    manifested = {str(d.get("tabla_relativa", "")).strip("/").lower() for d in datasets}
    missing = sorted(expected - manifested)
    if missing:
        raise ValueError(f"{config['nombre_caso']}: no se publica parametros_extraccion.json; faltan tablas: {missing}")
    quality = "INCOMPLETA" if any(d.get("estado") == "SKIPPED_NOT_AVAILABLE" for d in datasets) else "COMPLETA"
    return {
        "id_ejecucion": config["id_ejecucion"],
        "nombre_caso": config["nombre_caso"],
        "caso_uso": config["nombre_caso"],
        "periodo_negocio": config["periodo_negocio"],
        "lote_cargue_id": config["lote_cargue_id"],
        "ventana_extraccion": deepcopy(
            config.get("ventana_extraccion") or {}
        ),
        "estado_extraccion": "SUCCESS",
        "calidad_fuentes": quality,
        "fecha_fin": utc_now(),
        "configuracion": config["_config_uri"],
        "datasets_extraidos": datasets,
    }


def main():
    configs = load_active_configs()
    execution = validate_execution(configs)
    start, end = month_window(execution["periodo_negocio"])
    jdbc = jdbc_options(execution["connection_name"])
    umbral = int((configs[0].get("control_extraccion", {}) or {}).get("umbral_broadcast_bytes", 0) or 0)
    if umbral > 0:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(umbral))
        print(json.dumps({"evento": "BROADCAST_UMBRAL", "bytes": umbral}), flush=True)
    print(json.dumps({"evento": "EMISIONES_INICIO", "id_ejecucion": execution["id_ejecucion"], "periodo_negocio": execution["periodo_negocio"], "lote_cargue_id": execution["lote_cargue_id"], "casos_activos": [c["nombre_caso"] for c in configs]}), flush=True)

    carrier = deepcopy(configs[0])
    carrier["nombre_caso"] = "emisiones_comun"
    carrier_map = table_map_for(configs[0])
    core_results = execute_phases(
        flatten_core_tables(configs[0]), carrier, carrier_map, jdbc, start, end, common=True
    )

    runtime_summary = []
    for config in configs:
        mapping = table_map_for(config)
        branch_results = execute_phases(
            flatten_branch_tables(config), config, mapping, jdbc, start, end, common=False
        )
        runtime = runtime_for(config, core_results, branch_results)
        runtime_uri = config["rutas"]["ruta_parametros_extraccion"]
        write_json(runtime_uri, runtime)
        runtime_summary.append({
            "caso": config["nombre_caso"],
            "runtime": runtime_uri,
            "datasets": len(runtime["datasets_extraidos"]),
            "estado": "SUCCESS",
        })
        print(json.dumps({"evento": "CASO_EXTRACCION_OK", **runtime}, ensure_ascii=False), flush=True)

    print(json.dumps({"evento": "EMISIONES_EXTRACCION_OK", "id_ejecucion": execution["id_ejecucion"], "periodo_negocio": execution["periodo_negocio"], "lote_cargue_id": execution["lote_cargue_id"], "runtimes": runtime_summary}, ensure_ascii=False), flush=True)
    job.commit()


if __name__ == "__main__":
    run_job()
