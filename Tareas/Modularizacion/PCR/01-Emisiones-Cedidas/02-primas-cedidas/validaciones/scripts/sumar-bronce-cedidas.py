import os, sys, tempfile
from collections import defaultdict, Counter
from decimal import Decimal
import pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq

AMB, LOTE = sys.argv[1], sys.argv[2]
LOCAL = sys.argv[3] if len(sys.argv) > 3 else None
PERIODO, INICIO, DIA_VD, HOGAR = "202606", "2026-06-01", "2026-06-25", "54959"
INTER = f"niif/t_data_domain/primas_cedidas/intermedios/periodo_negocio={PERIODO}/lote_cargue_id={LOTE}"
SILVER, BRONCE = f"alfa-datalake-{AMB}-silver", f"alfa-datalake-{AMB}-bronce"
ESPERADO = {
    ("INCENDIO", "anteriores"): ("RRC", "185843357.73"),
    ("HOGAR", "anteriores"): ("RRC", "20068051.21"),
    ("HOGAR", "junio"): ("Certificado", "5261279.01"),
    ("VIDA DEUDORES", DIA_VD): ("Certificado", "1276835003.17"),
    ("SALVAFACTURA", "anteriores"): ("Gold", "1063780222.36"),
    ("VIDA DEUDORES", "anteriores"): ("Gold", "2971921691.57"),
    ("VIDA Y ACCIDENTES", "anteriores"): ("Gold", "1373301.00"),
}

def archivos(bucket, prefijo):
    if LOCAL:
        for carpeta, _, nombres in os.walk(os.path.join(LOCAL, bucket, prefijo)):
            for n in nombres:
                if n.endswith(".parquet"):
                    yield os.path.join(carpeta, n)
        return
    import boto3
    s3 = boto3.client("s3")
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefijo + "/"):
        for o in pagina.get("Contents", []):
            if o["Key"].endswith(".parquet"):
                ruta = os.path.join(tempfile.gettempdir(), "suma-bronce.parquet")
                s3.download_file(bucket, o["Key"], ruta)
                yield ruta
                os.remove(ruta)

def texto(col):
    return pc.replace_substring_regex(pc.cast(col, pa.string()), r"\.0+$", "")

def valores(claves):
    return pa.array(list(claves), pa.string())

def leer(bucket, prefijo, columnas, filtro, etiqueta):
    total = quedan = 0
    for ruta in archivos(bucket, prefijo):
        f = pq.ParquetFile(ruta)
        reales = {c.lower(): c for c in f.schema_arrow.names}
        for lote in f.iter_batches(batch_size=200000, columns=[reales[c] for c in columnas]):
            t = pa.table({c: texto(lote.column(lote.schema.get_field_index(reales[c]))) for c in columnas})
            total += t.num_rows
            t = t.filter(pc.fill_null(filtro(t), False)) if filtro else t
            quedan += t.num_rows
            yield from zip(*(t[c].to_pylist() for c in columnas))
    if not total:
        sys.exit(f"ALERTA: sin datos en s3://{bucket}/{prefijo}/")
    print(f"  {etiqueta}: {quedan} de {total} filas", flush=True)

def silver(paso, columnas, filtro=None):
    return leer(SILVER, f"{INTER}/{paso}", columnas, filtro, paso)

def bronce(tabla, columnas, filtro=None):
    ruta = f"niif/primas_cedidas/acsele_alfa/{tabla}/periodo_negocio={PERIODO}/lote_cargue_id={LOTE}/data"
    return leer(BRONCE, ruta, columnas, filtro, tabla)

def en(columna, claves):
    conjunto = valores(claves)
    return lambda t: pc.is_in(t[columna], value_set=conjunto)

print(f"Ambiente {AMB}, lote {LOTE}. Solo lectura.", flush=True)
nombres = dict(silver("pc_2", ["pk", "nom_producto"]))
ops_hogar = {o for o, _ in silver("pc_1", ["operationpk", "productid"], lambda t: pc.equal(t["productid"], HOGAR))}

hogar = valores(ops_hogar)
def fechas(t):
    dia = pc.utf8_slice_codeunits(t["ro_date"], 0, 10)
    return pc.or_(pc.or_(pc.less(dia, INICIO), pc.equal(dia, DIA_VD)), pc.is_in(t["cor_id"], value_set=hogar))
reaseguro = set(bronce("reinsuranceoperation", ["cor_id", "operationid", "agregatedpolicyid", "ro_date"], fechas))

con_reaseguro = valores({r[0] for r in reaseguro})
def universo(t):
    return pc.or_(pc.is_in(t["operationpk"], value_set=con_reaseguro),
                  pc.less(pc.utf8_slice_codeunits(t["time_stamp"], 0, 10), INICIO))
polizas, producto, viejas = set(), {}, defaultdict(set)
for op, objeto, pro, fecha in silver("pc_1", ["operationpk", "agregatedobjectid", "pro_dcoid", "time_stamp"], universo):
    if pro not in nombres:
        continue
    polizas.add((op, objeto))
    producto[op] = nombres[pro]
    if fecha[:10] < INICIO:
        viejas[nombres[pro]].add(op)

grupo_de = {}
for cor, operacion, poliza, dia in reaseguro:
    if (cor, poliza) not in polizas:
        continue
    nombre, dia = producto[cor], dia[:10]
    corte = "anteriores" if dia < INICIO else "junio" if cor in ops_hogar else DIA_VD
    if corte == DIA_VD and nombre.upper() != "VIDA DEUDORES":
        continue
    grupo_de[operacion] = (nombre, corte, cor)

contratos = {r for r, in bronce("ri_reinsurancecontract", ["rcid"])}
info = {}
for operacion, grupo in bronce("reinsuranceoperationgroupinfo", ["operationid", "reinsurancegroupinfoid"], en("operationid", grupo_de)):
    info[grupo] = grupo_de[operacion]
componentes, tipos, con_componente = {}, defaultdict(Counter), defaultdict(set)
for grupo, comp, contrato, tipo in set(bronce("reinsuranceoperationcomponent", ["reinsurancegroupinfoid", "reinopercomponentid", "contractid", "contracttype"], en("reinsurancegroupinfoid", info))):
    clave = info[grupo]
    tipos[clave[2]][tipo] += 1
    if contrato in contratos:
        componentes[comp] = clave
        con_componente[clave[:2]].add(clave[2])
detalles = {}
for comp, detalle in bronce("reinsuranceoperationdetail", ["reinopercomponentid", "reinsuranceoperationdetailid"], en("reinopercomponentid", componentes)):
    detalles[detalle] = componentes[comp]

ids = valores(detalles)
def prima(t):
    return pc.and_(pc.is_in(pc.utf8_upper(t["ropp_name"]), value_set=pa.array(["PRICEDIDA", "PRICEDIDAIND"])),
                   pc.is_in(t["rod_id"], value_set=ids))
suma, con_prima = defaultdict(Decimal), defaultdict(set)
for detalle, _, valor in set(bronce("reinsuranceoperationproperty", ["rod_id", "ropp_name", "ropp_value"], prima)):
    if valor is None:
        continue
    nombre, corte, cor = detalles[detalle]
    suma[(nombre, corte)] += Decimal(valor.replace(",", "."))
    con_prima[(nombre, corte)].add(cor)

ops = defaultdict(set)
for nombre, corte, cor in grupo_de.values():
    ops[(nombre, corte)].add(cor)
print("\n=== PRIMA CEDIDA DEL BRONCE, cada detalle de reaseguro una sola vez ===")
for clave in sorted(ops):
    total = suma[clave].quantize(Decimal("0.01"))
    print(f"{clave[0]} | {clave[1]} | operaciones {len(ops[clave])} | con contrato {len(con_componente[clave])} | con prima {len(con_prima[clave])} | prima {total}")
    for (patron, corte), (fuente, valor) in ESPERADO.items():
        if corte == clave[1] and patron in clave[0].upper():
            print(f"     {fuente}: {valor} | diferencia {total - Decimal(valor)}")
print("\n=== OPERACIONES ANTERIORES DE EMISIONES SIN PRIMA CEDIDA ===")
con_op = {cor for claves in ops.values() for cor in claves}
for nombre in sorted(viejas):
    cedidas = set().union(*(v for k, v in con_prima.items() if k[0] == nombre))
    faltan = viejas[nombre] - cedidas
    resumen = Counter(t for o in faltan for t in tipos.get(o, {}))
    print(f"{nombre} | total {len(viejas[nombre])} | sin prima {len(faltan)} | de esas, sin registro de reaseguro {len(faltan - con_op)} | tipos de contrato de las demas {dict(resumen)}")
