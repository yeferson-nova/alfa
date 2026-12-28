import os, sys, tempfile
from collections import defaultdict, Counter
from decimal import Decimal
import pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq

AMB, LOTE, MODO = sys.argv[1], sys.argv[2], sys.argv[3]
LOCAL = sys.argv[4] if len(sys.argv) > 4 else None
if MODO not in ("junio", "faltantes"):
    sys.exit("Modo: junio o faltantes")
PERIODO, INICIO, DIA_VD = "202606", "2026-06-01", "2026-06-25"
BASE = "niif/t_data_domain/primas_cedidas"
PARTICION = f"periodo_negocio={PERIODO}/lote_cargue_id={LOTE}"
INTER = f"{BASE}/intermedios/{PARTICION}"
SILVER, BRONCE = f"alfa-datalake-{AMB}-silver", f"alfa-datalake-{AMB}-bronce"
JUNIO = {"INCENDIO": "2564128969.39", "FINANCIERA": "1339096617.72", "PROTECCION VIDA": "411502130.99"}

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

print(f"Ambiente {AMB}, lote {LOTE}, modo {MODO}. Solo lectura.", flush=True)
CENTAVO = Decimal("0.01")

def interesa(nombre):
    n = nombre.upper()
    return any(p in n for p in JUNIO) if MODO == "junio" else n in ("VIDA DEUDORES", "SALVAFACTURA")

nombres = {k: n for k, n in silver("pc_2", ["pk", "nom_producto"]) if n and interesa(n)}
print("  productos:", sorted(set(nombres.values())), flush=True)

def corte_de(nombre, dia):
    if MODO == "junio":
        return "junio" if dia >= INICIO else None
    if dia < INICIO:
        return "anteriores"
    return DIA_VD if dia == DIA_VD and nombre.upper() == "VIDA DEUDORES" else None

def dentro_de_fecha(t):
    dia = pc.utf8_slice_codeunits(t["ro_date"], 0, 10)
    return pc.greater_equal(dia, INICIO) if MODO == "junio" else pc.or_(pc.less(dia, INICIO), pc.equal(dia, DIA_VD))

COLUMNAS = ["cor_id", "operationid", "agregatedpolicyid", "ro_date"]
if MODO == "junio":
    producto = {(o, a): nombres[p] for o, a, p in silver("pc_1", ["operationpk", "agregatedobjectid", "pro_dcoid"], en("pro_dcoid", nombres))}
    validas = valores({o for o, _ in producto})
    reaseguro = list(bronce("reinsuranceoperation", COLUMNAS, lambda t: pc.and_(dentro_de_fecha(t), pc.is_in(t["cor_id"], value_set=validas))))
else:
    reaseguro = list(bronce("reinsuranceoperation", COLUMNAS, dentro_de_fecha))
    validas, prods = valores({r[0] for r in reaseguro}), valores(nombres)
    producto = {(o, a): nombres[p] for o, a, p in silver("pc_1", ["operationpk", "agregatedobjectid", "pro_dcoid"], lambda t: pc.and_(pc.is_in(t["pro_dcoid"], value_set=prods), pc.is_in(t["operationpk"], value_set=validas)))}
grupo_de = {}
for cor, operacion, poliza, fecha in reaseguro:
    nombre = producto.get((cor, poliza))
    corte = corte_de(nombre, fecha[:10]) if nombre else None
    if corte:
        grupo_de[operacion] = (nombre, corte, cor)
del producto, validas, reaseguro

contratos = dict(bronce("ri_reinsurancecontract", ["rcid", "description"]))
info = {g: grupo_de[o] for o, g in bronce("reinsuranceoperationgroupinfo", ["operationid", "reinsurancegroupinfoid"], en("operationid", grupo_de))}
del grupo_de
componentes = {}
for grupo, comp, contrato, prima_comp in bronce("reinsuranceoperationcomponent", ["reinsurancegroupinfoid", "reinopercomponentid", "contractid", "totalpremium"], en("reinsurancegroupinfoid", info)):
    if contrato in contratos:
        componentes[comp] = info[grupo] + (contrato, Decimal(prima_comp or 0))
del info
detalles = dict((d, c) for c, d in bronce("reinsuranceoperationdetail", ["reinopercomponentid", "reinsuranceoperationdetailid"], en("reinopercomponentid", componentes)))
ids = valores(detalles)
def es_prima(t):
    return pc.and_(pc.is_in(pc.utf8_upper(t["ropp_name"]), value_set=pa.array(["PRICEDIDA", "PRICEDIDAIND"])),
                   pc.is_in(t["rod_id"], value_set=ids))
suma, por_op, comp_con_prima = defaultdict(Decimal), defaultdict(Decimal), set()
for detalle, _, valor in set(bronce("reinsuranceoperationproperty", ["rod_id", "ropp_name", "ropp_value"], es_prima)):
    if valor is None:
        continue
    comp = detalles[detalle]
    nombre, corte, cor, contrato, _ = componentes[comp]
    comp_con_prima.add(comp)
    suma[(nombre, corte)] += Decimal(valor)
    if MODO == "faltantes" and corte == "anteriores" and nombre.upper() == "SALVAFACTURA":
        por_op[cor] += Decimal(valor)

print("\n=== PRIMA CEDIDA DEL BRONCE, cada detalle una sola vez ===")
for (nombre, corte), total in sorted(suma.items()):
    total = total.quantize(CENTAVO)
    print(f"{nombre} | {corte} | prima {total}")
    if MODO == "junio":
        for patron, valor in JUNIO.items():
            if patron in nombre.upper():
                print(f"     Certificado: {valor} | diferencia {total - Decimal(valor)}")
if MODO == "junio":
    sys.exit()

print("\n=== CONTRATOS CEDIDOS SIN PRIMA CEDIDA EN EL BRONCE ===")
sin_prima = {c: v for c, v in componentes.items() if c not in comp_con_prima}
detalles_de = defaultdict(list)
for d, c in detalles.items():
    if c in sin_prima:
        detalles_de[c].append(d)
grupos = defaultdict(lambda: [set(), 0, 0, Decimal(0)])
for c, (nombre, corte, cor, contrato, prima_comp) in sin_prima.items():
    g = grupos[(nombre, corte, contrato, contratos[contrato])]
    g[0].add(cor)
    g[1] += 1
    g[2] += c in detalles_de
    g[3] += prima_comp
for clave, (ops, comps, con_detalle, prima_comp) in sorted(grupos.items(), key=str):
    print(f"{' | '.join(map(str, clave))} | operaciones {len(ops)} | componentes {comps} | con detalle {con_detalle} | prima total del componente {prima_comp.quantize(CENTAVO)}")
for c, v in sorted(sin_prima.items(), key=lambda x: -abs(x[1][4]))[:20]:
    print(f"   operacion {v[2]} | {v[0]} | {v[1]} | contrato {v[3]} | componente {c} | detalles {len(detalles_de.get(c, []))} | prima del componente {v[4].quantize(CENTAVO)}")

print("\n=== SALVAFACTURA, MESES ANTERIORES: SILVER CONTRA BRONCE POR OPERACION ===")
silver_op, filas_op = defaultdict(Decimal), Counter()
filtro = lambda t: pc.and_(pc.equal(pc.utf8_upper(t["nom_producto"]), "SALVAFACTURA"), pc.less(t["pr_operacion"], PERIODO))
for cor, _, _, valor in leer(SILVER, f"{BASE}/silver_preparado_primas_cedidas/{PARTICION}", ["operacion", "nom_producto", "pr_operacion", "prima_cedida"], filtro, "silver_preparado"):
    if valor and Decimal(valor):
        silver_op[cor] += Decimal(valor)
        filas_op[cor] += 1
print(f"Silver {sum(silver_op.values(), Decimal(0)).quantize(CENTAVO)} | Bronce {sum(por_op.values(), Decimal(0)).quantize(CENTAVO)}")
distintas = [(o, silver_op.get(o, Decimal(0)), por_op.get(o, Decimal(0))) for o in set(silver_op) | set(por_op)]
distintas = sorted((x for x in distintas if abs(x[1] - x[2]) > CENTAVO), key=lambda x: -abs(x[1] - x[2]))
print(f"Operaciones distintas: {len(distintas)} | suma de diferencias {sum((x[1] - x[2] for x in distintas), Decimal(0)).quantize(CENTAVO)}")
for o, a, b in distintas[:20]:
    print(f"   operacion {o} | silver {a.quantize(CENTAVO)} en {filas_op[o]} filas | bronce {b.quantize(CENTAVO)}")
