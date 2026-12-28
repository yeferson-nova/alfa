import os, sys, tempfile
from decimal import Decimal
import pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq

AMB, LOTE = sys.argv[1], sys.argv[2]
LOCAL = sys.argv[3] if len(sys.argv) > 3 else None
PERIODO, INICIO = "202606", "2026-06-01"
PARTICION = f"periodo_negocio={PERIODO}/lote_cargue_id={LOTE}"
INTER = f"niif/t_data_domain/primas_cedidas/intermedios/{PARTICION}"
SILVER, BRONCE = f"alfa-datalake-{AMB}-silver", f"alfa-datalake-{AMB}-bronce"
CERTIFICADO = {"INCENDIO": "2564128969.39", "FINANCIERA": "1339096617.72", "PROTECCION VIDA": "411502130.99"}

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

def entero(col):
    return pc.cast(texto(col), pa.int64())

def leer(bucket, prefijo, columnas, tratar, etiqueta):
    partes, total = [], 0
    for ruta in archivos(bucket, prefijo):
        f = pq.ParquetFile(ruta)
        reales = {c.lower(): c for c in f.schema_arrow.names}
        for lote in f.iter_batches(batch_size=200000, columns=[reales[c] for c in columnas]):
            total += lote.num_rows
            t = tratar(pa.table({c: lote.column(lote.schema.get_field_index(reales[c])) for c in columnas}))
            if t.num_rows:
                partes.append(t)
    if not total:
        sys.exit(f"ALERTA: sin datos en s3://{bucket}/{prefijo}/")
    t = pa.concat_tables(partes).combine_chunks()
    print(f"  {etiqueta}: {t.num_rows} de {total} filas", flush=True)
    return t

def bronce(tabla, columnas, tratar):
    return leer(BRONCE, f"niif/primas_cedidas/acsele_alfa/{tabla}/{PARTICION}/data", columnas, tratar, tabla)

def heredar(llave, hijo, padres):
    def tratar(t):
        pos = pc.index_in(entero(t[llave]), value_set=padres["id"].combine_chunks())
        ok = pc.is_valid(pos)
        return pa.table({"id": entero(t[hijo]).filter(ok), "producto": padres["producto"].take(pos.filter(ok))})
    return tratar

def unicos(t):
    return t.group_by(t.column_names).aggregate([]).combine_chunks()

print(f"Ambiente {AMB}, lote {LOTE}, junio. Solo lectura.", flush=True)
p2 = leer(SILVER, f"{INTER}/pc_2", ["pk", "nom_producto"], lambda t: pa.table({"id": entero(t["pk"]), "nombre": t["nom_producto"]}), "pc_2").to_pylist()
lista = [f for f in p2 if f["nombre"] and any(p in f["nombre"].upper() for p in CERTIFICADO)]
nombres = sorted({f["nombre"] for f in lista})
print("  productos:", nombres, flush=True)
productos = pa.table({"id": pa.array([f["id"] for f in lista], pa.int64()), "producto": pa.array([nombres.index(f["nombre"]) for f in lista], pa.int8())})

def polizas(t):
    pos = pc.index_in(entero(t["pro_dcoid"]), value_set=productos["id"].combine_chunks())
    ok = pc.is_valid(pos)
    llave = pc.binary_join_element_wise(texto(t["operationpk"]), texto(t["agregatedobjectid"]), "-")
    return pa.table({"id": llave.filter(ok), "producto": productos["producto"].take(pos.filter(ok))})
universo = unicos(leer(SILVER, f"{INTER}/pc_1", ["operationpk", "agregatedobjectid", "pro_dcoid"], polizas, "pc_1"))

def de_junio(t):
    llave = pc.binary_join_element_wise(texto(t["cor_id"]), texto(t["agregatedpolicyid"]), "-")
    pos = pc.index_in(llave, value_set=universo["id"].combine_chunks())
    fecha = pc.utf8_slice_codeunits(pc.cast(t["ro_date"], pa.string()), 0, 10)
    ok = pc.and_(pc.is_valid(pos), pc.fill_null(pc.greater_equal(fecha, INICIO), False))
    return pa.table({"id": entero(t["operationid"]).filter(ok), "producto": universo["producto"].take(pos.filter(ok))})
nivel = unicos(bronce("reinsuranceoperation", ["cor_id", "operationid", "agregatedpolicyid", "ro_date"], de_junio))
del universo
contratos = bronce("ri_reinsurancecontract", ["rcid"], lambda t: pa.table({"id": entero(t["rcid"])}))["id"].combine_chunks()
nivel = unicos(bronce("reinsuranceoperationgroupinfo", ["operationid", "reinsurancegroupinfoid"], heredar("operationid", "reinsurancegroupinfoid", nivel)))
base = heredar("reinsurancegroupinfoid", "reinopercomponentid", nivel)
nivel = unicos(bronce("reinsuranceoperationcomponent", ["reinsurancegroupinfoid", "reinopercomponentid", "contractid"],
                      lambda t: base(t.filter(pc.is_in(entero(t["contractid"]), value_set=contratos)))))
nivel = unicos(bronce("reinsuranceoperationdetail", ["reinopercomponentid", "reinsuranceoperationdetailid"], heredar("reinopercomponentid", "reinsuranceoperationdetailid", nivel)))

def primas(t):
    nombre = pc.utf8_upper(t["ropp_name"])
    ok = pc.and_(pc.is_in(nombre, value_set=pa.array(["PRICEDIDA", "PRICEDIDAIND"])), pc.is_valid(t["ropp_value"]))
    t, nombre = t.filter(ok), nombre.filter(ok)
    valor = pc.cast(pc.cast(t["ropp_value"], pa.string()), pa.float64())
    return pa.table({"id": entero(t["rod_id"]), "individual": pc.equal(nombre, "PRICEDIDAIND"), "valor": valor})
prop = bronce("reinsuranceoperationproperty", ["rod_id", "ropp_name", "ropp_value"], primas)
pos = pc.index_in(prop["id"], value_set=nivel["id"].combine_chunks())
ok = pc.is_valid(pos)
prop, producto = prop.filter(ok), nivel["producto"].take(pos.filter(ok))
prop = prop.append_column("producto", producto)
del nivel, pos, ok, producto
prop = unicos(prop).select(["producto", "valor"])
prop = prop.set_column(1, "valor", pc.cast(prop["valor"], pa.decimal128(38, 10)))
print("\n=== JUNIO: PRIMA CEDIDA DEL BRONCE, cada detalle una sola vez ===")
for f in prop.group_by("producto").aggregate([("valor", "sum"), ("valor", "count")]).sort_by("producto").to_pylist():
    nombre, total = nombres[f["producto"]], f["valor_sum"].quantize(Decimal("0.01"))
    print(f"{nombre} | detalles {f['valor_count']} | prima {total}")
    for patron, valor in CERTIFICADO.items():
        if patron in nombre.upper():
            print(f"     Certificado: {valor} | diferencia {total - Decimal(valor)}")
