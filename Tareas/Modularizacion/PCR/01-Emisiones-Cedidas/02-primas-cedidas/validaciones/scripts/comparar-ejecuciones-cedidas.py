import json
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal

AMBIENTE = sys.argv[1] if len(sys.argv) > 1 else "dev"
BUCKET = f"niif-{AMBIENTE}-assets"
PREFIJO = "primas-cedidas/"
CERTIFICADO_SIN_PYMES = Decimal("38180458931.44")
INICIO_MODULARIZACION = datetime(2026, 12, 16, 15, 28, tzinfo=timezone(timedelta(hours=-5)))
BOGOTA = timezone(timedelta(hours=-5))
PASOS = ["pc_1", "pc_3", "pc_6", "pc_7", "pc_8", "pc_12", "pc_13", "primas_cedidas"]
ENTRADAS = ["contextoperation", "coveragedco", "cobertura", "stri_reinsurancekind", "silver_satelites"]


def aws(*argumentos):
    respuesta = subprocess.run(["aws", *argumentos], capture_output=True)
    if respuesta.returncode:
        raise SystemExit(respuesta.stderr.decode("utf-8", "replace"))
    return respuesta.stdout.decode("utf-8-sig")


def leer(llave):
    return json.loads(aws("s3", "cp", f"s3://{BUCKET}/{llave}", "-"))


def pesos(valor):
    texto = f"{valor:,.2f}"
    return texto.replace(",", "_").replace(".", ",").replace("_", ".")


def numero(valor):
    return Decimal(str(valor or 0))


def fecha(texto):
    return datetime.fromisoformat(texto.replace("Z", "+00:00")).astimezone(BOGOTA)


def listar():
    paginas = aws(
        "s3api", "list-objects-v2", "--bucket", BUCKET, "--prefix", PREFIJO,
        "--query", "Contents[].Key", "--output", "json",
    )
    return json.loads(paginas) or []


def mostrar_ejecuciones(llaves):
    ejecuciones = [leer(k) for k in llaves if k.endswith("/resultado_silver.json")]
    ejecuciones.sort(key=lambda e: fecha(e["fecha_utc"]))
    print(f"CEDIDAS {AMBIENTE.upper()} 202606, SILVER POR EJECUCION (hora de Bogota)")
    for posicion, ejecucion in enumerate(ejecuciones, 1):
        momento = fecha(ejecucion["fecha_utc"])
        etapa = "ANTES DE MODULARIZAR" if momento < INICIO_MODULARIZACION else "DESPUES"
        ramos = defaultdict(lambda: [0, Decimal(0)])
        for fila in ejecucion.get("certificacion", []):
            clave = f"{fila.get('cod_ramo_contable')} {fila.get('nom_ramo_contable')}"
            ramos[clave][0] += int(fila["registros"])
            ramos[clave][1] += numero(fila["prima_cedida"])
        total = sum((r[1] for r in ramos.values()), Decimal(0))
        conteos = ejecucion.get("conteos_intermedios", {})
        print()
        print(f"[{posicion}] {momento:%Y-%m-%d %H:%M} | {etapa} | {ejecucion['id_ejecucion']}")
        print(f"    periodo {ejecucion['periodo_negocio']} | lote {ejecucion['lote_cargue_id']} | emisiones {ejecucion.get('ready_emisiones')}")
        print(f"    prima cedida {pesos(total)} | menos certificado {pesos(total - CERTIFICADO_SIN_PYMES)}")
        print("    filas: " + " | ".join(f"{p} {conteos.get(p, '-')}" for p in PASOS))
        for clave, (filas, prima) in sorted(ramos.items()):
            print(f"      {clave[:45]:<45} {filas:>9} {pesos(prima):>24}")


def mostrar_configuraciones(llaves):
    print()
    print("DE DONDE LEIA LA PREPARACION DE REUTILIZABLES")
    configuraciones = [
        k for k in llaves
        if k.startswith(f"{PREFIJO}config_preparacion_reutilizables_emisiones") and k.endswith(".json")
    ]
    for llave in configuraciones:
        entradas = leer(llave).get("entradas", {})
        print()
        print(llave)
        for nombre in ENTRADAS:
            print(f"    {nombre}: {json.dumps(entradas.get(nombre), ensure_ascii=False)}")


if __name__ == "__main__":
    objetos = listar()
    mostrar_ejecuciones(objetos)
    mostrar_configuraciones(objetos)
