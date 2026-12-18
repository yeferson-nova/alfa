import json
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import boto3
from boto3.dynamodb.types import TypeDeserializer, TypeSerializer

TABLE = "niif-dev-cnf-mallas"
REGION = "us-east-1"
ORIGIN = "CARGA_CONFIGURACION_PCR"
FLOWS = {"emisiones": ("1", "2", "3"), "cedidas": ("4",), "todo": ("1", "2", "3", "4")}
ROWS_DIR = Path(__file__).resolve().parent / "filas"
USAGE = """Uso:
  python3 cargar-cnf-mallas.py simular  emisiones|cedidas|todo
  python3 cargar-cnf-mallas.py aplicar  emisiones|cedidas|todo
  python3 cargar-cnf-mallas.py revertir CARPETA_DEL_RESPALDO"""
MAX_SHOWN = 8

client = boto3.client("dynamodb", region_name=REGION)
decode = TypeDeserializer().deserialize
encode = TypeSerializer().serialize


def key_of(pk, sk):
    return {"PK": {"S": pk}, "SK": {"S": sk}}


def read_raw(pk, sk):
    return client.get_item(TableName=TABLE, Key=key_of(pk, sk), ConsistentRead=True).get("Item")


def to_python(raw):
    return {name: decode(value) for name, value in raw.items()} if raw else None


def load_changes(flow):
    files = [path for path in sorted(ROWS_DIR.glob("*.json")) if path.name[0] in FLOWS[flow]]
    changes = [json.loads(path.read_text(encoding="utf-8"), parse_float=Decimal) for path in files]
    if not changes or any(change["tabla"] != TABLE for change in changes):
        sys.exit("Los archivos de filas no corresponden a " + TABLE)
    return changes


def merged(current, change):
    row = {**(current or {"PK": change["PK"], "SK": change["SK"]}), **change["asignar"]}
    for name in change["quitar"]:
        row.pop(name, None)
    return row


def differences(before, after, path=""):
    if isinstance(before, dict) and isinstance(after, dict):
        for name in sorted({*before, *after}):
            where = f"{path}/{name}"
            if name not in before:
                yield f"agrega {where}"
            elif name not in after:
                yield f"quita  {where}"
            else:
                yield from differences(before[name], after[name], where)
    elif isinstance(before, list) and isinstance(after, list) and len(before) == len(after):
        for index, (left, right) in enumerate(zip(before, after)):
            yield from differences(left, right, f"{path}[{index}]")
    elif before != after:
        yield f"cambia {path}"


def show(change, current, row):
    found = list(differences(current or {}, row))
    state = "fila nueva" if current is None else f"{len(found)} diferencias"
    print(f"{change['PK']} / {change['SK']}: {state}")
    for line in found[:MAX_SHOWN]:
        print("    " + line)
    if len(found) > MAX_SHOWN:
        print(f"    y {len(found) - MAX_SHOWN} mas")
    return bool(found)


def back_up(changes, raws):
    folder = Path.home() / f"respaldo-cnf-mallas-dev-{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}"
    folder.mkdir()
    for number, (change, raw) in enumerate(zip(changes, raws), 1):
        content = {"PK": change["PK"], "SK": change["SK"], "item": raw}
        (folder / f"{number:02d}.json").write_text(json.dumps(content, ensure_ascii=False), encoding="utf-8")
    print(f"Respaldo: {folder}")
    return folder


def write(change, raw, row):
    stamp = f"{datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}"
    item = {name: encode(value) for name, value in {
        **row, "fechaActualizacion": stamp, "origenActualizacion": ORIGIN,
    }.items()}
    request = {"TableName": TABLE, "Item": item}
    if raw is None:
        request["ConditionExpression"] = "attribute_not_exists(PK)"
    elif "fechaActualizacion" in raw:
        request["ConditionExpression"] = "fechaActualizacion = :previa"
        request["ExpressionAttributeValues"] = {":previa": raw["fechaActualizacion"]}
    else:
        request["ConditionExpression"] = "attribute_exists(PK) AND attribute_not_exists(fechaActualizacion)"
    client.put_item(**request)
    return to_python(read_raw(change["PK"], change["SK"])) == to_python(item)


def run(action, flow):
    changes = load_changes(flow)
    raws = [read_raw(change["PK"], change["SK"]) for change in changes]
    rows = [merged(to_python(raw), change) for raw, change in zip(raws, changes)]
    pending = [show(change, to_python(raw), row) for change, raw, row in zip(changes, raws, rows)]
    if action == "simular":
        print(f"\nSimulacion: {sum(pending)} de {len(changes)} filas cambiarian. No se escribio nada.")
        return
    if not any(pending):
        print("\nNo hay nada que cambiar.")
        return
    folder = back_up(changes, raws)
    for change, raw, row, changed in zip(changes, raws, rows, pending):
        if changed:
            correct = write(change, raw, row)
            print(f"{'OK   ' if correct else 'FALLA'} {change['PK']} / {change['SK']}")
            if not correct:
                sys.exit(f"Se detiene. Para volver atras: python3 cargar-cnf-mallas.py revertir {folder}")
    print(f"\nListo. Para volver atras: python3 cargar-cnf-mallas.py revertir {folder}")


def revert(folder):
    files = sorted(Path(folder).glob("*.json"))
    if not files:
        sys.exit("La carpeta no tiene respaldo")
    for path in files:
        saved = json.loads(path.read_text(encoding="utf-8"))
        if saved["item"] is None:
            client.delete_item(TableName=TABLE, Key=key_of(saved["PK"], saved["SK"]))
        else:
            client.put_item(TableName=TABLE, Item=saved["item"])
        correct = to_python(read_raw(saved["PK"], saved["SK"])) == to_python(saved["item"])
        print(f"{'OK   ' if correct else 'FALLA'} {saved['PK']} / {saved['SK']}")


def main(arguments):
    if len(arguments) == 2 and arguments[0] in ("simular", "aplicar") and arguments[1] in FLOWS:
        run(*arguments)
    elif len(arguments) == 2 and arguments[0] == "revertir" and os.path.isdir(arguments[1]):
        revert(arguments[1])
    else:
        sys.exit(USAGE)


if __name__ == "__main__":
    main(sys.argv[1:])
