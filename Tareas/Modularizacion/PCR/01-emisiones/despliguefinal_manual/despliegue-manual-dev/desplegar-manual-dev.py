import hashlib
import io
import json
import sys
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import boto3

REGION = "us-east-1"
ASSETS = "niif-dev-assets"
HERE = Path(__file__).resolve().parent
MANIFEST = json.loads((HERE / "contenido.json").read_text(encoding="utf-8"))
EXTRA = "--extra-py-files"
ACTIVE = {"STARTING", "RUNNING", "STOPPING", "WAITING"}
USAGE = """Uso:
  python3 desplegar-manual-dev.py simular
  python3 desplegar-manual-dev.py aplicar
  python3 desplegar-manual-dev.py revertir CARPETA_DEL_RESPALDO"""

s3 = boto3.client("s3", region_name=REGION)
glue = boto3.client("glue", region_name=REGION)


def sha(content):
    return hashlib.sha256(content).hexdigest()


def text_sha(content):
    return sha(content.replace(b"\r\n", b"\n"))


def read(key):
    return s3.get_object(Bucket=ASSETS, Key=key)["Body"].read()


def package_key(jobs):
    found = set()
    for job in jobs:
        arguments = glue.get_job(JobName=job)["Job"].get("DefaultArguments", {})
        routes = [route.strip() for route in arguments.get(EXTRA, "").split(",") if route.strip()]
        if len(routes) != 1 or not routes[0].startswith(f"s3://{ASSETS}/"):
            sys.exit(f"{job}: {EXTRA} no apunta a un solo paquete de {ASSETS}; no se toca nada.")
        found.add(routes[0].split(f"{ASSETS}/", 1)[1])
    if len(found) != 1:
        sys.exit(f"Los jobs {jobs} usan paquetes distintos {sorted(found)}; no se toca nada.")
    return found.pop()


def python_files(content):
    with zipfile.ZipFile(io.BytesIO(content)) as package:
        return {name: text_sha(package.read(name)) for name in package.namelist()
                if name.endswith(".py") and "__pycache__" not in name}


def review_package(name, entry, current):
    key = package_key(entry["jobs"])
    new = (HERE / "archivos" / name).read_bytes()
    deployed_bytes = read(key)
    deployed, wanted = python_files(deployed_bytes), python_files(new)
    known = entry["base"]
    strange = sorted(path for path, value in deployed.items()
                     if path in wanted and value not in (wanted[path], known.get(path)))
    extra = sorted(path for path in deployed if path not in wanted)
    changed = sorted(path for path, value in wanted.items() if deployed.get(path) != value)
    print(f"{key}: {len(changed)} archivos de codigo cambian")
    for path in changed:
        print("    " + path)
    for path in strange:
        current.append(f"{key}: {path} no es ni el codigo anterior ni el nuevo")
    for path in extra:
        current.append(f"{key}: trae {path}, que no esta en el paquete nuevo")
    return key, new, deployed_bytes, bool(changed)


def review_json(name, entry, current):
    key, new, deployed = entry["key"], (HERE / "archivos" / name).read_bytes(), read(entry["key"])
    same = json.loads(deployed.decode("utf-8-sig")) == json.loads(new.decode("utf-8"))
    print(f"{key}: {'igual' if same else 'cambia'}")
    if not same and json_sha(deployed) != entry["base"]:
        current.append(f"{key}: el JSON publicado no es ni el anterior ni el nuevo")
    return key, new, deployed, not same


def json_sha(content):
    return sha(json.dumps(json.loads(content.decode("utf-8-sig")), sort_keys=True).encode("utf-8"))


def running():
    jobs = sorted({job for entry in MANIFEST["paquetes"].values() for job in entry["jobs"]})
    return [job for job in jobs
            if any(run["JobRunState"] in ACTIVE for run in glue.get_job_runs(JobName=job, MaxResults=25)["JobRuns"])]


def review():
    doubts = []
    plan = [review_package(name, entry, doubts) for name, entry in MANIFEST["paquetes"].items()]
    plan += [review_json(name, entry, doubts) for name, entry in MANIFEST["json"].items()]
    busy = running()
    for doubt in doubts:
        print("REVISAR  " + doubt)
    for job in busy:
        print(f"EN USO   {job}: hay una ejecucion activa")
    return plan, doubts, busy


def upload(key, content):
    s3.put_object(Bucket=ASSETS, Key=key, Body=content)
    correct = sha(read(key)) == sha(content)
    print(f"{'OK   ' if correct else 'FALLA'} {key}")
    return correct


def apply():
    plan, doubts, busy = review()
    if doubts or busy:
        sys.exit("\nNo se subio nada: hay puntos en REVISAR o EN USO.")
    pending = [item for item in plan if item[3]]
    if not pending:
        print("\nNo hay nada que subir.")
        return
    folder = Path.home() / f"respaldo-despliegue-dev-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    folder.mkdir()
    saved = {}
    for number, (key, _, deployed, _) in enumerate(pending, 1):
        (folder / f"{number:02d}").write_bytes(deployed)
        saved[f"{number:02d}"] = key
    (folder / "indice.json").write_text(json.dumps(saved), encoding="utf-8")
    print(f"\nRespaldo: {folder}")
    back = f"python3 desplegar-manual-dev.py revertir {folder}"
    for key, new, _, _ in pending:
        if not upload(key, new):
            sys.exit(f"Se detiene. Para volver atras: {back}")
    print(f"\nListo. Para volver atras: {back}")


def revert(folder):
    for name, key in json.loads((folder / "indice.json").read_text(encoding="utf-8")).items():
        upload(key, (folder / name).read_bytes())


def main(arguments):
    if arguments == ["simular"]:
        _, doubts, busy = review()
        print(f"\nSimulacion: no se subio nada. {len(doubts)} puntos por revisar, {len(busy)} jobs en uso.")
    elif arguments == ["aplicar"]:
        apply()
    elif len(arguments) == 2 and arguments[0] == "revertir" and (Path(arguments[1]) / "indice.json").is_file():
        revert(Path(arguments[1]))
    else:
        sys.exit(USAGE)


if __name__ == "__main__":
    main(sys.argv[1:])
