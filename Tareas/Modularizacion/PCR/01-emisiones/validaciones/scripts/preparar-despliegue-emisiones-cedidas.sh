#!/usr/bin/env bash
# Prepara y valida el ambiente para ejecutar Emisiones y Primas Cedidas, usando verificar-despliegue-emisiones-cedidas.sh.
#   bash preparar-despliegue-emisiones-cedidas.sh <dev|qa|prd> preparar [simular|aplicar] [opciones]
#       valida huellas, cnf-mallas del zip y el despliegue; si el despliegue (IaC, jobs, codigo, permisos) no esta bien, se detiene
#       sin escribir; si esta bien, corrige lo conocido (cnf-mallas, lotes de Cedidas en la ruta anterior y en el Bronce propio, Pymes, Gold con tipos
#       incompatibles o con el mismo periodo ya cargado, solo con --vaciar-gold) y deja programadas Emisiones y Cedidas.
#       Por defecto simula; aplicar escribe con respaldo.
#   bash preparar-despliegue-emisiones-cedidas.sh <dev|qa|prd> validar [opciones]
#       solo lectura: huellas, cnf-mallas, despliegue, programacion, horarios y estado; junta todas las salidas en un zip.
# Opciones: --periodo AAAAMM --emisiones AAAA-MM-DDTHH:MM --cedidas AAAA-MM-DDTHH:MM (hora de Bogota) --vaciar-gold --sin-programar
# En prd, sin opciones: periodo 202606, Emisiones 2026-12-23T22:00 y Cedidas 2026-12-24T19:00.
set -uo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

HUELLA_VERIFICAR="a8ac2cc52485c97adb13ad16069b5fea4f1707d37b910c608f3707c19301a862"
declare -A HUELLA_ZIP=(
  [prd]="67d516dbb3e3e1b88be36bb43df60435fcbec78c18f4df71449ed90adc67c34e"
  [qa]="2b63d2708633398a571f311a5e6c1ab1a3cb405b5dcb92835359482a78c0d2a1"
  [dev]="602f819fb26a0ffe32860777f86668795903bb3a444ed9dc7cfec47dca7c8f34"
)
USO="uso: bash preparar-despliegue-emisiones-cedidas.sh <dev|qa|prd> <preparar [simular|aplicar] | validar> [--periodo AAAAMM] [--emisiones AAAA-MM-DDTHH:MM] [--cedidas AAAA-MM-DDTHH:MM] [--vaciar-gold] [--sin-programar]"

AMBIENTE="${1:-}"
MODO="${2:-}"
shift 2 2>/dev/null || { echo "$USO"; exit 1; }
ESCRIBE="simular"
if [ "$MODO" = "preparar" ] && [ "${1:-}" = "simular" -o "${1:-}" = "aplicar" ]; then ESCRIBE="$1"; shift; fi
PERIODO="" FECHA_EMISIONES="" FECHA_CEDIDAS="" VACIAR_GOLD="no" PROGRAMAR="si"
if [ "$AMBIENTE" = "prd" ]; then PERIODO="202606" FECHA_EMISIONES="2026-12-23T22:00" FECHA_CEDIDAS="2026-12-24T19:00"; fi
while [ $# -gt 0 ]; do
  case "$1" in
    --periodo) PERIODO="${2:-}"; shift 2 ;;
    --emisiones) FECHA_EMISIONES="${2:-}"; shift 2 ;;
    --cedidas) FECHA_CEDIDAS="${2:-}"; shift 2 ;;
    --vaciar-gold) VACIAR_GOLD="si"; shift ;;
    --sin-programar) PROGRAMAR="no"; shift ;;
    *) echo "$USO"; exit 1 ;;
  esac
done
case "$AMBIENTE" in dev|qa|prd) ;; *) echo "$USO"; exit 1 ;; esac
case "$MODO" in preparar|validar) ;; *) echo "$USO"; exit 1 ;; esac
if [ "$PROGRAMAR" = "si" ] && [ -z "$PERIODO$FECHA_EMISIONES$FECHA_CEDIDAS" ]; then
  PROGRAMAR="no"
  echo "Sin --periodo, --emisiones ni --cedidas: no se revisa ni se escribe la programacion"
fi
if [ "$PROGRAMAR" = "si" ]; then
  [[ "$PERIODO" =~ ^20[0-9]{2}(0[1-9]|1[0-2])$ ]] || { echo "Falta --periodo AAAAMM (o usar --sin-programar)"; exit 1; }
  for f in "$FECHA_EMISIONES" "$FECHA_CEDIDAS"; do
    [[ "$f" =~ ^20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]$ ]] || { echo "Faltan --emisiones y --cedidas con formato AAAA-MM-DDTHH:MM (o usar --sin-programar)"; exit 1; }
  done
fi

BASE="$PWD"
SCRIPTS="$(cd "$(dirname "$0")" && pwd)"
VERIFICAR="$SCRIPTS/verificar-despliegue-emisiones-cedidas.sh"
ZIP="$BASE/cnf-mallas-$AMBIENTE.zip"
MARCA=$(date +%Y%m%d-%H%M%S)
OUT="$BASE/preparar-despliegue-$AMBIENTE-$MODO-$MARCA.txt"
TMP=$(mktemp -d)
touch "$TMP/inicio"
trap 'rm -rf "$TMP"' EXIT

if ! aws glue get-job --job-name "niif-$AMBIENTE-extraccion-estandar-emisiones" --query 'Job.Name' --output text >/dev/null 2>&1; then
  echo "No existe niif-$AMBIENTE-extraccion-estandar-emisiones en esta cuenta: este CloudShell no es del ambiente $AMBIENTE"
  exit 1
fi
exec > >(sed -u -E 's/(^|[^0-9])[0-9]{12}([^0-9]|$)/\1************\2/g' | tee "$OUT") 2>&1

FALLAS=()
fase() { printf '\n======== %s\n' "$1"; }
ok() { echo "  OK     $1"; }
falta() { echo "  FALTA  $1"; FALLAS+=("$1"); }
aviso() { echo "  AVISO  $1"; }

empaquetar() {
  local zip_salidas="$BASE/despliegue-$AMBIENTE-$MODO-$MARCA.zip"
  ( cd "$BASE" && find . -maxdepth 1 -newer "$TMP/inicio" \( -name 'verificar-despliegue-*.txt' -o -name 'preparar-despliegue-*.txt' \) -print \
      | sed 's|^\./||' | zip -q "$zip_salidas" -@ ) && echo "Salidas juntas en $zip_salidas"
}

terminar() {
  local codigo="$1" texto="$2"
  fase "Resultado"
  echo "  $texto"
  for f in "${FALLAS[@]}"; do echo "  FALTA  $f"; done
  echo "Salida guardada en $OUT"
  sleep 1
  empaquetar
  exit "$codigo"
}

ejecutar_verificar() {
  local modo="$1" destino="$2"
  ( cd "$BASE" && bash "$VERIFICAR" "$AMBIENTE" "$modo" ) > "$destino" 2>&1
  sed -n '/^== Resumen/,$p' "$destino" | grep -v '^Salida guardada' | sed 's/^/  /'
}

faltas_de() {
  sed -n '/^== Resumen/,$p' "$1" | grep '^  FALTA  ' | sed 's/^  FALTA  //'
}

clasificar() {
  python3 - "$1" <<'EOF'
import re, sys
for linea in open(sys.argv[1], encoding="utf-8"):
    texto = linea.rstrip("\n")
    if not texto:
        continue
    gold = re.search(r"reparar gold (pcr_vida|generales|satelites|primas_cedidas)", texto)
    if gold:
        tipo = "GOLD:" + gold.group(1)
    elif "contratos de Emisiones" in texto or "S3 tiene la version" in texto:
        tipo = "EJECUCION"
    elif "cnf-mallas" in texto:
        tipo = "CNF"
    elif "mezcladas" in texto or "Conflicting directory" in texto:
        tipo = "LOTE"
    elif "Pymes" in texto:
        tipo = "PYMES"
    elif "idEjecucion ni loteCargueId" in texto:
        tipo = "PROGRAMACION"
    else:
        tipo = "DESPLIEGUE"
    print(f"{tipo}\t{texto}")
EOF
}

reparar() {
  local accion="$1" caso="${2:-}" salida="$TMP/reparar-$1${2:+-$2}.txt"
  local argumentos=(reparar "$accion")
  [ -n "$caso" ] && argumentos+=("$caso")
  ( cd "$BASE" && bash "$VERIFICAR" "$AMBIENTE" "${argumentos[@]}" simular ) > "$salida" 2>&1
  grep -v '^Salida guardada\|^Verificacion ambiente' "$salida" | sed 's/^/    /'
  if grep -q 'Nada que reparar' "$salida"; then ok "$accion${caso:+ $caso}: nada que reparar"; return; fi
  if [ "$ESCRIBE" != "aplicar" ] && grep -q 'cargar cnf-mallas' "$salida"; then aviso "$accion${caso:+ $caso}: se revisa despues de cargar cnf-mallas (con aplicar)"; return; fi
  if ! grep -q '^Simulacion' "$salida"; then falta "$accion${caso:+ $caso}: la simulacion no termino (ver la salida arriba)"; return; fi
  if [ "$ESCRIBE" != "aplicar" ]; then aviso "$accion${caso:+ $caso}: se corrige con aplicar"; return; fi
  ( cd "$BASE" && bash "$VERIFICAR" "$AMBIENTE" "${argumentos[@]}" aplicar ) > "$salida" 2>&1
  grep -v '^Salida guardada\|^Verificacion ambiente' "$salida" | sed 's/^/    /'
  if grep -q '^Escrito\|^Copiados y verificados\|Gold vaciado' "$salida"; then ok "$accion${caso:+ $caso}: corregido con respaldo"
  else falta "$accion${caso:+ $caso}: no se pudo corregir (ver la salida arriba)"; fi
}

programacion() {
  python3 - "$AMBIENTE" "$1" "$PERIODO" "$FECHA_EMISIONES" "$FECHA_CEDIDAS" "$BASE" <<'EOF'
import json, sys, time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
import boto3

ENV, ACCION, PERIODO, FECHA_EMISIONES, FECHA_CEDIDAS, BASE = sys.argv[1:7]
ZONA = "America/Bogota"
TABLA = f"niif-{ENV}-prg-programaciones"
GRUPO = f"niif-{ENV}-programacion-configuradores"
CONFIGURADORA = f"niif-{ENV}-configuration-general"
DURACION_EMISIONES = timedelta(hours=4)
MALLAS = {"EMISIONES": FECHA_EMISIONES, "PRIMAS_CEDIDAS": FECHA_CEDIDAS}
tabla = boto3.resource("dynamodb").Table(TABLA)
horarios = boto3.client("scheduler")
fallas = []


def marca(texto, ok=True, es_aviso=False):
    print(("  AVISO  " if es_aviso else "  OK     " if ok else "  FALTA  ") + texto)
    if not ok and not es_aviso:
        fallas.append(texto)


def momento(fecha):
    return datetime.strptime(fecha, "%Y-%m-%dT%H:%M").replace(tzinfo=ZoneInfo(ZONA))


def deseado(malla, fecha):
    hora = momento(fecha)
    return {
        "codigoMalla": malla,
        "activo": True,
        "periodoNegocio": PERIODO,
        "scheduleExpression": f"at({fecha}:00)",
        "scheduleTimezone": ZONA,
        "scheduleState": "ENABLED",
        "scheduleName": f"niif-{ENV}-{malla.lower().replace('_', '-')}-{PERIODO}-{hora:%Y%m%d-%H%M}",
    }


def horarios_de(malla):
    encontrados = []
    for pagina in horarios.get_paginator("list_schedules").paginate(GroupName=GRUPO):
        for resumen in pagina.get("Schedules", []):
            horario = horarios.get_schedule(GroupName=GRUPO, Name=resumen["Name"])
            try:
                entrada = json.loads(horario.get("Target", {}).get("Input") or "{}")
            except ValueError:
                entrada = {}
            if entrada.get("codigoMalla", malla if horario.get("Description", "").endswith(malla) else None) == malla:
                encontrados.append(horario)
    return encontrados


def revisar_horario(malla, valores):
    try:
        horario = horarios.get_schedule(GroupName=GRUPO, Name=valores["scheduleName"])
    except horarios.exceptions.ResourceNotFoundException:
        return False, "no existe"
    objetivo = horario.get("Target", {})
    entrada = json.loads(objetivo.get("Input") or "{}")
    problemas = []
    if horario.get("ScheduleExpression") != valores["scheduleExpression"]:
        problemas.append(f"expresion {horario.get('ScheduleExpression')}")
    if horario.get("ScheduleExpressionTimezone") != ZONA:
        problemas.append(f"zona {horario.get('ScheduleExpressionTimezone')}")
    if horario.get("State") != "ENABLED":
        problemas.append(f"estado {horario.get('State')}")
    if objetivo.get("Arn", "").split(":function:")[-1].split(":")[0] != CONFIGURADORA:
        problemas.append(f"llama a {objetivo.get('Arn', '').split(':function:')[-1]}")
    if str(entrada.get("periodoNegocio")) != PERIODO:
        problemas.append(f"periodo {entrada.get('periodoNegocio')}")
    return not problemas, ", ".join(problemas) or "bien"


ahora = datetime.now(ZoneInfo(ZONA))
print(f"  Hora actual en Bogota: {ahora:%Y-%m-%d %H:%M}")
inicio_emisiones, inicio_cedidas = momento(FECHA_EMISIONES), momento(FECHA_CEDIDAS)
marca(f"Emisiones {FECHA_EMISIONES} y Cedidas {FECHA_CEDIDAS} (hora de Bogota) son futuras", inicio_emisiones > ahora and inicio_cedidas > ahora)
marca(f"Cedidas arranca al menos {int(DURACION_EMISIONES.total_seconds() // 3600)} h despues de Emisiones (Emisiones tardo cerca de 4 h en QA)",
      inicio_cedidas >= inicio_emisiones + DURACION_EMISIONES)
items = {}
for malla, fecha in MALLAS.items():
    llave = {"PK": f"PROGRAMACION#{malla}", "SK": "METADATA"}
    item = tabla.get_item(Key=llave, ConsistentRead=True).get("Item")
    valores = deseado(malla, fecha)
    print(f"\n  {malla}: {valores['scheduleExpression']} {ZONA} | periodo {PERIODO} | horario {valores['scheduleName']}")
    if not item:
        marca(f"PROGRAMACION#{malla} no existe en {TABLA}: crearla por la programacion habitual", False)
        continue
    items[malla] = (llave, item, valores)
    cambios = {k: (item.get(k), v) for k, v in valores.items() if item.get(k) != v}
    fijos = [k for k in ("idEjecucion", "loteCargueId") if k in item]
    for campo, (antes, despues) in cambios.items():
        print(f"    {campo}: {json.dumps(antes, default=str)} -> {json.dumps(despues)}")
    for campo in fijos:
        print(f"    {campo}: {item[campo]} -> (se quita)")
    print(f"    scheduleEstado: {item.get('scheduleEstado')}")
    otros = [h for h in horarios_de(malla) if h["Name"] != valores["scheduleName"] and h.get("State") == "ENABLED"]
    for h in otros:
        print(f"    horario activo {h['Name']} | {h.get('ScheduleExpression')} {h.get('ScheduleExpressionTimezone')}")
    marca(f"{malla}: sin otro horario activo en {GRUPO} (si existe, la malla se ejecutaria dos veces)", not otros)
    if ACCION == "validar":
        marca(f"{malla}: la programacion tiene la fecha, el periodo y el horario esperados", not cambios and not fijos)
        marca(f"{malla}: scheduleEstado PROGRAMADO", item.get("scheduleEstado") == "PROGRAMADO")
        bien, detalle = revisar_horario(malla, valores)
        marca(f"{malla}: horario {valores['scheduleName']} activo, en {ZONA}, periodo {PERIODO}, llama a {CONFIGURADORA} ({detalle})", bien)

if ACCION in ("simular", "aplicar") and len(items) == len(MALLAS) and not fallas:
    if ACCION == "simular":
        print("\n  Simulacion: no se escribio nada en la programacion")
    else:
        for malla, (llave, item, valores) in items.items():
            respaldo = f"{BASE}/respaldo-programacion-{ENV}-{malla.lower()}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json"
            with open(respaldo, "w", encoding="utf-8") as archivo:
                json.dump(item, archivo, default=str, indent=1, ensure_ascii=False)
            nombres = {f"#{k}": k for k in valores}
            sets = [f"#{k} = :{k}" for k in valores] + ["#scheduleEstado = :pendiente"]
            nombres["#scheduleEstado"] = "scheduleEstado"
            quitar = [k for k in ("idEjecucion", "loteCargueId") if k in item]
            nombres.update({f"#{k}": k for k in quitar})
            expresion = "SET " + ", ".join(sets) + (" REMOVE " + ", ".join(f"#{k}" for k in quitar) if quitar else "")
            tabla.update_item(Key=llave, UpdateExpression=expresion, ConditionExpression="attribute_exists(PK)",
                              ExpressionAttributeNames=nombres,
                              ExpressionAttributeValues={**{f":{k}": v for k, v in valores.items()}, ":pendiente": "PENDIENTE"})
            print(f"  Escrito PROGRAMACION#{malla} (respaldo {respaldo})")
        time.sleep(5)
        for malla, (llave, item, valores) in items.items():
            estado, bien, detalle = None, False, "no existe"
            for _ in range(24):
                estado = tabla.get_item(Key=llave, ConsistentRead=True)["Item"].get("scheduleEstado")
                bien, detalle = revisar_horario(malla, valores)
                if estado == "PROGRAMADO" and bien:
                    break
                time.sleep(5)
            marca(f"{malla}: niif-{ENV}-manager-configuration lo marco PROGRAMADO ({estado})", estado == "PROGRAMADO")
            marca(f"{malla}: horario {valores['scheduleName']} activo, en {ZONA}, periodo {PERIODO}, llama a {CONFIGURADORA} ({detalle})", bien)
elif ACCION in ("simular", "aplicar"):
    print("\n  No se escribe la programacion: corregir primero lo marcado como FALTA")
sys.exit(1 if fallas else 0)
EOF
}

controles_gold() {
  python3 - "$AMBIENTE" "$PERIODO" "$1" <<'EOF'
import json, sys
import boto3
ENV, PERIODO, MISMO_PERIODO = sys.argv[1], sys.argv[2], sys.argv[3]
mismo_periodo = []
s3 = boto3.client("s3")
for caso in ("pcr_vida", "generales", "satelites", "primas_cedidas"):
    key = f"niif/_control_scd/scd_{caso}/periodo_activo.json"
    try:
        control = json.loads(s3.get_object(Bucket=f"alfa-datalake-{ENV}-gold", Key=key)["Body"].read())
    except Exception:
        print(f"  OK     {caso}: sin control de periodo; el SCD hace primera carga")
        continue
    periodo = str(control.get("periodo_negocio"))
    texto = f"{caso}: el Gold tiene el periodo {periodo}, lote {control.get('lote_cargue_id')}"
    if PERIODO and periodo == PERIODO:
        print(f"  FALTA  {texto}: es el mismo periodo que se va a ejecutar; el SCD compararia contra lo ya cargado y se detiene"
              f" con SCD_APAGADO_MASIVO si la fuente cambio las llaves. Se carga en blanco con --vaciar-gold (respaldo en respaldo_scd/)")
        mismo_periodo.append(caso)
    else:
        print(f"  OK     {texto}: otro periodo, el SCD cambia de periodo sin freno")
with open(MISMO_PERIODO, "w", encoding="utf-8", newline="\n") as salida:
    salida.write("".join(f"{caso}\n" for caso in mismo_periodo))
EOF
}

echo "Preparacion del ambiente $AMBIENTE, modo $MODO$([ "$MODO" = "preparar" ] && echo " $ESCRIBE"). Hora UTC: $(date -u '+%Y-%m-%d %H:%M:%S')"
[ "$PROGRAMAR" = "si" ] && echo "Programacion pedida: periodo $PERIODO | Emisiones $FECHA_EMISIONES | Cedidas $FECHA_CEDIDAS (hora de Bogota)"

fase "1. Archivos y huellas"
if [ -f "$VERIFICAR" ] && [ "$(sha256sum "$VERIFICAR" | cut -d' ' -f1)" = "$HUELLA_VERIFICAR" ]; then ok "verificar-despliegue-emisiones-cedidas.sh igual al entregado"
else falta "verificar-despliegue-emisiones-cedidas.sh no existe junto a este script o no es el entregado (huella esperada $HUELLA_VERIFICAR)"; fi
if [ -f "$ZIP" ] && [ "$(sha256sum "$ZIP" | cut -d' ' -f1)" = "${HUELLA_ZIP[$AMBIENTE]}" ]; then ok "cnf-mallas-$AMBIENTE.zip igual al entregado"
else falta "cnf-mallas-$AMBIENTE.zip no existe en $BASE o no es el entregado (huella esperada ${HUELLA_ZIP[$AMBIENTE]})"; fi
[ ${#FALLAS[@]} -eq 0 ] || terminar 2 "ARCHIVOS DISTINTOS A LOS ENTREGADOS: no se sigue. Subir los archivos del paquete."

fase "2. Archivos de cnf-mallas del zip"
( cd "$BASE" && rm -rf "cnf-mallas-$AMBIENTE" && unzip -o -q "$ZIP" )
ejecutar_verificar json "$TMP/json.txt"
mapfile -t F_JSON < <(faltas_de "$TMP/json.txt")
for f in "${F_JSON[@]}"; do FALLAS+=("cnf-mallas del zip: $f"); done
[ ${#F_JSON[@]} -eq 0 ] || terminar 2 "LOS ARCHIVOS DE cnf-mallas DEL ZIP NO ESTAN BIEN: no se carga nada."

fase "3. Despliegue completo (IaC, jobs, codigo, Step Functions, permisos, configuracion, tipos)"
ejecutar_verificar verificar "$TMP/verificar-antes.txt"
faltas_de "$TMP/verificar-antes.txt" > "$TMP/faltas-antes.txt"
clasificar "$TMP/faltas-antes.txt" > "$TMP/clases.txt"
mapfile -t DESPLIEGUE < <(awk -F'\t' '$1=="DESPLIEGUE"{print $2}' "$TMP/clases.txt")
mapfile -t GOLDS_TIPOS < <(awk -F'\t' '$1 ~ /^GOLD:/{sub("GOLD:","",$1); print $1}' "$TMP/clases.txt" | sort -u)
echo
echo "  Clasificacion de lo marcado (lo que corrige este script y lo que no):"
if [ -s "$TMP/clases.txt" ]; then sed 's/^/    /' "$TMP/clases.txt"; else echo "    nada marcado"; fi
fase "3.1 Control de periodo de los Gold (freno del SCD)"
controles_gold "$TMP/mismo-periodo.txt"
declare -A MOTIVO_GOLD=()
for c in "${GOLDS_TIPOS[@]}"; do MOTIVO_GOLD[$c]="tipos incompatibles con el Silver nuevo"; done
while read -r c; do
  c="${c%$'\r'}"
  [ -n "$c" ] || continue
  previo="${MOTIVO_GOLD[$c]-}"
  MOTIVO_GOLD[$c]="${previo:+$previo y }periodo $PERIODO ya cargado"
done < "$TMP/mismo-periodo.txt"
mapfile -t GOLDS < <(printf '%s\n' "${!MOTIVO_GOLD[@]}" | grep -v '^$' | sort)

if [ "$MODO" = "validar" ]; then
  for f in "${DESPLIEGUE[@]}"; do FALLAS+=("$f"); done
  for c in "${GOLDS[@]}"; do FALLAS+=("Gold de $c: ${MOTIVO_GOLD[$c]} (se carga en blanco con --vaciar-gold, con aprobacion de negocio)"); done
  if [ "$PROGRAMAR" = "si" ]; then
    fase "4. Programacion y horarios"
    programacion validar || FALLAS+=("programacion o horario distinto a lo pedido (ver seccion 4)")
  fi
  fase "5. Estado de las ultimas ejecuciones"
  ejecutar_verificar estado "$TMP/estado.txt"
  [ ${#FALLAS[@]} -eq 0 ] && terminar 0 "VALIDACION SIN PUNTOS POR REVISAR" || terminar 4 "VALIDACION CON PUNTOS POR REVISAR"
fi

if [ ${#DESPLIEGUE[@]} -gt 0 ]; then
  for f in "${DESPLIEGUE[@]}"; do FALLAS+=("$f"); done
  terminar 2 "EL DESPLIEGUE NO ES CORRECTO (IaC, jobs, codigo o permisos): lo corrige DevOps. No se escribio nada."
fi
if [ ${#GOLDS[@]} -gt 0 ] && [ "$VACIAR_GOLD" != "si" ]; then
  for c in "${GOLDS[@]}"; do FALLAS+=("Gold de $c: ${MOTIVO_GOLD[$c]}"); done
  terminar 3 "HAY GOLD QUE SE DEBE CARGAR EN BLANCO (tipos incompatibles o mismo periodo ya cargado): vaciarlo requiere aprobacion escrita de negocio. Con la aprobacion, volver a ejecutar con --vaciar-gold. No se escribio nada."
fi

fase "4. Cargar cnf-mallas ($ESCRIBE)"
( cd "$BASE/cnf-mallas-$AMBIENTE" && python3 cargar-cnf-mallas.py simular todo ) > "$TMP/cnf.txt" 2>&1
sed 's/^/    /' "$TMP/cnf.txt"
PENDIENTES_CNF=$(sed -n 's/^Simulacion: \([0-9]*\) de .*/\1/p' "$TMP/cnf.txt")
if [ -z "$PENDIENTES_CNF" ]; then falta "cnf-mallas: la simulacion no termino (ver la salida arriba)"
elif [ "$PENDIENTES_CNF" = "0" ]; then ok "cnf-mallas ya tiene lo entregado"
elif [ "$ESCRIBE" != "aplicar" ]; then aviso "cnf-mallas: $PENDIENTES_CNF filas se cargan con aplicar"
else
  ( cd "$BASE/cnf-mallas-$AMBIENTE" && python3 cargar-cnf-mallas.py aplicar todo ) > "$TMP/cnf-aplicar.txt" 2>&1
  sed 's/^/    /' "$TMP/cnf-aplicar.txt"
  grep -q '^Listo\. Para volver atras' "$TMP/cnf-aplicar.txt" && ok "cnf-mallas cargado con respaldo" || falta "cnf-mallas: no se pudo cargar (ver la salida arriba)"
fi

fase "5. Correcciones conocidas ($ESCRIBE)"
echo "  Lotes de Cedidas en la ruta anterior (la remediacion de Emisiones falla con Conflicting directory structures):"
reparar lote-cedidas
echo "  Lotes de ejecuciones anteriores en el Bronce propio de Cedidas (con mas de un lote la remediacion de Cedidas falla con Conflicting directory structures):"
reparar lotes-propios-cedidas
echo "  Pymes (55139) fuera de la programacion de Emisiones:"
reparar pymes
for c in "${GOLDS[@]}"; do
  echo "  Gold de $c, ${MOTIVO_GOLD[$c]} (aprobado con --vaciar-gold; respaldo en respaldo_scd/):"
  reparar gold "$c"
done

if [ "$PROGRAMAR" = "si" ]; then
  fase "6. Programar Emisiones y Cedidas ($ESCRIBE)"
  if [ ${#FALLAS[@]} -gt 0 ]; then echo "  No se programa: hay puntos sin corregir arriba"
  else programacion "$ESCRIBE" || FALLAS+=("programacion: ver seccion 6"); fi
fi

if [ "$ESCRIBE" != "aplicar" ]; then
  [ ${#FALLAS[@]} -eq 0 ] && terminar 0 "SIMULACION LISTA: nada se escribio. Para corregir y programar, volver a ejecutar con aplicar." \
                          || terminar 4 "SIMULACION CON PUNTOS POR REVISAR: nada se escribio."
fi

fase "7. Verificacion final"
ejecutar_verificar verificar "$TMP/verificar-despues.txt"
faltas_de "$TMP/verificar-despues.txt" > "$TMP/faltas-despues.txt"
clasificar "$TMP/faltas-despues.txt" > "$TMP/clases-despues.txt"
mapfile -t QUEDAN < <(awk -F'\t' '$1!="EJECUCION"{print $2}' "$TMP/clases-despues.txt")
mapfile -t AL_EJECUTAR < <(awk -F'\t' '$1=="EJECUCION"{print $2}' "$TMP/clases-despues.txt")
for f in "${AL_EJECUTAR[@]}"; do aviso "se corrige al ejecutar las mallas: $f"; done
for f in "${QUEDAN[@]}"; do FALLAS+=("$f"); done
[ ${#FALLAS[@]} -eq 0 ] && terminar 0 "LISTO PARA EJECUTAR: Emisiones y Cedidas quedan programadas como se pidio." \
                        || terminar 4 "QUEDAN PUNTOS POR REVISAR: enviar el zip de salidas a Desarrollo."
