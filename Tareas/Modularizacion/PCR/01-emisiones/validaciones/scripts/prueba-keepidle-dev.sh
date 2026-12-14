#!/usr/bin/env bash
set -euo pipefail
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1

ACCION="${1:?uso: prueba-keepidle-dev.sh abrir <4.0|5.0> | reabrir | esperar | resultado | borrar}"
JOB=niif-dev-extraccion-estandar-emisiones
IDS="$HOME/prueba_keepidle.ids"
DIR="$HOME/prueba_keepidle"
mkdir -p "$DIR"

estado_sentencia() {
  until [[ "$(aws glue get-statement --session-id "$SID" --id "$1" --query 'Statement.State' --output text)" =~ AVAILABLE|ERROR|CANCELLED ]]; do
    sleep 5; echo -n "."
  done
  echo
  aws glue get-statement --session-id "$SID" --id "$1" --query 'Statement.Output.[Data.TextPlain,ErrorValue]' --output text
}

escribir_codigo() {
  local conexion="$1"
  cat > "$DIR/abrir.py" <<EOF
import socket, struct, time
from pyspark.context import SparkContext
from awsglue.context import GlueContext
sc = SparkContext.getOrCreate(); gc = GlueContext(sc); jvm = sc._jvm
c = gc.extract_jdbc_conf("$conexion"); url = c.get("fullUrl") or c["url"]
jvm.java.lang.Class.forName("oracle.jdbc.OracleDriver")
def campo(clase, nombre):
    try: return str(jvm.java.lang.Class.forName(clase).getField(nombre).get(None))
    except Exception as e: return "NO EXISTE (" + type(e).__name__ + ")"
def limpiar(texto): return str(texto).replace(c["password"], "***")
resto = url.split("@", 1)[-1].lstrip("/")
if "HOST=" in resto.upper():
    import re
    host = re.search(r"HOST\s*=\s*([^)\s]+)", resto, re.I).group(1); puerto = int(re.search(r"PORT\s*=\s*(\d+)", resto, re.I).group(1))
else:
    host, puerto = resto.split("/")[0].split(":")[0], int(resto.split("/")[0].split(":")[1])
ip_oracle = socket.gethostbyname(host)
PROPS = {
    "SIN_KEEPALIVE": {},
    "SOLO_KEEPALIVE": {"oracle.net.keepAlive": "true"},
    "KEEPIDLE_300": {"oracle.net.keepAlive": "true", "oracle.net.TCP_KEEPIDLE": "300",
                     "oracle.net.TCP_KEEPINTERVAL": "60", "oracle.net.TCP_KEEPCOUNT": "5"},
}
def conectar(extra):
    p = jvm.java.util.Properties(); p.setProperty("user", c["user"]); p.setProperty("password", c["password"])
    p.setProperty("oracle.jdbc.ReadTimeout", "60000")
    for k, v in extra.items(): p.setProperty(k, v)
    return jvm.java.sql.DriverManager.getConnection(url, p)
def consulta(cn, sql):
    r = cn.createStatement().executeQuery(sql); r.next(); return r.getString(1)
def ip_de(hexa):
    if len(hexa) == 8:
        return socket.inet_ntoa(struct.pack("<I", int(hexa, 16)))
    return socket.inet_ntoa(struct.pack("<I", int(hexa[24:32], 16)))
def todos_los_sockets():
    out = {}
    for archivo in ("/proc/net/tcp", "/proc/net/tcp6"):
        try: lineas = open(archivo).readlines()[1:]
        except IOError: continue
        for linea in lineas:
            campos = linea.split(); loc, rem, estado, timer = campos[1], campos[2], campos[3], campos[5]
            if estado != "01":
                continue
            tipo, cuando = timer.split(":")
            clave = (int(loc.split(":")[1], 16), ip_de(rem.split(":")[0]), int(rem.split(":")[1], 16))
            out[clave] = (tipo, int(cuando, 16) / 100.0)
    return out
def sockets_oracle():
    return {clave[0]: valor for clave, valor in todos_los_sockets().items()}
TEMPORIZADOR = {"00": "ninguno", "01": "retransmision", "02": "KEEPALIVE", "03": "time_wait", "04": "sonda_ventana"}
print("Glue/Spark:", sc.version, "| Java:", jvm.java.lang.System.getProperty("java.version"))
print("Java permite keepalive por conexion (jdk.net.ExtendedSocketOptions.TCP_KEEPIDLE):",
      campo("jdk.net.ExtendedSocketOptions", "TCP_KEEPIDLE"))
print("Driver Oracle, nombre de la propiedad TCP_KEEPIDLE:", campo("oracle.jdbc.OracleConnection", "CONNECTION_PROPERTY_TCP_KEEPIDLE"))
print("Driver Oracle, nombre de la propiedad TCP_KEEPINTERVAL:", campo("oracle.jdbc.OracleConnection", "CONNECTION_PROPERTY_TCP_KEEPINTERVAL"))
print("Driver Oracle, nombre de la propiedad TCP_KEEPCOUNT:", campo("oracle.jdbc.OracleConnection", "CONNECTION_PROPERTY_TCP_KEEPCOUNT"))
print("Host de la conexion resuelve a:", ip_oracle, "puerto", puerto)
conexiones, puertos = {}, {}
for nombre, extra in PROPS.items():
    antes = set(todos_los_sockets())
    try:
        cn = conectar(extra); consulta(cn, "SELECT 1 FROM dual"); conexiones[nombre] = cn
        nuevos = sorted(set(todos_los_sockets()) - antes)
        print("%-15s sockets nuevos (puerto local, destino, puerto destino): %s" % (nombre, nuevos))
        puertos[nombre] = nuevos[-1][0] if nuevos else None
    except Exception as e:
        print(nombre, "NO CONECTO:", limpiar(e)[:200])
if conexiones:
    print("Driver Oracle:", list(conexiones.values())[0].getMetaData().getDriverVersion())
inicio = time.time()
print("Hora UTC de apertura:", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()))
time.sleep(2)
tabla = sockets_oracle()
for nombre in PROPS:
    p = puertos.get(nombre)
    tipo, seg = tabla.get(p, ("??", 0))
    print("%-15s puerto %-6s temporizador=%-10s vence en %.0f s" % (nombre, p, TEMPORIZADOR.get(tipo, tipo), seg))
print("fin de la apertura")
EOF
  cat > "$DIR/esperar.py" <<'EOF'
res = {}
for minuto in (10, 30, 62):
    time.sleep(max(0, minuto * 60 - (time.time() - inicio)))
    tabla = sockets_oracle()
    for nombre in PROPS:
        tipo, seg = tabla.get(puertos.get(nombre), ("--", 0))
        print("min %2d %-15s temporizador=%-10s vence en %.0f s" % (minuto, nombre, TEMPORIZADOR.get(tipo, tipo), seg))
time.sleep(max(0, 70 * 60 - (time.time() - inicio)))
for nombre, cn in conexiones.items():
    try: consulta(cn, "SELECT 1 FROM dual"); res[nombre] = "VIVA a los 70 min"
    except Exception as e: res[nombre] = "CORTADA: " + limpiar(e)[:140]
    finally:
        try: cn.close()
        except Exception: pass
for nombre in PROPS: print("%-15s: %s" % (nombre, res.get(nombre, "sin conexion")))
EOF
}

case "$ACCION" in
  abrir)
    GV="${2:?indicar la version de Glue: 4.0 o 5.0}"
    ROLE=$(aws glue get-job --job-name "$JOB" --query 'Job.Role' --output text)
    CONN=$(aws glue get-job --job-name "$JOB" --query 'Job.Connections.Connections[0]' --output text)
    escribir_codigo "$CONN"
    SID="prueba-keepidle-${GV/./}-$(date +%s)"
    aws glue create-session --id "$SID" --role "$ROLE" --glue-version "$GV" --worker-type G.1X --number-of-workers 2 \
      --idle-timeout 120 --command Name=glueetl,PythonVersion=3 --connections Connections="$CONN" \
      --query 'Session.Status' --output text
    until [ "$(aws glue get-session --id "$SID" --query 'Session.Status' --output text)" = "READY" ]; do sleep 10; echo -n "."; done
    echo " sesion lista"
    echo "SID=$SID" > "$IDS"
    ST=$(aws glue run-statement --session-id "$SID" --code "file://$DIR/abrir.py" --query Id --output text)
    estado_sentencia "$ST"
    ;;
  reabrir)
    source "$IDS"
    CONN=$(aws glue get-job --job-name "$JOB" --query 'Job.Connections.Connections[0]' --output text)
    escribir_codigo "$CONN"
    ST=$(aws glue run-statement --session-id "$SID" --code "file://$DIR/abrir.py" --query Id --output text)
    estado_sentencia "$ST"
    ;;
  esperar)
    source "$IDS"
    ST2=$(aws glue run-statement --session-id "$SID" --code "file://$DIR/esperar.py" --query Id --output text)
    echo "ST2=$ST2" >> "$IDS"
    echo "Esperando 70 min desde la apertura. Hora UTC: $(date -u +%H:%M:%S). Luego: bash prueba-keepidle-dev.sh resultado"
    ;;
  resultado)
    source "$IDS"
    estado_sentencia "$ST2"
    ;;
  borrar)
    source "$IDS"
    aws glue stop-session --id "$SID" >/dev/null 2>&1 || true
    aws glue delete-session --id "$SID" --query 'Id' --output text
    rm -f "$IDS"
    ;;
  *)
    echo "accion desconocida: $ACCION"; exit 1
    ;;
esac
