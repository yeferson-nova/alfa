# Modularización de componentes

Tarea transversal, abierta el 2026-11-20. Reúne el trabajo de pasar los componentes del medallón a código modular: jobs de Glue, lambdas y los demás. En el mismo cambio se cierran los temas técnicos abiertos de cada componente, se deja lista la observabilidad y se bajan los tiempos.

**Este es el único documento global: el estándar para todos los componentes y la forma de trabajarlos.** Incluye el proceso PCR (desde el 2026-11-25). Cada componente o malla tiene su carpeta con lo propio (alcance, línea base, hallazgos y plan), pero las reglas viven aquí. El job de extracción de PCR Emisiones es el primero que cumple este estándar y sirve de ejemplo en cada sección.

## Índice
1. [Objetivo](#1-objetivo)
2. [Reglas de trabajo](#2-reglas-de-trabajo)
3. [Forma de trabajar: fases, ramas y pruebas](#3-forma-de-trabajar-fases-ramas-y-pruebas)
4. [Arquitectura modular](#4-arquitectura-modular)
5. [Código limpio: sin comentarios y sin nada quemado](#5-código-limpio-sin-comentarios-y-sin-nada-quemado)
6. [El identificador de ejecución](#6-el-identificador-de-ejecución-ejecucion_id)
7. [Observabilidad en tres niveles](#7-observabilidad-en-tres-niveles)
8. [Reducción de tiempos y parámetros de lectura](#8-reducción-de-tiempos-y-parámetros-de-lectura)
9. [Lista de verificación](#9-lista-de-verificación-de-cada-componente)
10. [Componentes, proceso PCR y orden](#10-componentes-proceso-pcr-y-orden)

---

## 1. Objetivo
Cada componente que se modulariza sale con cuatro cosas, sin dejar ninguna para después:

1. **Código modular y limpio.** Arquitectura hexagonal según `Docs\08-estandares-desarrollo\estandar-lambdas-python.md`. En el código no va ningún comentario ni ningún parámetro o variable quemada (sección 5). Las pruebas aseguran que los resultados no cambian.
2. **Deuda técnica cerrada.** Las brechas del componente se corrigen junto con su configuración: el JSON de `cfg-datalake-niif-config-s3`, el registro de DynamoDB `cnf-mallas` y lo que publica la lambda configuradora. Un arreglo que solo toca código no se da por cerrado.
3. **Observabilidad en tres niveles.** Logs, métricas y trazas, con un solo `ejecucion_id` que entra, viaja y sale del componente (`Docs\06-brechas\roadmap-observabilidad.md`).
4. **Menos tiempo de ejecución.** Se mide cada paso y se baja el tiempo sin cambiar una sola cifra. Meta en PCR: **extracción en 1,5 h como máximo** por malla. La meta de Víctor es de 2 a 3 horas para Emisiones, y de 3 a 4 es aceptable; la nuestra es más exigente. Ejemplo: la extracción de PCR Emisiones pasó de 5:21 h a 2:09 h (−60 %).

## 2. Reglas de trabajo
- **Nada de comentarios ni de parámetros o variables quemadas en el código.** Es regla, no recomendación, y se comprueba antes de cada commit. El detalle está en la sección 5.
- **Medir antes de cambiar.** Toda optimización se justifica con una medición en DEV, antes y después, con ejecuciones que ya existen siempre que se pueda.
- **Los resultados no cambian.** Cada cambio pasa una comparación de equivalencia: conteo, suma de control de montos y diferencia exacta igual a 0.
- **No suponer.** Lo que no está comprobado en código, en DEV, en un documento o en las reuniones se marca como *hipótesis* o *propuesta*.
- **Oracle no se toca.** Se optimiza lo que pasa después: el pool de peticiones, la concurrencia y los recursos del job. Las recomendaciones de índices solo se entregan a Víctor.
- **Una sola conexión de servicio a Oracle.** El DBA no da más conexiones. Lo que manejamos es el número de sesiones a la vez y las pausas entre ciclos.
- **DevOps despliega.** Nosotros entregamos el código y la configuración en un zip con el nombre del recurso.

---

## 3. Forma de trabajar: fases, ramas y pruebas
Así se trabajó la extracción de Emisiones, y así se trabaja cada componente nuevo.

**La restricción que manda:** un job de estos tarda horas; Emisiones tardaba 5:21 h al empezar. Por eso se pueden hacer pocas ejecuciones en DEV, y cada una se aprovecha:
- **Sin AWS:** todo lo que se puede probar en local se prueba en local.
- **Sin lanzar el job:** las mediciones se sacan de ejecuciones que ya existen.
- **Antes y durante:** cada ejecución que se lanza se valida antes y se sigue mientras corre.

### 3.1 Fases, en este orden
```mermaid
flowchart LR
    F0["0. Línea base<br/>sacar los tiempos<br/>(sin tocar código)"] --> F1["1. Modular<br/>lo mismo, ya modular"]
    F1 --> F2["2. Deuda técnica<br/>+ su configuración"]
    F2 --> F3["3. Observabilidad<br/>ID, logs, métricas, trazas"]
    F3 --> F4["4. Reducción de tiempo<br/>medida tabla por tabla"]
```

| Fase | Rama | Qué se hace | Cómo se prueba | Se aprueba si |
|---|---|---|---|---|
| **0. Línea base** | Ninguna: no se toca código | Se mide el job tal como está: tiempo total, por caso y por tabla; uso del clúster; carga sobre Oracle; tamaños e índices de las tablas fuente | Scripts de solo lectura sobre las ejecuciones que ya existen, sin lanzar el job | La medición queda en `tiempos\registro-tiempos.csv` con la versión original. Sin línea base no se empieza |
| **1. Modular** | `feature/<componente>-modular` | Mismo comportamiento con código hexagonal | En local: pruebas de caracterización contra una copia del job original (SQL a Oracle, rutas, `parametros_extraccion.json` y eventos) y la prueba de arquitectura | Todas las pruebas en verde y SQL idéntico al original |
| **2. Deuda técnica** | `feature/<componente>-deuda-tecnica`, sale de la 1 | Las brechas del job, junto con su configuración | Una prueba por cada brecha corregida | Cada brecha tiene su prueba y su cambio de configuración |
| **3. Observabilidad** | `feature/<componente>-observabilidad`, sale de la 2 | `ejecucion_id`, contrato de log, trazas por paso, errores clasificados y métricas | En local, pruebas del contrato. En DEV, el seguimiento lee los eventos de la ejecución | Los eventos clave aparecen y cada línea lleva `ejecucion_id` |
| **4. Tiempos** | `feature/<componente>-tiempos`, sale de la 3 | Concurrencia, lectura partida y ajustes por tabla, todo por configuración | Ejecuciones con un plan, comparadas tabla por tabla con una ejecución de referencia | Baja el tiempo y las filas por tabla son iguales |

- **Las fases 1 a 3 no cambian cifras.** Por eso se validan juntas en **una sola ejecución de equivalencia** en DEV, con la configuración tal como la deja la configuradora. En Emisiones fue la ejecución del 26 nov, con salida en `PCR\01-emisiones\validaciones\salidas\PruebasPCREmisiones\validacion-fases-1-3-20261127.txt`.
- **La fase 4 es la única que necesita varias ejecuciones.** Cada una prueba un plan.

### 3.2 Ramas y commits
- **Una rama por fase.** Cada rama sale de la anterior: `modular` → `deuda-tecnica` → `observabilidad` → `tiempos`. Así cada fase se revisa sola y se puede integrar por partes. En PCR el nombre es `feature/pcr-<malla>-<fase>`.
- **Commits cortos.** Cada commit trata un solo tema y lleva un título corto en español que dice qué cambia. Ejemplos de Emisiones:
  - "Pruebas de caracterización de la extracción de Emisiones"
  - "ID de ejecución en la extracción de Emisiones"
  - "Trazas por paso en la extracción de Emisiones"
  - "Núcleo común en paralelo con los casos"
- **Sin códigos de brecha ni referencias a ambientes** en el código, en los commits ni en los pull requests.
- **DevOps despliega:** el pipeline de Jenkins publica el script y el paquete de módulos.

### 3.3 Scripts de prueba (plantilla en `PCR\01-emisiones\validaciones\scripts\`)
Para un componente nuevo, se copian a la carpeta `validaciones\scripts\` del componente y se ajustan el nombre del job y los casos.

| Script | Para qué | ¿Lanza el job? | Fase |
|---|---|---|---|
| `medir-tiempos-dev.sh` | Tiempo de las últimas ejecuciones: por job, por caso y por tabla. Lee Glue, Step Functions, `parametros_extraccion.json` y los checkpoints de Bronce | No | 0 y 4 |
| `medir-uso-glue-dev.sh` | Cuánto del clúster se usa: CPU, memoria y etapas con una sola tarea | No | 0 |
| `carga-oracle-dev.sh` | Carga sobre Oracle: otros jobs corriendo en la misma franja | No | 0 y 4 |
| `consultas-oracle-acsele.sql` | Tamaños, llaves e índices de las tablas fuente. El resumen común está en la memoria del proyecto | No (Oracle) | 0 |
| `consolidar-tiempos.py` | Pasa una medición a `tiempos\registro-tiempos.csv`, por job, caso y tabla | No (local) | 0 y 4 |
| `analizar-sql-pivote.py`, `analizar-rangos-llave.py` | Analizan el SQL y proponen rangos de llave para partir la lectura de las tablas lentas | No | 4 |
| `validar-probar-despliegue.py` | Prueba en local el script de despliegue, contra un AWS simulado, con cada plan y con los JSON reales | No (local) | 1 a 4 |
| `probar-despliegue-dev.sh` | `verificar`, `subir-paquete`, `ejecutar [PLAN]` y `seguir <JobRunId> [referencia]` | Solo `ejecutar` | 1 a 4 |

Las salidas van a `validaciones\salidas\`, con el nombre del script y la fecha. No deben llevar datos personales, IDs de cuenta, IP ni claves.

### 3.4 Una ejecución en DEV, paso a paso
1. **En local:**
   - las pruebas del repo, en verde;
   - `python validar-probar-despliegue.py --src <src del job> --configs <carpeta con los JSON>`, sin errores.
2. **`bash probar-despliegue-dev.sh verificar`**, de solo lectura. Revisa que:
   - el script desplegado sea el nuevo;
   - el paquete de módulos esté presente;
   - la configuración se pueda leer.

   Con un FAIL no se sigue.
3. **`bash probar-despliegue-dev.sh ejecutar <plan>`:**
   - vuelve a verificar;
   - valida el plan y la configuración de prueba con el mismo código del job;
   - respalda la configuración y el runtime anteriores;
   - escribe la configuración solo para esta ejecución, sin tocar `cnf-mallas`;
   - lanza el job.

   Si algo falla, no escribe ni lanza nada.
4. **Mientras corre:** `bash probar-despliegue-dev.sh seguir <JobRunId>` cada 15 a 20 minutos. No hay que esperar a que termine para ver cómo va. Muestra:
   - el estado y los eventos clave;
   - las tablas terminadas por caso y las más lentas;
   - los errores clasificados.

   Si aparece un `ERROR_CLASIFICADO` o una tabla tarda mucho más que en la línea base, se decide en ese momento y no al final.
5. **Al terminar:** `bash probar-despliegue-dev.sh seguir <JobRunId> <JobRunId de referencia>`. Compara la ejecución:
   - **con la anterior:** mismas tablas y mismas filas por caso. Una diferencia menor de 0,01 % sale como aviso de "tabla viva": son datos nuevos en Oracle;
   - **con la de referencia:** minutos por paso y por tabla.
6. **Registro:** se guarda la salida en `validaciones\salidas\` y se consolida el tiempo con `consolidar-tiempos.py`.

**Planes de `ejecutar`:**

| Plan | Qué prueba |
|---|---|
| `linea-base` | La configuración tal cual |
| `concurrencia` | Paralelo |
| `sombra` | Filtro en Spark comparado con la SQL |
| `diagnostico` | Sombra, paralelo y medición de lectura juntos: varias preguntas en una sola ejecución; su tiempo total no sirve de medida |
| `lectura-paralela` | Tablas partidas, con medición de lectura |
| `tiempo` | Ejecución limpia para medir el tiempo |
| Un JSON propio | Lo que se quiera combinar. Con `configuracion_base` corre sin la configuradora: toma una configuración respaldada y le pone lote e ID nuevos |

### 3.5 Cómo aprovechar las pocas ejecuciones
- **Medir con lo que ya corrió:** `medir-tiempos-dev.sh` lee ejecuciones existentes, así que la línea base no gasta ninguna.
- **Juntar preguntas en una ejecución:** las fases 1 a 3 en una sola ejecución de equivalencia, y el plan `diagnostico` para varias preguntas de la fase 4.
- **Comparar en la misma ejecución cuando se pueda.** Oracle varía de 2 a 4 veces entre días, así que dos ejecuciones de días distintos no se comparan sin cuidado.
- **Cambiar una sola cosa por ejecución de tiempo.** Si cambian dos, no se sabe cuál ayudó.
- **No lanzar con dudas:** si `verificar` o la validación local dan FAIL, se corrige primero.

---

## 4. Arquitectura modular
Se usa arquitectura hexagonal, la misma para jobs de Glue y para lambdas. El centro no sabe nada de AWS, Spark ni Oracle; todo lo externo entra y sale por adaptadores.

```mermaid
flowchart LR
    ENT["Entrada<br/>script del job o lambda_function.py"] --> CFG["config/<br/>raíz de composición"]
    CFG --> IN["adapters/inbound/<br/>lee argumentos o evento"]
    IN --> APP["application/<br/>casos de uso + observabilidad"]
    APP --> DOM["domain/<br/>reglas puras"]
    APP --> PORTS["application/ports.py<br/>contratos de lo externo"]
    OUT["adapters/outbound/<br/>S3, Oracle, DynamoDB, CloudWatch,<br/>Step Functions, SES, reloj, IDs"] -. cumple .-> PORTS
```

| Capa | Qué contiene | Qué no puede importar |
|---|---|---|
| `domain/` | Reglas puras: armar y validar el ID, SQL, rutas, planes, contrato de log, métricas y clasificación de errores | Nada externo: ni AWS, ni Glue, ni Spark, ni las otras capas |
| `application/` | Casos de uso y observabilidad (tramos, logs y métricas). Habla con lo externo solo por los puertos de `ports.py` | Adaptadores, `config/`, AWS ni Spark |
| `adapters/inbound/` | La entrada: argumentos de Glue o evento de la lambda. Llama al caso de uso | Adaptadores de salida, `config/` ni `boto3` |
| `adapters/outbound/` | Implementan los puertos: S3, Oracle, DynamoDB, CloudWatch, reloj, generador de IDs y salida de logs | La entrada ni `config/` |
| `config/` | Crea los clientes de AWS y conecta cada puerto con su adaptador. Es el único lugar que conoce todo | — |

En los jobs de Glue, las transformaciones de Spark van en un módulo aparte (`transformations.py`): reciben y devuelven DataFrames, y no importan aplicación, adaptadores ni `config/`.

**Ejemplo, PCR Emisiones** (`data-datalake-niif-pcr-emisiones-glue-job`, `src/emissions_extraction/`):

```text
src/
├── jobs/extraccion_estandar_emisiones.py   solo llama a run_job()
└── emissions_extraction/
    ├── domain/            execution_id, log_contract, metrics, error_taxonomy, sql_compiler, phase_plan, ...
    ├── application/       run_extraction, run_phases, extract_table, tracing, contract_telemetry, metrics_buffer, ports
    ├── adapters/inbound/  glue_job
    ├── adapters/outbound/ s3_store, oracle_reader, parquet_writer, glue_connection, cloudwatch_metrics, stdout_events, ...
    ├── config/            composition, settings
    └── transformations.py
```

La regla de capas se prueba sola: `tests/test_architecture.py` revisa los `import` de cada archivo y falla si una capa importa lo que no debe. Cada componente nuevo copia esa prueba.

## 5. Código limpio: sin comentarios y sin nada quemado
### 5.1 Nada de comentarios en el código
- **Ni comentarios ni docstrings**, en `src/` ni en `tests/`. Los nombres de módulos, funciones, variables y pruebas explican la intención. Si algo necesita un comentario para entenderse, se renombra o se parte.
- **Únicas excepciones:**
  - los encabezados `# --- ... ---` de las secciones de constantes de configuración;
  - la copia del código original que se guarda para las pruebas de equivalencia (`tests/fixtures/referencia/`), que queda idéntica.
- **Sin referencias a ambientes ni códigos de brecha** en el código, en los commits ni en los pull requests.

### 5.2 Nada de parámetros ni variables quemadas
Todo valor que pueda cambiar por ambiente, malla, caso, ejecución o tabla viene de la **configuración**, es decir, del JSON por ambiente en `cfg-datalake-niif-config-s3` y del registro en `cnf-mallas`, o de los **argumentos** del job o de la lambda. Nunca está escrito en el código.

| Va en la configuración o en los argumentos | Ejemplos de lo que **no** puede estar en el código |
|---|---|
| Nombres de tablas, esquemas y consultas | `"ACSELE_ALFA"`, `SELECT ... FROM REINSURANCEOPERATION` armado a mano |
| Rutas, buckets, prefijos y nombres de recursos AWS | `s3://alfa-datalake-qa-bronce/...`, `replace("alfa-datalake-qa-bronce", ...)`, `niif-dev-...` |
| Ambiente, cuenta y región | `if ambiente == "qa"`, un ID de cuenta, `"us-east-1"` como único valor |
| Periodo, lote e ID de ejecución | `"202606"`, un lote fijo, un `ejecucion_id` armado con valores fijos |
| Topes, tamaños y límites de lectura | `fetchsize = 20000`, `num_partitions = 20`, `limite_in = 5000`, `tamano_grupo = 900` |
| Conexión y credenciales | Usuario, clave, URL JDBC o driver: salen de la Glue Connection y su secreto |
| Destinatarios, plantillas, umbrales y productos | Correos, códigos de producto o compañía fijos en el código |

- **Sin valores por defecto que apunten a algo concreto.** Un valor por defecto nunca apunta a un ambiente, a otra malla ni a un recurso. Si falta un dato obligatorio, el componente se detiene en `cargar_configuracion` con un error clasificado que dice qué falta.
- **Lo único fijo en el código son los contratos y los valores neutros.**
  - **Contratos:** nombres de campos del JSON, eventos de log, métricas y llaves, como constantes con nombre en `domain/`.
  - **Valores por defecto neutros:** los que reproducen el comportamiento original, por ejemplo paralelo apagado. También van como constantes con nombre.
  - Nunca un literal suelto en medio de la lógica.
- **Se comprueba antes de cada commit:**
  - revisión del cambio buscando literales de rutas, buckets, ambientes, cuentas, periodos y números de ajuste;
  - prueba de que la configuración inválida se rechaza.

  Si algo quemado entró en commits, se reescriben esos commits; no se hace un commit de limpieza.

### 5.3 Lo demás
- **PEP 8 e identificadores en inglés.** Los contratos externos en español (campos del JSON, eventos de log) se conservan como constantes.
- **Pruebas que protegen el resultado:**
  - caracterización: el SQL, las rutas y las salidas, comparadas contra el código original;
  - pruebas por capa;
  - la prueba de arquitectura;
  - cobertura de 80 % o más.
- **Nunca se silencia un error.** Se clasifica, se registra una vez y se relanza.

---

## 6. El identificador de ejecución (`ejecucion_id`)
Un solo ID por ejecución, de punta a punta: desde la Step Function hasta la certificación y el cierre. Ningún componente lo regenera si lo recibió.

### 6.1 Estructura
El ID es el nombre de la ejecución de la Step Function. Lo pone la lambda configuradora cuando la arranca:

```text
EMISIONES-202610-20261130T134253Z
│         │      └─ AAAAMMDDTHHMMSSZ: fecha y hora UTC en que arrancó la ejecución
│         └─ periodo de negocio
└─ código de la malla, en mayúscula
```

- **Validez:** de 1 a 80 caracteres; solo letras, números, `_` y `-`. Es el mismo límite que tienen los nombres de ejecución de Step Functions.
- **Si un componente tiene que generarlo** (solo como respaldo, ver 6.2), le agrega 12 caracteres hexadecimales de un UUID4 para que no se repita: `EMISIONES-202610-20261130T134253Z-a1b2c3d4e5f6`.
- **No es el lote.** El `lote_cargue_id` es el número del lote que fija la configuradora y viaja aparte.
- **No es el `request_id`.** El `request_id` identifica una ejecución puntual del componente: el `JOB_RUN_ID` de Glue (`jr_…`) o el `aws_request_id` de la lambda. Un reintento cambia el `request_id`, no el `ejecucion_id`.

### 6.2 Cómo llega a un componente
Cada componente recibe el ID por el canal que le corresponde y lo resuelve **una sola vez, al empezar**:

| Quién lo llama | Por dónde llega el ID |
|---|---|
| Step Function → job de Glue | Argumento `--EJECUCION_ID` = `$$.Execution.Name` |
| Step Function → lambda | Campo `ejecucionId` del payload = `$$.Execution.Name` |
| Stream de DynamoDB → lambda | El atributo del ID dentro del registro (`NewImage`) |
| Evento de S3 → lambda | Metadatos del objeto (`ejecucion-id`) |
| Enlace del correo → lambda | El registro del enlace corto, que guarda el ID |

```mermaid
flowchart TD
    IN["El componente arranca"] --> Q{"¿Llegó el ID<br/>y es válido?"}
    Q -->|sí| A["Lo usa tal cual<br/>origen = STEP_FUNCTION"]
    Q -->|no llegó| B["Genera uno de respaldo<br/>origen = GENERADO_EN_..."]
    Q -->|llegó inválido| C["Genera uno de respaldo<br/>origen = GENERADO_POR_ID_INVALIDO"]
    A & B & C --> EV["Un evento EJECUCION_ID_RESUELTO<br/>con el ID usado, su origen y los IDs recibidos"]
    EV --> CTX["El ID queda fijo en el contexto del log<br/>y en todo lo que el componente entrega"]
```

- Si el ID también viene dentro del dato (por ejemplo, en el `parametros_extraccion.json` del paso anterior), el evento `EJECUCION_ID_RESUELTO` deja ambos, para poder cruzarlos.
- **Generar un ID es un respaldo, no el camino normal.** Si un componente genera su ID, la ejecución se puede seguir dentro de él, pero se corta el hilo con el paso anterior. Por eso el evento guarda los IDs recibidos.

**Ejemplo, PCR Emisiones:** el job acepta `--EJECUCION_ID` como opcional. Hoy la Step Function no lo envía, así que el job genera el suyo (`GENERADO_EN_EXTRACCION`). En el evento `EJECUCION_ID_RESUELTO` guarda también el `id_ejecucion` que publicó la configuradora en el JSON del caso.

### 6.3 Cómo se propaga dentro del componente
- Se fija una vez en el contexto del log. Desde ahí sale en **todas** las líneas, también en las de los hilos paralelos.
- Se reemplaza en la configuración en memoria, para que todas las piezas usen el mismo valor.
- **No va como dimensión de métrica:** cada valor distinto crearía una métrica nueva, y se cobra. Va en la línea de log de la métrica.

### 6.4 Cómo lo entrega al siguiente componente
El ID **viaja dentro de lo que el componente entrega**. Así el siguiente lo encuentra aunque nadie se lo pase por argumento:

| Lo que entrega | Dónde va el ID |
|---|---|
| Datos en S3 (Bronce, Silver, Gold) | Columna `id_ejecucion` en cada fila, junto a `periodo_negocio` y `lote_cargue_id` |
| Archivo de control para el paso siguiente (por ejemplo, `parametros_extraccion.json`) | Campo `id_ejecucion` |
| Registro en DynamoDB (certificación, trazabilidad, enlaces cortos) | Atributo del ID junto al `certCode`. Si la certificación junta varias ejecuciones, va la lista `ejecucionesOrigen` |
| Archivo para transporte (zona de transporte, SFTP) | Metadatos del objeto S3: `ejecucion-id` y `cert-code` |
| Llamado a otra lambda o a otro job | En el payload (`ejecucionId`) o en el argumento (`--EJECUCION_ID`) |
| Correo | En el enlace corto, nunca en el texto visible |

```mermaid
flowchart LR
    SF["Step Function<br/>$$.Execution.Name"] -->|--EJECUCION_ID| EXT["Extracción"]
    EXT -->|"columna id_ejecucion +<br/>parametros_extraccion.json"| VAL["Validación"]
    SF -->|--EJECUCION_ID| VAL
    VAL --> REM["Remediación → Silver → SCD"]
    REM --> CERT["Certificación<br/>registro DynamoDB + certCode"]
    CERT -->|stream: registro| NOT["Notificación<br/>enlace corto"]
    NOT --> APR["Certificar / No certificar"]
    APR -->|metadatos S3| TR["Transporte → FIS"]
```

**Regla de coherencia:** cuando el ID llega por dos caminos (argumento y dato), deben coincidir. Si no coinciden, el componente se detiene con un error de configuración clasificado; nunca sigue con un ID mezclado. *Propuesta:* se aplica en cada componente a medida que se modulariza. La extracción de Emisiones aún no la aplica porque es el primer paso y no recibe dato con ID de otro componente.

**Ejemplo, PCR Emisiones:** el ID sale en la columna `id_ejecucion` de cada fila de Bronce y en el `id_ejecucion` del `parametros_extraccion.json` de cada caso. Ese archivo es el que leen la validación y la remediación.

---

## 7. Observabilidad en tres niveles
Los tres niveles salen del mismo punto. Cada paso del código se envuelve en un **tramo** que:
- mide su duración;
- registra el inicio y el fin;
- clasifica el error si lo hay;
- publica sus métricas.

Ningún paso escribe logs por su cuenta.

```mermaid
flowchart LR
    PASO["Paso del componente<br/>(tramo medido)"] --> LOG["1. Logs<br/>una línea JSON por evento"]
    PASO --> MET["2. Métricas<br/>DuracionMs · Filas · Errores"]
    PASO --> TRZ["3. Trazas<br/>PASO_INICIO / PASO_FIN"]
    LOG & TRZ --> CW["CloudWatch Logs"]
    MET --> CWM["CloudWatch Metrics<br/>NIIF17/&lt;componente&gt;"]
    CW --> LI["Logs Insights<br/>filtrar por ejecucion_id"]
```

### 7.1 Nivel 1: logs claros y cortos
Contrato `niif17-log/1`:

- **Una línea JSON por evento, en español.** Nada de texto libre para hechos del negocio: cada evento sale de un catálogo cerrado.
- **Campos fijos de cada línea:**

  | Campo | Qué lleva |
  |---|---|
  | `marcaTiempo`, `nivel` | Hora del evento y nivel |
  | `evento`, `mensaje` | Nombre del evento y su mensaje |
  | `esquema` | `niif17-log/1` |
  | `funcion` | Nombre del job o la lambda |
  | `ambiente` | Ambiente donde corre |
  | `request_id` | La ejecución puntual del componente |
  | `ejecucion_id` | El ID de punta a punta |
  | `malla`, `etapa`, `periodo_negocio`, `lote_cargue_id` | Contexto de negocio |
  | `cert_code` | Solo desde la certificación |

- **Mensaje corto y fijo por evento** (por ejemplo, "Termina un paso de la extraccion"). Los datos van en campos, no dentro del mensaje.
- **Nivel:** `INFO` para lo normal, `WARN` para los `ADVERTENCIA_*` y `ERROR` para `ERROR_CLASIFICADO`. El nivel sale del prefijo del nombre del evento.
- **Todo `WARN` trae `motivo` y `efecto`.** El componente sigue, pero algo no fue normal, y quien lee el log debe saber por qué pasó y qué hizo el componente. Ejemplo: `ADVERTENCIA_TABLA_SIN_COLUMNA_LOTE_OMITIDA` con `motivo` "La tabla de Bronce no tiene la columna LOTE_CARGUE_ID" y `efecto` "La tabla no se valida y no deja hallazgos". Si el motivo depende del error (por ejemplo, Bronce ilegible), el evento agrega `causa` (`PERMISOS`, `RUTA_SIN_DATOS`, `ARCHIVOS_ILEGIBLES`) y `accion`.
- **Errores:** `ERROR_CLASIFICADO` sale una sola vez por error y siempre trae `error_codigo`, `error_accion` y `error_detalle`. En total lleva:
  - código, dominio, severidad, si es recuperable, acción y a quién le toca;
  - una sola línea del error, de máximo 300 caracteres (si hay un código `ORA-`, la línea que lo contiene);
  - nunca la traza completa de Java ni de Python.
- **Nunca en el log:** datos personales, correos, tokens, URL firmadas, payloads completos ni registros de DynamoDB completos.

Eventos mínimos de todo componente:

| Evento | Cuándo |
|---|---|
| `COMPONENTE_INICIO` / `COMPONENTE_FIN` | Al empezar y al terminar, con `duracion_ms` y `resultado` |
| `EJECUCION_ID_RESUELTO` | Al resolver el ID, con su origen |
| `PASO_INICIO` / `PASO_FIN` | En cada paso, con `paso`, `duracion_ms`, `resultado` y conteos |
| `ERROR_CLASIFICADO` | Una vez por error |
| `METRICAS` | Copia en el log de cada métrica enviada |
| Eventos propios del componente | Los hechos del negocio, de su catálogo (en Emisiones: `FASE_INICIO`, `TABLA_FIN`, `CASO_EXTRACCION_OK`, …) |

Ejemplo de una línea (valores ilustrativos):

```json
{"marcaTiempo": "2026-11-30T14:05:12Z", "nivel": "INFO", "mensaje": "Termina un paso de la extraccion", "esquema": "niif17-log/1", "funcion": "niif-dev-extraccion-estandar-emisiones", "ambiente": "dev", "request_id": "jr_…", "malla": "EMISIONES", "etapa": "extraccion", "ejecucion_id": "EMISIONES-202610-20261130T134253Z", "periodo_negocio": "202610", "lote_cargue_id": 20261130134253, "evento": "PASO_FIN", "paso": "extraer_tabla", "caso": "pcr_vida", "tabla_relativa": "oavdeudores", "resultado": "OK", "duracion_ms": 2232000, "filas_salida": 1250000}
```

### 7.2 Nivel 2: métricas
- **Espacio de nombres:** `NIIF17/<componente>` (Emisiones: `NIIF17/Extraccion`).
- **Métricas:** `DuracionMs`, `FilasEntrada`, `FilasSalida`, `FilasCuarentena`, `Errores` y `Reintentos`, según aplique.
- **Dimensiones de pocos valores:** `ambiente`, `malla`, `etapa`, `paso` y `resultado`. **Nunca** `ejecucion_id`, `cert_code` ni el periodo.
- **Cómo se publican:** en lambdas, con EMF dentro del log. En Glue, con `PutMetricData`, en lotes de hasta 1.000. Se envían al llenarse el lote y al cerrar el componente, también si falla. Así quedó la extracción de Emisiones.
- **Si no se pueden publicar,** sale `ADVERTENCIA_METRICAS_NO_PUBLICADAS` y el componente sigue: una métrica perdida no detiene una cifra regulatoria.

### 7.3 Nivel 3: trazas
- **Lambdas, Step Functions y API Gateway:** X-Ray, activado en la IaC por DevOps.
- **Glue no tiene X-Ray.** Ahí la traza se arma con los logs:
  - el `ejecucion_id` es el ID de la traza;
  - cada `PASO_INICIO`/`PASO_FIN` es un tramo con su `duracion_ms`;
  - los tramos se anidan: el componente contiene pasos, y los pasos contienen subpasos.
- **El tramo de cada componente dentro del flujo** sale de los logs de la Step Function, cuando DevOps los active.

Ejemplo, tramos de PCR Emisiones:

```text
extraccion_emisiones (componente)
├── cargar_configuracion
├── resolver_conexion
├── extraer_nucleo ─────────────── extraer_fase ── extraer_tabla
└── extraer_caso (uno por caso) ─┬ cargar_contexto
                                 ├ extraer_fase ── extraer_tabla
                                 └ publicar_runtime
```

### 7.4 Cómo seguir una ejecución
Los logs de Glue quedan en el grupo `/aws-glue/jobs/output`; los de una lambda, en su propio grupo. La misma consulta sirve para todos los componentes:

```text
fields marcaTiempo, funcion, nivel, evento, paso, duracion_ms, resultado, error_codigo
| filter ejecucion_id = "EMISIONES-202610-20261130T134253Z"
| sort marcaTiempo asc
```

Para ver los pasos más lentos se filtra `evento = "PASO_FIN"` y se ordena por `duracion_ms desc`.

---

## 8. Reducción de tiempos y parámetros de lectura
### 8.1 Qué funcionó en Emisiones
1. **Medir primero, con la observabilidad de la sección 7.** El `PASO_FIN` de cada tabla o paso dice dónde se va el tiempo. Solo se optimiza lo que la medición señala.
2. **Paralelo controlado por configuración.** Casos, núcleo común y tablas de una misma fase corren a la vez. Topes:
   - sesiones a la fuente: en Oracle, 9 como máximo, compartidas por todos los casos;
   - tablas a la vez por fase.

   Todos los topes se cambian en el JSON, sin desplegar.
3. **Lectura partida solo donde ayuda.** Las tablas grandes se leen en varias partes. No todas mejoran: se prueba tabla por tabla y se deja solo donde baja el tiempo.
4. **Comparar dentro de la misma ejecución.** Oracle varía de 2 a 4 veces entre días. Una mejora solo vale si se compara en condiciones iguales, y siempre con las cifras iguales.
5. **Lo que depende de otros se pide, no se rodea.** Índices al DBA; permisos, argumentos y workers a DevOps.

| Componente | Antes | Después | Cómputo (DPU-hora) | Meta |
|---|---|---|---|---|
| Extracción PCR Emisiones | 5:21 h | 2:09 h (−60 %, cifras iguales en los 3 casos) | 107,1 → 42,9 | 1,5 h |

Detalle de la medición: `PCR\01-emisiones\optimizaciones-oracle.md`.

### 8.2 Parámetros de lectura reutilizables
El job de extracción de Emisiones (`data-datalake-niif-pcr-emisiones-glue-job`) cambia su forma de leer Oracle solo con configuración, sin desplegar. **Los mismos parámetros sirven para cualquier job que lea Oracle.** Son la otra cara de la regla de la sección 5.2: lo que antes estaba quemado pasa a ser un parámetro.

**Regla global: `max_sesiones_oracle` decide el paralelo.** Aplica a todo job de los flujos de Emisiones y Cedidas, y a sus sub-jobs, que se conecte a una base de datos. No se configura el paralelo job por job ni caso por caso:
- **Con 1:** el job usa una sola conexión y lee todo en serie.
- **Con más de 1:** el job usa lo que dan Spark y Python para ir más rápido (casos, núcleo común y tablas de una fase a la vez, y lecturas partidas), sin pasar nunca del tope. Una tabla partida en 4 ocupa 4 sesiones.
- **Sin la clave:** el tope es 9.
- **La sesión del vigilante de actividad va aparte** (ver 8.7): no se descuenta del tope y se activa, si el usuario de Oracle tiene permiso, aunque el tope sea 1.

| `max_sesiones_oracle` | Emisiones | Cedidas |
|---|---|---|
| 1 | Casos, núcleo y tablas de a uno; cada lectura con 1 partición | Tablas de a una; cada lectura con 1 partición |
| 9 (por defecto) | Casos y núcleo en paralelo; hasta `max_concurrencia_jdbc` tablas por fase; las lecturas se reparten las 9 sesiones | Catálogos a la vez (3 tablas, 3 sesiones cada una); las lecturas partidas, hasta 9 particiones |

```
 max_sesiones_oracle
        │
        ├─ 1 ───▶ una conexión: casos, núcleo y tablas en serie, 1 partición por lectura
        │
        └─ N > 1 ▶ casos ║ núcleo ║ tablas de la fase ║ particiones
                    (todo comparte un pool de N sesiones; nadie lo pasa)

 Vigilante de actividad: +1 sesión corta por revisión, fuera de N (solo si hay permiso)
```

**Reglas para llevarlos a otro job:**
1. **El paralelo sale del tope; lo demás se enciende por configuración.** Sesiones y paralelo siguen la regla global de arriba. La lectura partida (`lectura_paralela`), el filtro en Spark y los ajustes por tabla siguen apagados por defecto y se encienden después de medir:
   - **primero, igual al original,** para probar que el código modular da lo mismo. En Emisiones fue la ejecución del 26 nov;
   - **después, encendidos en las ejecuciones de prueba,** una cosa o un grupo a la vez. En Emisiones: paralelo y sombra el 27 nov, tablas partidas el 28 y el 29, y la ejecución final de 2:09 h el 30 nov;
   - **al final, la configuración ganadora se carga en `cnf-mallas`.**
2. **Mismo nombre y mismo significado en todos los jobs.** Se copian los nombres de Emisiones; no se inventan sinónimos.
3. **Tipos validados al cargar.** Un valor mal escrito (por ejemplo `"true"` como texto) detiene el job antes de tocar Oracle, en el paso `cargar_configuracion`.
4. **El job publica lo que aplicó.** El evento `CONCURRENCIA_APLICADA` muestra los valores efectivos de cada ejecución. Las claves que llegan y no tienen efecto salen en `ADVERTENCIA_CLAVES_SIN_EFECTO`.
5. **Van en `cnf-mallas` y en la configuradora, en el mismo cambio.** La configuradora rearma el JSON en cada ejecución y descarta lo que no conoce. Una clave que solo se pone en el JSON de S3 se pierde en la siguiente ejecución.
6. **Hoy no hay librería común.** El código vive en el paquete `emissions_extraction` y cada job lleva su copia. Las piezas que hay que copiar:
   - `domain/concurrency_policy.py`, `read_plan.py`, `table_tuning.py` y `spark_filter.py`;
   - `application/parallel_runs.py` y `spark_contexts.py`;
   - `adapters/outbound/glue_connection.py` y `oracle_reader.py`.

   Una librería compartida es *propuesta*.

### 8.3 El catálogo
| Grupo | Parámetro | Dónde va | Por defecto | Qué cambia |
|---|---|---|---|---|
| Conexión | `fuente.connection_name`, `schema` | Configuración | — (obligatorio) | Glue Connection a Oracle y esquema. Las credenciales salen del secreto de la conexión (`SECRET_ID`), nunca del JSON. Una sola conexión de servicio para toda la ejecución |
| Sesiones | `max_sesiones_oracle` | `control_extraccion` | `9` | **La perilla global** (ver 8.2): tope de sesiones de lectura abiertas a la vez en toda la ejecución, mínimo 1. Con 1 todo va en serie; con más, todo lo que puede ir en paralelo va en paralelo dentro del tope. Una tabla partida en 4 ocupa 4. La sesión del vigilante no cuenta |
| Paralelo | `casos_en_paralelo`, `nucleo_en_paralelo` | `control_extraccion` | `true` (con tope 1, siempre `false`) | No hace falta ponerlas: el tope ya decide. Solo sirven para apagar el paralelo de un grupo en un diagnóstico |
| Paralelo | `modos_paralelos`, `max_concurrencia_jdbc` | `control_extraccion` | `["PARALELO", "PARALLEL", "CASCADA_POR_FASE"]`, `3` | Qué modos de fase corren en paralelo y cuántas tablas a la vez dentro de una fase, siempre sin pasar de las sesiones libres. Las fases van en orden |
| Paralelo | `modo_fase` | Tabla | Hereda del segmento o de la fase | `CASCADA` (de a una) o `PARALELO` |
| Ritmo | `pausa_entre_fases_segundos` | `control_extraccion` | `0` | Espera entre fases, para dar aire a Oracle |
| Lectura partida | `lectura_paralela` (`columna_particion`, `limite_inferior`, `limite_superior`, `numero_particiones`) | Tabla | Apagada | Lee una tabla en varias sesiones, por rangos de una columna numérica. Con `hashexpression` o `hashfield` reparte por hash con Glue |
| Lectura partida | `max_particiones_jdbc` | `control_extraccion` | `16` | Tope de partes por tabla |
| Ajuste | `fetchsize` | `fuente` o tabla | 20.000 | Filas por viaje a Oracle |
| Ajuste | `particiones_escritura` | `control_extraccion` o tabla | Sin reparto | Número de archivos al escribir en Bronce |
| Reanudar | `permitir_reanudacion` | `control_extraccion` | `false` | No relee una tabla que ya tiene checkpoint del mismo lote |
| Diagnóstico | `medir_lectura` | `control_extraccion` | `false` | Separa el tiempo de lectura del de escritura. Solo para diagnóstico: gasta más memoria |
| Diagnóstico | `contar_registros` | `control_extraccion` | `true` | Cuenta las filas escritas de cada tabla |
| Filtro | `filtro_spark` (`modo`, `consulta_lectura`, `cruces`, `distinct`, `max_filas`) y `contextos_spark` | Tabla y caso | `SOMBRA` | Lee con una SQL más liviana y termina de filtrar en Spark. Primero en `SOMBRA` (compara fila a fila) y solo después `ACTIVO` |
| Tolerancia | `disponibilidad` (`obligatoria`, `errores_permitidos`) | Tabla | Obligatoria | Una tabla que puede faltar sin tumbar la ejecución |
| Conexión viva | `segundos_inactividad_sonda_oracle`, `segundos_entre_sondas_oracle`, `sondas_sin_respuesta_oracle` | `control_extraccion` | `300`, `60`, `5` | Sonda TCP del driver para que el firewall no cierre la conexión mientras Oracle trabaja. Ver 8.7 |
| Conexión viva | `minutos_sin_datos_oracle` | `control_extraccion` | `0` (sin límite) | Minutos sin recibir datos antes de cortar la lectura (`oracle.jdbc.ReadTimeout`). Es la capa 4 del vigilante por capas: va por encima de la ventana del tercer intento. Emisiones 120 y Primas Cedidas 90 desde el 2026-12-29. Ver 8.7 |
| Conexión viva | `intentos_conexion_oracle` | `control_extraccion` | `3` | Intentos de una tabla cuando se pierde la conexión |

Configuración que dio las 2:09 h en Emisiones (periodo 202606):

```json
"control_extraccion": {
  "casos_en_paralelo": true,
  "nucleo_en_paralelo": true,
  "modos_paralelos": ["PARALELO", "PARALLEL", "CASCADA_POR_FASE"],
  "max_concurrencia_jdbc": 3,
  "max_sesiones_oracle": 9
}
```

Además, 5 tablas se partieron en 4 por su llave numérica. Detalle: `PCR\01-emisiones\optimizaciones-oracle.md`.

**Conexión a Oracle por ambiente (`fuente.connection_name`).** El JSON del repo lleva el marcador `{env}` y la configuradora lo cambia por el ambiente. En PRD la conexión tiene otro nombre (`acsele-prd`, no `acsele-sop`), así que el marcador no alcanza: en la fila de `cnf-mallas` de PRD tiene que quedar el nombre real. Si queda `datalake-prd-acsele-sop-connection`, el job apunta a una conexión que no existe en PRD.

| Ambiente | En el JSON del repo | Queda en DynamoDB `cnf-mallas` |
|---|---|---|
| DEV | `datalake-{env}-acsele-sop-connection` | `datalake-dev-acsele-sop-connection` |
| QA | `datalake-{env}-acsele-sop-connection` | `datalake-qa-acsele-sop-connection` |
| PRD | `datalake-{env}-acsele-sop-connection` | `datalake-prd-acsele-prd-connection` |

### 8.4 Cuándo aplica cada uno
- **Sesiones, paralelo, ritmo, ajustes, reanudar y diagnóstico:** aplican a cualquier job que lea Oracle, sea cual sea su forma de armar la consulta.
- **Lectura partida:** solo en tablas que traen millones de filas y tienen una llave numérica repartida de forma pareja. En tablas con pocas filas y SQL costosa empeora, porque cada parte repite la consulta. Se prueba tabla por tabla.
- **Filtro en Spark:** sirve cuando la SQL de Oracle es cara y el filtro es barato en Spark. **No aplica cuando el problema es el contrario**, es decir, cuando Oracle devuelve la tabla entera y Spark descarta casi todo. Ese es el caso de Cedidas.

### 8.5 Ejemplo: Primas Cedidas
Cedidas ya tiene parámetros propios, con otros nombres y sin tope de sesiones. Al modularizar se llevan al catálogo; el mapa es *propuesta*, sobre lo medido en DEV el 2026-11-30:

| Hoy en Cedidas | Qué pasa | En el catálogo |
|---|---|---|
| `estrategia_llaves.num_partitions` = 20 | Cada lectura completa abre 20 sesiones, sin tope global | `max_particiones_jdbc` y `max_sesiones_oracle` = 9, como Emisiones |
| `ventanas` (20 ventanas `MOD(ABS(COR_ID))`, `max_concurrentes` = 2) | Cada ventana recorre `REINSURANCEOPERATION` entera: 417 M filas, 20 veces | `lectura_paralela` por rangos de `COR_ID`: una sola lectura repartida en partes, dentro del tope de sesiones |
| Una fase por ejecución de Glue, en serie | 15 arranques de clúster y 15 lecturas de las tablas `em_*` | Una ejecución con fases y `modo_fase`. Las fases `04`, `05`, `06` y `07` no dependen entre sí y pueden ir en paralelo con `max_concurrencia_jdbc`. `05`, `06` y `07` tampoco esperan la cadena `03`: `05` y `07` no dependen de otra fase y `06A` solo de `02`. La cadena `02` → `03A` → `03B` → `03C` → `04C` sí va en orden y suma 1.252 de 1.696 min, así que el paralelo solo no alcanza la meta |
| `estrategia_llaves.limite_in` = 5.000, `tamano_grupo` = 900 | Con más llaves se lee la tabla completa y se filtra en Spark (el 97 % del tiempo) | **Sin equivalente en Emisiones.** Va como estrategia de lectura propia de la malla: filtrar en Oracle, por rangos de llave con semijoin exacto. Nombres nuevos solo si no hay uno en el catálogo |
| `conexion.fetchsize` | Igual | `fuente.fetchsize` y `fetchsize` por tabla |
| Archivo de control por fase | Sirve para saber qué fase terminó | `permitir_reanudacion` con checkpoint por tabla y lote |

### 8.6 Una mejora solo cuenta cuando está activa en la malla
**Aplica a todas las mallas de PCR: Emisiones (PCR Vida, Generales y Satélites), Primas Cedidas, Reaseguros y Primas PCR.** Que una optimización esté en el código o haya pasado una prueba en DEV no significa que la malla programada ya la use. Una mejora se da por cerrada solo cuando:
1. está **activa** (modo `ACTIVO` o clave encendida), no en `SOMBRA`;
2. está **cargada en la malla**: en `cnf-mallas` y en lo que publica la configuradora, sin inyecciones manuales en el JSON;
3. una ejecución de la malla, lanzada como la lanza la programación, da **las mismas cifras y menos tiempo**.

**Estado en Emisiones (2026-12-09):**

| Mejora | En código | Probada en DEV | Activa en la malla | Qué falta |
|---|---|---|---|---|
| Paralelo, tope de sesiones y lectura partida (las 2:09 h) | Sí | Sí, con la configuración inyectada por el script de prueba | **No** | Cargar la configuración ganadora en `cnf-mallas` y en la configuradora |
| Contexto en Spark + `filtro_spark` | Sí | Solo en `SOMBRA`: 31 tablas con las mismas filas | **No** | Ver abajo |
| Reintento ante conexión perdida (`minutos_sin_datos_oracle`, `intentos_conexion_oracle`) | Sí | En pruebas del repo | **No** (usa los valores por defecto) | Llevar las claves a `cnf-mallas` junto con las de la sonda (8.7) |
| Sonda para que el firewall no cierre la conexión (8.7) | Sí (2026-12-14) | La sonda sí, en una sesión de Glue 4.0 (70 min). El job completo, no | **No** | Ejecutar la extracción completa en DEV y llevar las claves a `cnf-mallas` y a la configuradora |

**El filtro en Spark todavía no ahorra tiempo:**
- **Nunca se ha ejecutado en modo `ACTIVO`.** En `SOMBRA` el job manda igual la SQL pesada a Oracle y solo compara: sirve para probar que las cifras no cambian, no para bajar el tiempo.
- **Solo cubre tablas pequeñas:** 17 de Generales y 26 de Satélites. **PCR Vida tiene 0**, y es el camino crítico (termina en 128 de los 129 min). Sus tablas grandes (`oavdeudores`, `insuranceobjectdco`, `urvdeudores`, `stpo_policyparticipationdco`) necesitan su propio diseño de lectura (superconjunto + cruce exacto en Spark), con prueba en `SOMBRA` antes de activarlo.
- **La configuradora no lo soporta todavía:** descarta `contextos_spark`, que va en la raíz del JSON, y no reemplaza los marcadores de las SQL de `contextos_spark` y `filtro_spark`.

**Orden para cada malla:**
1. Configuradora: que conozca y publique todas las claves del catálogo (8.3), incluidas `contextos_spark` y los marcadores de las SQL.
2. `cnf-mallas`: cargar la configuración ganadora de la malla.
3. Ejecución de la malla en DEV, lanzada por la programación, comparada con la referencia.
4. `filtro_spark` de `SOMBRA` a `ACTIVO`, tabla por tabla, solo con equivalencia probada.
5. Medir de nuevo y registrar en `tiempos\registro-tiempos.csv`.

En Cedidas, Reaseguros y Primas PCR se aplica lo mismo a sus propias mejoras: nada cuenta como hecho hasta que esté activo en su malla.

### 8.7 Conexión a Oracle que no se cierra: la sonda
**Aplica a todo job de Glue que lea Oracle Acsel-e**, en especial a los que tienen consultas que tardan más de una hora en devolver la primera fila (Emisiones, Cedidas, Reaseguros, Primas PCR).

**El problema.** El firewall entre AWS y Acsel-e borra una conexión TCP cuando pasa 3600 s sin tráfico, y no avisa a ninguno de los dos lados. Mientras Oracle arma una consulta pesada no viaja ningún paquete, así que a los 60 minutos el firewall borra la conexión:
- el job queda esperando una respuesta que nunca llega;
- Oracle deja la sesión huérfana.

El equipo de firewall confirmó ese límite y no lo va a subir.

**La solución: el job manda una sonda.** El driver de Oracle envía un paquete TCP vacío cada cierto tiempo de silencio. El firewall ve tráfico y mantiene la conexión. La sesión sigue abierta mientras Oracle la mantenga, sin importar cuánto tarde la consulta. Si la conexión se cae de verdad (red, reinicio de Oracle, sesión cerrada por la DBA), la sonda no recibe respuesta y el job falla con un error de conexión que entra al reintento.

```
 Job (Glue)              Firewall (borra a los 3600 s sin tráfico)        Oracle
    │── consulta ───────────────────────────────────────────────────────────▶│
    │                                                                        │ arma la consulta
    │── sonda (a los 300 s de silencio) ─────────────────────────────────────▶│
    │◀────────────────────────────────────────────────────────── respuesta ──│
    │── sonda (otros 300 s) ─────────────────────────────────────────────────▶│
    │   (se repite: el firewall siempre ve tráfico)                          │
    │◀──────────────────────────────────────────────────────── primera fila ─│
```

**Propiedades JDBC que manda el job** (`domain/oracle_resilience.py`, función `connection_properties`):

| Propiedad del driver | Clave en `control_extraccion` | Por defecto | Qué hace |
|---|---|---|---|
| `oracle.net.keepAlive` | — | `true` | Enciende la sonda TCP |
| `oracle.net.TCP_KEEPIDLE` | `segundos_inactividad_sonda_oracle` | `300` | Segundos de silencio antes de la primera sonda. Debe quedar muy por debajo de 3600 |
| `oracle.net.TCP_KEEPINTERVAL` | `segundos_entre_sondas_oracle` | `60` | Segundos entre sondas cuando una no recibe respuesta |
| `oracle.net.TCP_KEEPCOUNT` | `sondas_sin_respuesta_oracle` | `5` | Sondas sin respuesta antes de dar la conexión por muerta |
| `oracle.jdbc.ReadTimeout` | `minutos_sin_datos_oracle` | `0`: no se envía | Tiempo máximo sin datos. Con `0` el job espera lo que tarde Oracle. Un valor mayor corta también las consultas lentas que están sanas |

Con los valores por defecto, una conexión muerta se detecta en unos 10 minutos (300 s + 5 × 60 s). El error (`Connection reset`, `IO Error` o `Socket read timed out`) entra al reintento por tabla (`intentos_conexion_oracle`).

**Por qué no basta `keepAlive=true` solo.** Sin `TCP_KEEPIDLE`, el driver usa el valor del sistema operativo de Glue: la primera sonda sale a las 2 horas, una hora después de que el firewall borró la conexión.

**Prueba en DEV (2026-12-14):** sesión interactiva de Glue 4.0 (Java 8, driver Oracle 21.6), con la conexión del job de Emisiones. Se abrieron tres conexiones y se dejaron quietas 70 minutos:

| Conexión | Sonda | Resultado a los 70 min |
|---|---|---|
| Sin `keepAlive` | Ninguna | Cortada (`Socket read timed out`) |
| Solo `keepAlive=true` | A las 2 h | Cortada (`Socket read timed out`) |
| `keepAlive` + `TCP_KEEPIDLE` 300 | Cada 5 min | **Viva** |

- No hace falta subir la versión de Glue: Glue 4.0 ya soporta la sonda.
- Script de la prueba: `PCR\01-emisiones\validaciones\scripts\prueba-keepidle-dev.sh`. Sirve para cualquier conexión de Glue: se cambia el nombre de la conexión.

**Cómo llevarlo a otro job:**
1. Copiar `domain/oracle_resilience.py` y sus constantes de `domain/contract.py` (las claves y los valores por defecto de esta sección), con sus pruebas (`tests/application/test_resiliencia_oracle.py`).
2. Pasar las propiedades a todas las lecturas JDBC del job. En Emisiones, `apply_to_jdbc` las suma una sola vez a las opciones que salen de la Glue Connection (`application/run_extraction.py`). De ahí las toman la lectura de cada tabla y la de los contextos de Spark.
3. Quitar cualquier `ReadTimeout` o `oracle.net.keepAlive` quemado en el job o en sus opciones de lectura.
4. Llevar las claves a `cnf-mallas` y a la configuradora, en el mismo cambio (regla 5 de 8.2).
5. Verificar en DEV:
   - en el evento `CONEXION_ORACLE_CONFIGURADA`, que `propiedades_jdbc` traiga las tres propiedades `TCP_*`;
   - que la tabla más lenta termine aunque pase de 60 minutos sin devolver filas.

**Reintento por tabla.** Si se pierde la conexión, se vuelve a extraer la tabla completa (lectura y escritura, con `modo` `overwrite`) hasta `intentos_conexion_oracle` veces (**3 por defecto**), con una pausa lineal de 30 s × intento. Solo se reintentan los errores de conexión perdida (`Socket read timed out`, `Closed Connection`, `IO Error`, `Connection reset`, `ORA-03113`, `ORA-03114`, `ORA-03135`, `ORA-12170`, `ORA-00028` y la cancelación del vigilante, `cancelled job group`). Cualquier otro error (datos, permisos, S3, configuración) falla de inmediato, sin reintento.

**Ningún fallo deja el job de Glue abierto:**
- todo error se clasifica, se registra y se relanza; el job termina en `FAILED` sin `job.commit()`;
- antes de salir, el job envía a CloudWatch los eventos pendientes (también cuando falla);
- los clientes de AWS (S3, CloudWatch y CloudWatch Logs) tienen tiempo máximo (conexión 10 s, lectura 60 s) y 3 intentos (modo `standard`), así que una llamada a AWS no queda colgada.

**Qué deja en el log de CloudWatch** (secuencia `eventos/<malla>/<job>/<JOB_RUN_ID>`):

| Evento | Nivel | Campos clave |
|---|---|---|
| `CONEXION_ORACLE_CONFIGURADA` | INFO | Las 5 claves y `propiedades_jdbc`, sin usuario ni clave |
| `ADVERTENCIA_REINTENTO_CONEXION_ORACLE` | WARN | `tabla_relativa`, `tabla_oracle`, `intento`, `intentos`, `segundos_pausa`, `motivo`, `efecto`, `error_detalle` |
| `CONEXION_ORACLE_RECUPERADA` | INFO | En qué intento funcionó |
| `ERROR_REINTENTOS_AGOTADOS_ORACLE` | ERROR | `error_codigo`, `error_accion`, `error_detalle` |
| Métricas | — | `ReintentosOracle` y `ReintentosAgotadosOracle` en `NIIF17/Extraccion` |

#### Vigilante de actividad: en vez de un tiempo fijo

La sonda mantiene viva la conexión, pero no dice si Oracle está trabajando. Un tiempo máximo fijo tampoco sirve: una tabla sana puede tardar horas y una colgada se queda hasta el timeout del job. El vigilante decide con lo que pasa en Spark y en Oracle, tabla por tabla.

**Cómo funciona:**
1. Cada tabla lleva una marca propia. En Oracle, la sesión de lectura se ve en `V$SESSION.PROGRAM` como `NIIF` + 12 caracteres hexadecimales (sale de `ejecucion_id` y de la tabla). En Spark, la lectura corre en un grupo de trabajos con la misma marca.
2. Un hilo en el driver revisa cada `segundos_entre_revisiones`. En cada revisión mira si Spark terminó tareas y abre una conexión corta a Oracle (programa `NIIF-VIGILANTE`, consulta con tope de 20 s), consulta `V$SESSION`, `V$SQL.ROWS_PROCESSED` y `V$SESSION_LONGOPS.SOFAR` y la cierra.
3. Con eso clasifica la tabla:

| Estado | Cuándo | Qué hace |
|---|---|---|
| Trabajando | Spark terminó tareas, subieron las filas o la lectura en Oracle, o la sesión está `ACTIVE` esperando algo distinto de `Idle` | Nada: cuenta de cero |
| Quieta | La sesión existe pero nada avanza | Tras `revisiones_sin_avance` revisiones seguidas, cancela la tabla |
| Sin sesión | La sesión se vio, desapareció (la cerró la DBA o se cayó) y Spark no avanza | Tras `revisiones_sin_avance` revisiones seguidas, cancela la tabla |
| Sesión no ubicada | Nunca se vio la sesión | Avisa una vez; no cancela |
| Sin vigilancia de Oracle | La consulta a Oracle está apagada | Solo informa; nunca cancela |

4. Cancelar es detener el grupo de trabajos de Spark de esa tabla. El error (`cancelled job group`) entra al reintento por tabla, así que la tabla se vuelve a extraer completa. Si se agotan los intentos, el job falla con `ERROR_REINTENTOS_AGOTADOS_ORACLE`.

```
 Revisión (cada 60 s)
    │
    ├─ ¿Spark terminó tareas o Oracle avanzó? ── sí ──▶ Trabajando (contador a 0)
    │                    no
    ├─ ¿La sesión está? ── sí ──▶ Quieta ─────┐
    │                    no                     ├─ 5 revisiones seguidas ──▶ cancela la tabla ──▶ reintento
    └─ ¿Ya se había visto? ── sí ──▶ Sin sesión ┘
                         no ──▶ Sesión no ubicada (avisa, no cancela)
```

**Sesiones de Oracle.** `max_sesiones_oracle` es solo para las lecturas del job. La conexión del vigilante va aparte: dura menos de un segundo, usa 1 sesión propia y no se descuenta del tope. Si el usuario de Oracle tiene permiso, el vigilante se activa aunque el tope sea 1. Ejemplo: con `max_sesiones_oracle` 9, las tablas usan hasta 9 sesiones y el vigilante 1 más, por momentos.

**Se apaga solo** (evento `ADVERTENCIA_VIGILANCIA_ORACLE_DESACTIVADA`, con `motivo` y `efecto`) y queda solo la parte de Spark, que nunca cancela, en estos casos:
- `vigilar_sesion_oracle` en `false`;
- el usuario de Oracle no tiene permiso sobre las vistas (`ORA-00942`, `ORA-01031`, `ORA-04043`);
- la consulta falla 3 veces seguidas.

**Permiso que hace falta en Oracle:** `SELECT` sobre `V_$SESSION`, `V_$SQL` y `V_$SESSION_LONGOPS` para el usuario de la conexión del job (`GV_$` si la base es RAC, sin validar). Sin el permiso, el job no falla: el vigilante se apaga solo.

**Claves** (bloque `vigilante_actividad` dentro de `control_extraccion`):

| Clave | Por defecto | Qué hace |
|---|---|---|
| `habilitado` | `true` | Enciende el vigilante |
| `segundos_entre_revisiones` | `60` | Cada cuánto revisa |
| `revisiones_sin_avance` | `5` | Revisiones seguidas sin avance antes de cancelar la tabla |
| `minutos_aviso_sesion_larga` | `80` | Minutos de una sesión antes de avisar que se acerca al límite de la DBA (aviso único, no cancela) |
| `revisiones_entre_reportes` | `5` | Cada cuántas revisiones deja el reporte `ACTIVIDAD_TABLA` |
| `vigilar_sesion_oracle` | `true` | Consulta Oracle; en `false` solo mira Spark |
| `vistas_globales_oracle` | `false` | Usa `GV$` en vez de `V$` (base RAC) |

Si el job lee varios casos a la vez (Emisiones), se combinan: se apaga si un caso lo apaga, y se toma la revisión más frecuente, el aviso más temprano y la mayor cantidad de `revisiones_sin_avance` (la más paciente).

**Qué deja en el log de CloudWatch:**

| Evento | Nivel | Campos clave |
|---|---|---|
| `VIGILANCIA_ACTIVIDAD_INICIADA` | INFO | `segundos_entre_revisiones`, `vigilancia_oracle` y `sesiones_vigilancia` (1 si consulta Oracle, 0 si no) |
| `ACTIVIDAD_TABLA` | INFO | `estado`, `sesion_oracle`, `filas_oracle`, `avance_lectura_oracle`, `tareas_activas`, `tareas_terminadas` |
| `ADVERTENCIA_SESION_CERCA_DEL_LIMITE_DBA` | WARN | `minutos`, `minutos_aviso`, `motivo`, `efecto` |
| `ADVERTENCIA_SESION_ORACLE_NO_UBICADA` | WARN | `sesion_oracle`, `motivo`, `efecto` |
| `ADVERTENCIA_TABLA_CANCELADA_POR_VIGILANTE` | WARN | `estado` que la causó, `motivo`, `efecto` |
| `ADVERTENCIA_VIGILANCIA_ORACLE_DESACTIVADA` | WARN | `motivo`, `efecto` |

**Estado por job:**

| Job | Sonda | Reintento | Vigilante | Clientes AWS acotados | Claves en cfg | Claves en `cnf-mallas` |
|---|---|---|---|---|---|---|
| Extracción de Emisiones (`data-datalake-niif-pcr-emisiones-glue-job`) | Sí | Sí | Sí (2026-12-17) | Sí (2026-12-17) | Sí (`control_extraccion` en los 3 `config_extraccion_<caso>.json`) | Sí (`controlExtraccion` de la fila `EXTRACCION` de PCR Vida, Generales y Satélites, en DEV y QA; en PRD publicado el 2026-12-24) |
| Extracción de Primas Cedidas (`data-datalake-niif-pcr-cedidas-glue-job`, `src/ceded_extraction`) | Sí (2026-12-17) | Sí (2026-12-17) | Sí (2026-12-17) | Sí | Sí (`control_extraccion` en `config_extraccion_primas_cedidas.json`) | Sí (`config.control_extraccion` de la fila `EXTRACCION`, en DEV y QA; en PRD publicado el 2026-12-24) |

Las claves de la sonda, del reintento y del vigilante ya están en las filas `EXTRACCION` de `cnf-mallas` de DEV y QA, y en PRD se publicaron en la sesión del 2026-12-24. Si alguna clave falta en la fila, el job usa el valor por defecto de esta sección.

- En Cedidas, la configuradora publica la fila `config` de `cnf-mallas` completa, así que no necesita cambios: basta con cargar el JSON de cfg en la fila `EXTRACCION`.
- En Emisiones, la configuradora copia `controlExtraccion` completo de la fila de extracción de cada caso a `control_extraccion`. Tampoco necesita cambios: las claves se agregan en esa fila.

**Dónde se prende o se apaga (validado en el código el 2026-12-29).** Prender o apagar el vigilante no requiere cambiar código ni desplegar: es solo configuración. El valor que vale es el de `cnf-mallas`:

```
DynamoDB cnf-mallas  ──(lambda configuradora)──►  S3: config_extraccion_<caso>.json  ──►  job de extracción
   (aquí se cambia)                                 (se sobrescribe en cada ejecución)      (lo lee al arrancar)
```

| Caso | Fila de `cnf-mallas` (PK / SK) | Ruta del bloque dentro de la fila |
|---|---|---|
| PCR Vida | `MALLA#PCR_VIDA` / `EXTRACCION` | `asignar.controlExtraccion.vigilante_actividad` |
| Generales | `MALLA#GENERALES` / `EXTRACCION` | `asignar.controlExtraccion.vigilante_actividad` |
| Satélites | `MALLA#SATELITES` / `EXTRACCION` | `asignar.controlExtraccion.vigilante_actividad` |
| Primas Cedidas | `MALLA#PRIMAS_CEDIDAS` / `EXTRACCION` | `asignar.config.control_extraccion.vigilante_actividad` (ruta distinta a la de los otros tres) |

- **Cómo llega al job:** en Cedidas, la configuradora escribe en S3 la parte `config` de la fila tal como está (`niif_configuration/application/ceded_configurator.py`). En Emisiones, copia `controlExtraccion` en `control_extraccion` (`niif_configuration/domain/emissions.py`, función `build_extraction_config`).
- **Qué interruptor usar:** con `habilitado` en `false` se apaga todo el vigilante, Spark y Oracle. Con `vigilar_sesion_oracle` en `false` se apaga solo la consulta a Oracle y se sigue vigilando Spark. Si la clave no está, el job la toma como `true`.
- **Si no coinciden, gana `cnf-mallas`.** El JSON del repo `cfg-datalake-niif-config-s3` (`src/<caso>/config_extraccion_<caso>.json`) es la versión en Git y no la lee nadie al ejecutar. Si el repo dice `false` y la fila de `cnf-mallas` dice `true`, el vigilante queda **prendido**. Un JSON de S3 editado a mano también se pierde en la siguiente ejecución de la configuradora.
- **Pasos para cambiarlo:**
  1. Cambiar la clave en la fila de `cnf-mallas` del caso. La carga la hace DevOps; en PRD, en la sesión del paso a producción.
  2. Dejar el mismo valor en el JSON del repo `cfg-datalake-niif-config-s3`, para que DEV, QA y PRD queden iguales.
  3. Ejecutar la configuradora para que publique el JSON en S3.
  4. El job toma el valor en su siguiente ejecución. Se confirma en el log con `VIGILANCIA_ACTIVIDAD_INICIADA` (`vigilancia_oracle` y `sesiones_vigilancia`) o con `ADVERTENCIA_VIGILANCIA_ORACLE_DESACTIVADA`.

#### Vigilante por capas (diseño aprobado el 2026-12-29; código y configuración listos, por probar en QA)

Reemplaza la decisión descrita arriba cuando se despliegue. Aplica a todo job que lea Oracle: Emisiones, Primas Cedidas y los flujos que vienen. El roadmap, con archivos, pruebas y orden, está en [roadmap-vigilante-capas.md](PCR/01-Emisiones-Cedidas/vigilante/roadmap-vigilante-capas.md). No toca cifras: solo la vigilancia de las sesiones, el reintento de una tabla y sus claves.

**Por qué cambia (comprobado en las pruebas de escenarios del código actual):**
- Si la consulta del vigilante a Oracle falla 3 veces, el vigilante pasa a solo Spark y nunca cancela.
- Una sesión `ACTIVE` en espera cuenta como trabajo aunque nada avance.
- Suma las filas de todas las sesiones: cuando termina una partición, la suma baja y las que siguen leyendo parecen quietas.
- El reintento usa el mismo vigilante del intento anterior y relanza a los 30 s sin verificar que Oracle cerró la sesión.
- Cancela cuando la sesión desaparece (`SIN_SESION`), que también pasa cuando una partición termina bien.

```
┌─────────────────────────────────────────────────────────────────────┐
│ CAPA 1 · Sonda TCP_KEEPIDLE (por el session-ttl 3600 del firewall)  │
├─────────────────────────────────────────────────────────────────────┤
│ CAPA 2 · Vigilante: ¿Oracle sigue haciendo la tarea?                │
│   Contadores por sesión: lecturas lógicas, lecturas físicas y bytes │
│   enviados (V$SESSTAT), SOFAR (V$SESSION_LONGOPS), filas en Spark.  │
│   Si algo sube, sigue esperando, sin tope. Si nada sube durante     │
│   minutos_sin_avance (por flujo), la lectura está trabada.          │
├─────────────────────────────────────────────────────────────────────┤
│ CAPA 3 · Reintento controlado (intentos_conexion_oracle, def. 3)    │
│   cancelar → pausa 120 s → verificar cierre en V$SESSION           │
│   (Oracle tiene que responder) → relanzar solo esa tabla            │
│   intento 2: ventana +20 %  ·  intento 3: ventana +50 %  ·  WARN    │
├─────────────────────────────────────────────────────────────────────┤
│ CAPA 4 · Timeout de lectura (minutos_sin_datos_oracle)              │
│   Respaldo si la cancelación no llega a Oracle.                     │
├─────────────────────────────────────────────────────────────────────┤
│ CAPA 5 · Tope de Glue por ejecución de fase (Timeout de StartJobRun)│
└─────────────────────────────────────────────────────────────────────┘
```

**Reglas:**
- El avance se compara sesión por sesión (`SID`, `SERIAL#`), contra la revisión anterior de esa misma sesión. Una sesión nueva cuenta como avance.
- Solo se cancela una sesión `TRABADA`: existe y nada subió durante la ventana del intento. Se cancela una vez por intento. `SIN_SESION`, `SESION_NO_UBICADA` y `SIN_VIGILANCIA_ORACLE` solo avisan.
- Sin permiso a `V$SESSTAT`, el vigilante sigue con la consulta sin contadores y lo avisa (`ADVERTENCIA_VIGILANCIA_SIN_CONTADORES_ORACLE`). En ese modo cuenta como trabajo una sesión `ACTIVE` en CPU o esperando I/O; una sesión bloqueada no cuenta.
- Si las sesiones no cierran dentro de `minutos_espera_cierre`, el job no relanza: falla con `ERROR_SESIONES_ORACLE_SIN_CERRAR` (con `SID` y `SERIAL#`). Si Oracle no responde la consulta de cierre, falla con `ERROR_ORACLE_SIN_RESPUESTA`. Nunca quedan sesiones de más.
- La marca de sesión no cambia (`NIIF` + 12 caracteres de un SHA-256 de la ejecución y la tabla). Es la misma en todos los intentos, así que la verificación por marca alcanza para no duplicar sesiones.
- Con el vigilante en `true`, si falta una clave se usa el valor por defecto y el arranque emite `ADVERTENCIA_VIGILANTE_CON_VALORES_POR_DEFECTO` (WARN). Una clave que ya no se usa (por ejemplo, `revisiones_sin_avance`) emite `ADVERTENCIA_VIGILANTE_CLAVES_SIN_EFECTO`. `VIGILANCIA_ACTIVIDAD_INICIADA` deja todos los valores efectivos.
- Los reintentos y las recuperaciones tras reintento son WARN.
- Solo el job reintenta contra Oracle. Glue queda con `max_retries = 0`. El `Retry` de las Step Functions solo atiende errores al lanzar el job (`Glue.ConcurrentRunsExceededException`, `Glue.AWSGlueException`, `Glue.OperationTimeoutException`, `Glue.InternalServiceException`); un job que falla llega como `States.TaskFailed`, que no está en ningún `Retry`, y va al `Catch` de la malla. Así no se suman reintentos de varias capas (comprobado en DEV el 2026-12-29 con las definiciones desplegadas de `niif-dev-emisiones`, `niif-dev-primas-cedidas` y `niif-dev-extraccion-primas-cedidas`, y con las 6 últimas ejecuciones fallidas).

**Por qué el avance se mide sesión por sesión (visto en DEV el 2026-12-29, regla para todo flujo nuevo).** En una lectura partida, cada partición es una sesión de Oracle propia y las sesiones terminan en momentos distintos. Si el vigilante suma los contadores de todas y compara la suma con el máximo visto, cada vez que una partición termina bien la suma baja y la tabla parece quieta.

Ejemplo real: Primas Cedidas, fase `03C_DETAIL`, tabla `reinsuranceoperationdetail`, 134 minutos con reportes cada 5 minutos. El vigilante anterior (suma y máximo) marcó `QUIETA` 4 veces:

| Hora (Bogotá) | Tareas activas | Suma de filas en Oracle | Qué pasó de verdad |
|---|---|---|---|
| 22:03 a 22:08 | 7 → 6 | 2.330 M → 2.098 M | Terminó una partición y su contador salió de la suma |
| 22:44 a 22:49 | 6 → 5 | 3.088 M → 2.621 M | Lo mismo |
| 22:54 a 22:59 | 2 → 1 | 1.314 M → 679 M | Lo mismo |
| 22:59 a 23:04 | 1 | 679 M → 703 M | La única sesión siguió leyendo, pero quedó por debajo del máximo de 3.088 M |

Oracle o Spark avanzaron en los 26 intervalos; el hueco real más largo fue de menos de 5 minutos. Con una ventana corta, el vigilante anterior habría cancelado una tabla sana.

Cómo lo resuelve el código (`src/niif_glue_common/domain/activity_watch.py` del repo `data-datalake-niif-pcr-cedidas-glue-job`, igual en todos los repos que copian `niif_glue_common`):
- Guarda los contadores de cada sesión por `SID` y `SERIAL#`, en lugar de sumarlos (`TableWatch._oracle_moved`).
- Hay avance si sube cualquier contador de cualquier sesión: filas, avance de lectura, lecturas lógicas o lecturas físicas. Una sesión nueva también cuenta como avance.
- Cuando una sesión termina, sus contadores no restan a las demás.
- Las tareas terminadas de Spark también cuentan como avance (`TableWatch.observe`). En el ejemplo subieron de 221 a 222, de 222 a 223 y de 226 a 227 justo en esos reportes.
- Con el código nuevo, el caso de las 22:59 a 23:04 queda `TRABAJANDO`: las filas de la única sesión subieron de 679 M a 703 M.

**Por qué se compara contra la revisión anterior y no contra el máximo (visto en DEV el 2026-12-30, regla para todo flujo nuevo).** El contador de filas que da Oracle (`V$SQL.ROWS_PROCESSED`) no es de la sesión sino del cursor (`SQL_ID`):
- lo comparten las sesiones que ejecutan la misma consulta (en `04C_PROPERTY`, 9 sesiones con 3 `SQL_ID`);
- acumula ejecuciones anteriores del mismo cursor (el segundo intento arrancó en 30.252 M filas);
- puede bajar de golpe sin que la lectura pare.

Ejemplo real: Primas Cedidas, fase `04C_PROPERTY`, tabla `reinsuranceoperationproperty`, ejecución `PRIMAS-CEDIDAS-202606-20261229222131` con el vigilante anterior. La lectura avanzó todo el tiempo y aun así se canceló 3 veces, hasta que el job falló después de 11,2 horas:

| Hora (Bogotá) | Suma de filas en Oracle | Qué pasó de verdad | Qué hizo el vigilante anterior |
|---|---|---|---|
| 06:19 a 06:24 | 27.620 M → 24.122 M | Terminó una de las 9 partes y su contador salió de la suma | `QUIETA` |
| 06:34 a 07:00 | 20.754 M → 21.949 M | Las 7 partes siguieron leyendo, por debajo del máximo | `QUIETA` y canceló a las 07:00 |
| 07:30 a 07:35 | 31.232 M → 1.536 M | Con las mismas 9 sesiones, el contador del cursor cayó de golpe | `QUIETA` |
| 07:35 a 10:28 | 1.536 M → 12.663 M | La lectura siguió, unos 350 M cada 5 minutos | `QUIETA` y canceló a las 10:28 |
| 10:29 | sin sesión | El tercer intento todavía no abría la sesión de Oracle | Canceló al minuto (no reiniciaba la cuenta entre intentos) |

Comparar cada sesión contra su propio máximo no alcanza: después de una caída como la de las 07:35, el contador tarda horas en superar el máximo viejo y la tabla parece quieta aunque esté leyendo.

Cómo lo resuelve el código (mismo archivo):
- Se guarda la última lectura de cada sesión y se compara contra ella (`TableWatch._oracle_moved`). Una subida cuenta como avance; una bajada solo reinicia la base.
- Una sesión trabada de verdad no mueve sus contadores, así que se sigue cancelando al cumplir la ventana.
- Cada intento arranca con su propia cuenta y `SIN_SESION` no cancela (`ActivityWatchdog.retrying`).
- Límite conocido: como el contador es del cursor, una sesión trabada que comparte `SQL_ID` con otra que avanza se ve en movimiento. La decisión es por tabla, así que el resultado no cambia.
- Pruebas de estos casos (caída de golpe, sierra, caída a cero, acumulado del intento anterior, 9 sesiones del mismo cursor) en `tests/common/test_vigilante_contadores.py`.

Un flujo nuevo que lea Oracle por particiones usa esta misma librería; no se escribe un vigilante propio que sume contadores ni que compare contra el máximo.

**Claves nuevas** en `control_extraccion.vigilante_actividad`, una configuración por flujo en su fila `EXTRACCION` de `cnf-mallas`:

| Clave | Por defecto |
|---|---|
| `minutos_sin_avance` (reemplaza a `revisiones_sin_avance`) | `59` |
| `porcentajes_extra_por_intento` | `[0, 20, 50]` |
| `minutos_espera_cierre` | `10` |

Los intentos siguen en `control_extraccion.intentos_conexion_oracle` (3). La pausa del reintento va en `control_extraccion.segundos_pausa_reintento_oracle` (120 s, fija), junto a las demás claves de la resiliencia.

**Valores por flujo:** lo medido en ejecuciones pasadas más un 30 %. Emisiones usa 59 minutos (59, 71 y 89 por intento): sale de la tabla más lenta (`oavdeudores`, 45 min 14 s) y se confirma en QA. Primas Cedidas usa 39 (39, 47 y 59): sale de la ventana de 30 minutos con la que se ejecutó en DEV el 2026-12-29 sin cancelar ninguna tabla; en `03C_DETAIL` el hueco real más largo fue de menos de 5 minutos. Un flujo nuevo toma su ventana del mismo modo, con sus propios tiempos medidos.

**Capa 4 encendida (2026-12-29, para probar en QA):** `minutos_sin_datos_oracle` = 120 en las 3 filas `EXTRACCION` de Emisiones y 90 en la de Primas Cedidas, en `cnf-mallas` y en los JSON de `cfg-datalake-niif-config-s3`. Va por encima de la ventana del tercer intento (89 y 59). El corte llega como `Socket read timed out`, que entra al reintento controlado de la capa 3. En Emisiones, si un caso deja `0`, el job toma sin límite para los 3 (`execution_resilience`), así que los 3 casos llevan el mismo valor. Riesgo conocido: corta una lectura sana que pase más de ese tiempo sin mandar datos por la conexión, aunque Oracle esté trabajando; se revisa en QA con `vigilante medir`.

**Permiso adicional en Oracle:** `SELECT` sobre `V_$SESSTAT` y `V_$STATNAME` para el usuario de la conexión del job. No bloquea el despliegue: sin él, el vigilante trabaja sin contadores. No usa `V$SQL_MONITOR`, que exige la licencia Tuning Pack.

---

## 9. Lista de verificación de cada componente
- [ ] Línea base de tiempos medida antes de tocar el código.
- [ ] Una rama por fase (modular → deuda técnica → observabilidad → tiempos), con commits cortos de un solo tema.
- [ ] Capas `domain`, `application`, `adapters/inbound`, `adapters/outbound` y `config`, con la prueba de arquitectura pasando.
- [ ] **Ningún comentario ni docstring** en `src/` ni en `tests/`.
- [ ] **Ningún parámetro ni variable quemada:** rutas, buckets, ambientes, cuentas, periodos, tablas, consultas y topes salen de la configuración o de los argumentos; sin valores por defecto que apunten a algo concreto.
- [ ] Cobertura de 80 % o más y pruebas de caracterización con las mismas salidas que el código original.
- [ ] Recibe el `ejecucion_id` por su canal y emite `EJECUCION_ID_RESUELTO`.
- [ ] El ID sale en todas las líneas de log y dentro de todo lo que entrega (columna, archivo de control, registro o metadatos).
- [ ] Logs con el contrato `niif17-log/1`, cortos, sin datos personales ni trazas completas.
- [ ] `COMPONENTE_*`, `PASO_*`, `ERROR_CLASIFICADO` y métricas en `NIIF17/<componente>`.
- [ ] Todo `WARN` trae `motivo` y `efecto`, y todo `ERROR` trae `error_codigo`, `error_accion` y `error_detalle`. Lo exige la prueba de observabilidad del componente: el doble de eventos falla si alguno sale sin esos campos.
- [ ] Parámetros de lectura con los nombres del catálogo (8.3): `max_sesiones_oracle` decide el paralelo (regla global de 8.2, 9 por defecto, opera con 1); lectura partida y filtro en Spark apagados por defecto.
- [ ] Si lee Oracle: sonda TCP en todas las lecturas JDBC y reintento por tabla solo ante conexión perdida (3 intentos por defecto), con las claves en `control_extraccion` (8.7).
- [ ] Ningún fallo deja el job abierto: el error se relanza sin `job.commit()`, los eventos se envían a CloudWatch antes de salir y los clientes de AWS tienen tiempo máximo e intentos acotados (8.7).
- [ ] Cada paso, reintento y fallo queda en el log de CloudWatch del componente, con una prueba que lo comprueba.
- [ ] Tiempo medido antes y después en DEV, con cifras iguales.
- [ ] Configuración actualizada en el mismo cambio (JSON de `cfg-datalake-niif-config-s3`, `cnf-mallas` y configuradora).
- [ ] Lo que le toca a DevOps, anotado: `--EJECUCION_ID` en la Step Function, permiso de métricas y X-Ray o logs de la Step Function.

---

## 10. Componentes, proceso PCR y orden
### 10.1 Componentes
Repo base de los jobs genéricos: `data-datalake-niif-rmd-ext-estandar-glue-job`, que usan las 6 mallas ALFAPRD. Rama de trabajo: `feature/modular-rmd-ext-estandar`; por ahora solo tiene la red de caracterización y las carpetas vacías.

| Componente | Carpeta | Estado |
|---|---|---|
| Proceso PCR (4 mallas; empieza por Emisiones) | `PCR\`, una carpeta por malla (10.2) | Emisiones: extracción modular con observabilidad, en 2:09 h. Mallas 2 a 4 en construcción (Manuel) |
| Extracción (Oracle a Bronce; estándar y Emisiones) | [`Extraccion\`](Extraccion/README.md) | En diseño: modelo de Víctor validado contra el código y medido en DEV |
| Validación técnica | (por crear) | Sin empezar |
| Remediación (Bronce a Silver base) | (por crear) | Sin empezar. Diseño ya conocido: reglas activables por configuración (ver la ficha del repo en la memoria) |
| SCD (Silver a Gold) | (por crear) | Corregido sin modular en `bugfix/scd-freno-periodo` (`Tareas\Fixs\primasARL\`) |

Cada componente nuevo lleva su carpeta aquí, con un `README.md` propio (alcance, estado verificado, línea base, brechas y plan) y sus diseños. Las reglas no se repiten en esa carpeta: se cumplen las secciones 1 a 9 de este documento.

### 10.2 Proceso PCR: 4 mallas en cadena
PCR es un proceso de **4 mallas en cadena**. Cada una extrae, prepara y se certifica antes de que corra la siguiente (reunión con Víctor del 2026-11-25, `Docs\05-arquitectura\Reuniones\Extraccion\`).

| # | Malla | Qué produce | Certifica | Consulta base | Estado |
|---|---|---|---|---|---|
| 1 | [Emisiones](PCR/01-emisiones/README.md) | Primas emitidas (PCR Vida, Generales y Satélites) | Operaciones | `M1_EMISIONES.sql` | **Extracción modular y observable, en 2:09 h** (antes 5:21 h, cifras iguales). Es la base de las demás |
| 2 | [Primas Cedidas](PCR/02-primas-cedidas/README.md) | Primas cedidas a reaseguradores | Operaciones | `M2_PRIMAS_CEDIDAS.sql` | Línea base medida en DEV: 28,3 h y 561,9 DPU-hora. Siguiente: código modular |
| 3 | [Reaseguros](PCR/03-reaseguros/README.md) | Primas de reaseguros | Área de Reaseguros | `M3_REASEGUROS.sql` | En construcción (línea base de Manuel) |
| 4 | [Primas PCR](PCR/04-primas-pcr/README.md) | `pcr_detalle`, `pcr_totales` y `pcr_comisiones` | Actuaría | `M4_PRIMAS_PCR.sql` | En construcción (línea base de Manuel) |

- La malla de las 99 tablas para Analítica (primer día de cada mes) no es parte de PCR.
- **Nuestro trabajo es optimizar lo que ya existe.** Manuel construye la versión base de cada malla. Cuando una malla queda construida, entra a este plan con su propia carpeta.

Carpetas de cada malla:

```
PCR\
└── NN-<malla>\
    ├── README.md              alcance, línea base, hallazgos y plan de la malla
    ├── tiempos\
    │   └── registro-tiempos.csv   cada medición, fuente del gráfico de la entrega
    └── validaciones\
        ├── scripts\           scripts y consultas de validación (solo lectura)
        └── salidas\           lo que devolvió cada script, con el mismo nombre del script y la fecha
```

### 10.3 Lo que falta para cerrar el ID de punta a punta
| Qué | Quién |
|---|---|
| Que la Step Function pase `--EJECUCION_ID` = `$$.Execution.Name` a cada job y `ejecucionId` a cada lambda | DevOps (IaC) |
| Permiso `cloudwatch:PutMetricData` en el rol de cada job, limitado a su espacio `NIIF17/<componente>` | DevOps (IaC) |
| Logs de la Step Function y X-Ray en lambdas | DevOps (IaC) |
| Que validación, remediación, Silver, SCD y certificación reciban el mismo ID y usen el mismo contrato | Nosotros, al modularizar cada componente |

### 10.4 Orden propuesto
1. **Extracción.** Es la etapa que más tiempo y costo consume, la que más carga la fuente Oracle y la que tiene un lineamiento nuevo de Víctor (2026-11-20).
2. **Remediación y validación técnica.** Comparten el contrato `parametros_extraccion.json`.
3. **SCD.** Ya está corregido; se modulariza al final, sobre la red de pruebas que ya existe.
