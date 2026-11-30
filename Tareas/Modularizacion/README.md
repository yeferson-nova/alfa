# Modularización de componentes

Tarea transversal, abierta el 2026-11-20. Reúne el trabajo de pasar los componentes del medallón a código modular: jobs de Glue, lambdas y los demás. En el mismo cambio se cierran los temas técnicos abiertos de cada componente, se deja lista la observabilidad y se bajan los tiempos.

**Este documento es el estándar para todos los componentes.** El job de extracción de PCR Emisiones es el primero que lo cumple y sirve de ejemplo en cada sección.

## Índice
1. [Objetivo](#objetivo)
2. [Reglas de trabajo](#reglas-de-trabajo)
3. [Arquitectura modular](#1-arquitectura-modular)
4. [Código limpio](#2-código-limpio)
5. [El identificador de ejecución](#3-el-identificador-de-ejecución-ejecucion_id)
6. [Observabilidad en tres niveles](#4-observabilidad-en-tres-niveles)
7. [Reducción de tiempos](#5-reducción-de-tiempos)
8. [Lista de verificación](#6-lista-de-verificación-de-cada-componente)
9. [Componentes y orden](#componentes)

## Objetivo
Cada componente que se modulariza sale con cuatro cosas, sin dejar ninguna para después:

1. **Código modular y limpio.** Arquitectura hexagonal según `Docs\08-estandares-desarrollo\estandar-lambdas-python.md`, sin comentarios en el código y con pruebas que aseguran que los resultados no cambian.
2. **Deuda técnica cerrada.** Las brechas del componente se corrigen junto con su configuración: el JSON de `cfg-datalake-niif-config-s3`, el registro de DynamoDB `cnf-mallas` y lo que publica la lambda configuradora. Un arreglo que solo toca código no se da por cerrado.
3. **Observabilidad en tres niveles.** Logs, métricas y trazas, con un solo `ejecucion_id` que entra, viaja y sale del componente (`Docs\06-brechas\roadmap-observabilidad.md`).
4. **Menos tiempo de ejecución.** Se mide cada paso y se baja el tiempo sin cambiar una sola cifra. Ejemplo: la extracción de PCR Emisiones pasó de 5:21 h a 2:09 h (−60 %). La meta es 1,5 h.

## Reglas de trabajo
- **Medir antes de cambiar.** Toda optimización se justifica con una medición en DEV, antes y después.
- **Los resultados no cambian.** Cada cambio pasa una comparación de equivalencia: conteo, suma de control de montos y diferencia exacta igual a 0.
- **No suponer.** Lo que no está comprobado en código, en DEV o en un documento se marca como *hipótesis* o *propuesta*.
- **DevOps despliega.** Nosotros entregamos el código y la configuración en un zip con el nombre del recurso.

---

## 1. Arquitectura modular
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

## 2. Código limpio
- **Sin comentarios ni docstrings** en `src/` ni en `tests/`. Los nombres explican la intención. La única excepción es la copia del código original que se guarda para las pruebas de equivalencia (`tests/fixtures/referencia/`), que queda idéntica.
- **Sin valores quemados.** Tablas, consultas, rutas, buckets y concurrencia vienen de la configuración o de los argumentos. Los nombres de eventos, métricas y campos de log son constantes con nombre propio en `domain/`.
- **PEP 8 e identificadores en inglés.** Los contratos externos en español (campos del JSON, eventos de log) se conservan como constantes.
- **Pruebas que protegen el resultado:**
  - pruebas de caracterización: el SQL, las rutas y las salidas comparadas contra el código original;
  - pruebas por capa;
  - la prueba de arquitectura;
  - cobertura de 80 % o más.
- **Nunca se silencia un error.** Se clasifica, se registra una vez y se relanza.

## 3. El identificador de ejecución (`ejecucion_id`)
Un solo ID por corrida, de punta a punta: desde la Step Function hasta la certificación y el cierre. Ningún componente lo regenera si lo recibió.

### 3.1 Estructura
El ID es el nombre de la ejecución de la Step Function. Lo pone la lambda configuradora cuando la arranca:

```text
EMISIONES-202610-20261130T134253Z
│         │      └─ AAAAMMDDTHHMMSSZ: fecha y hora UTC en que arrancó la corrida
│         └─ periodo de negocio
└─ código de la malla, en mayúscula
```

- **Validez:** de 1 a 80 caracteres; solo letras, números, `_` y `-`. Es el mismo límite que tienen los nombres de ejecución de Step Functions.
- **Si un componente tiene que generarlo** (solo como respaldo, ver 3.2), agrega 12 caracteres hexadecimales de un UUID4 para que no se repita: `EMISIONES-202610-20261130T134253Z-a1b2c3d4e5f6`.
- **No es el lote.** El `lote_cargue_id` es el número del lote que fija la configuradora y viaja aparte.
- **No es el `request_id`.** El `request_id` identifica una ejecución puntual del componente: el `JOB_RUN_ID` de Glue (`jr_…`) o el `aws_request_id` de la lambda. Un reintento cambia el `request_id`, no el `ejecucion_id`.

### 3.2 Cómo llega a un componente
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
- **Generar un ID es un respaldo, no el camino normal.** Si un componente genera su ID, la corrida se puede seguir dentro de él, pero se corta el hilo con el paso anterior. Por eso el evento guarda los IDs recibidos.

**Ejemplo, PCR Emisiones:** el job acepta `--EJECUCION_ID` como opcional. Hoy la Step Function no lo envía, así que el job genera el suyo (`GENERADO_EN_EXTRACCION`). En el evento `EJECUCION_ID_RESUELTO` guarda también el `id_ejecucion` que publicó la configuradora en el JSON del caso.

### 3.3 Cómo se propaga dentro del componente
- Se fija una vez en el contexto del log. Desde ahí sale en **todas** las líneas, también en las de los hilos paralelos.
- Se reemplaza en la configuración en memoria, para que todas las piezas usen el mismo valor.
- **No va como dimensión de métrica:** cada valor distinto crearía una métrica nueva, y se cobra. Va en la línea de log de la métrica.

### 3.4 Cómo lo entrega al siguiente componente
El ID **viaja dentro de lo que el componente entrega**. Así el siguiente lo encuentra aunque nadie se lo pase por argumento:

| Lo que entrega | Dónde va el ID |
|---|---|
| Datos en S3 (Bronce, Silver, Gold) | Columna `id_ejecucion` en cada fila, junto a `periodo_negocio` y `lote_cargue_id` |
| Archivo de control para el paso siguiente (por ejemplo, `parametros_extraccion.json`) | Campo `id_ejecucion` |
| Registro en DynamoDB (certificación, trazabilidad, enlaces cortos) | Atributo del ID junto al `certCode`. Si la certificación junta varias corridas, va la lista `ejecucionesOrigen` |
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

## 4. Observabilidad en tres niveles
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

### 4.1 Nivel 1: logs claros y cortos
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
- **Nivel:** `INFO` para lo normal, `WARN` para los `ADVERTENCIA_*` y `ERROR` para `ERROR_CLASIFICADO`.
- **Errores:** `ERROR_CLASIFICADO` sale una sola vez por error y lleva:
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

### 4.2 Nivel 2: métricas
- **Espacio de nombres:** `NIIF17/<componente>` (Emisiones: `NIIF17/Extraccion`).
- **Métricas:** `DuracionMs`, `FilasEntrada`, `FilasSalida`, `FilasCuarentena`, `Errores` y `Reintentos`, según aplique.
- **Dimensiones de pocos valores:** `ambiente`, `malla`, `etapa`, `paso` y `resultado`. **Nunca** `ejecucion_id`, `cert_code` ni el periodo.
- **Cómo se publican:** en lambdas, con EMF dentro del log. En Glue, con `PutMetricData`, en lotes de hasta 1.000. Se envían al llenarse el lote y al cerrar el componente, también si falla. Así quedó la extracción de Emisiones.
- **Si no se pueden publicar,** sale `ADVERTENCIA_METRICAS_NO_PUBLICADAS` y el componente sigue: una métrica perdida no detiene una cifra regulatoria.

### 4.3 Nivel 3: trazas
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

### 4.4 Cómo seguir una corrida
Los logs de Glue quedan en el grupo `/aws-glue/jobs/output`; los de una lambda, en su propio grupo. La misma consulta sirve para todos los componentes:

```text
fields marcaTiempo, funcion, nivel, evento, paso, duracion_ms, resultado, error_codigo
| filter ejecucion_id = "EMISIONES-202610-20261130T134253Z"
| sort marcaTiempo asc
```

Para ver los pasos más lentos se filtra `evento = "PASO_FIN"` y se ordena por `duracion_ms desc`.

## 5. Reducción de tiempos
Cada componente que se modulariza debe salir más rápido. Lo que funcionó en PCR Emisiones sirve de guía:

1. **Medir primero, con la observabilidad del punto 4.** El `PASO_FIN` de cada tabla o paso dice dónde se va el tiempo. Solo se optimiza lo que la medición señala.
2. **Paralelo controlado por configuración.** Casos, núcleo común y tablas de una misma fase corren a la vez. Topes:
   - sesiones a la fuente: en Oracle, 9 como máximo, compartidas por todos los casos;
   - tablas a la vez por fase.

   Todos los topes se cambian en el JSON, sin desplegar.
3. **Lectura partida solo donde ayuda.** Las tablas grandes se leen en varias partes. No todas mejoran: se prueba tabla por tabla y se deja solo donde baja el tiempo.
4. **Comparar dentro de la misma corrida.** Oracle varía de 2 a 4 veces entre días. Una mejora solo vale si se compara en condiciones iguales, y siempre con las cifras iguales.
5. **Lo que depende de otros se pide, no se rodea.** Índices al DBA; permisos, argumentos y workers a DevOps.

| Componente | Antes | Después | Cómputo (DPU-hora) | Meta |
|---|---|---|---|---|
| Extracción PCR Emisiones | 5:21 h | 2:09 h (−60 %, cifras iguales en los 3 casos) | 107,1 → 42,9 | 1,5 h |

Detalle de la medición: `PCR\01-emisiones\optimizaciones-oracle.md`.

## 6. Lista de verificación de cada componente
- [ ] Capas `domain`, `application`, `adapters/inbound`, `adapters/outbound` y `config`, con la prueba de arquitectura pasando.
- [ ] Sin comentarios ni docstrings; sin valores quemados; cobertura de 80 % o más.
- [ ] Pruebas de caracterización: mismas salidas que el código original.
- [ ] Recibe el `ejecucion_id` por su canal y emite `EJECUCION_ID_RESUELTO`.
- [ ] El ID sale en todas las líneas de log y dentro de todo lo que entrega (columna, archivo de control, registro o metadatos).
- [ ] Logs con el contrato `niif17-log/1`, cortos, sin datos personales ni trazas completas.
- [ ] `COMPONENTE_*`, `PASO_*`, `ERROR_CLASIFICADO` y métricas en `NIIF17/<componente>`.
- [ ] Tiempo medido antes y después en DEV, con cifras iguales.
- [ ] Configuración actualizada en el mismo cambio (JSON de `cfg-datalake-niif-config-s3`, `cnf-mallas` y configuradora).
- [ ] Lo que le toca a DevOps, anotado: `--EJECUCION_ID` en la Step Function, permiso de métricas y X-Ray o logs de la Step Function.

---

## Componentes
Repo base: `data-datalake-niif-rmd-ext-estandar-glue-job` (jobs genéricos que usan las 6 mallas ALFAPRD). Rama de trabajo: `feature/modular-rmd-ext-estandar` (por ahora solo la red de caracterización y las carpetas vacías).

| Componente | Carpeta | Estado |
|---|---|---|
| Proceso PCR (4 mallas; empieza por Emisiones): extracción en 1,5 h como máximo, código modular y observabilidad | [`PCR\`](PCR/README.md) | Emisiones: extracción modular con observabilidad, en 2:09 h. Mallas 2 a 4 en construcción (Manuel) |
| Extracción (Oracle a Bronce; estándar y Emisiones) | [`Extraccion\`](Extraccion/README.md) | En diseño: modelo de Víctor validado contra el código y medido en DEV |
| Validación técnica | (por crear) | Sin empezar |
| Remediación (Bronce a Silver base) | (por crear) | Sin empezar. Diseño ya conocido: reglas activables por configuración (ver la ficha del repo en la memoria) |
| SCD (Silver a Gold) | (por crear) | Corregido sin modular en `bugfix/scd-freno-periodo` (`Tareas\Fixs\primasARL\`) |

Cada componente nuevo lleva su carpeta aquí, con un `README.md` (problema, estado verificado, brechas y plan) y sus diseños. Cumple las secciones 1 a 6 de este documento.

### Lo que falta para cerrar el ID de punta a punta
| Qué | Quién |
|---|---|
| Que la Step Function pase `--EJECUCION_ID` = `$$.Execution.Name` a cada job y `ejecucionId` a cada lambda | DevOps (IaC) |
| Permiso `cloudwatch:PutMetricData` en el rol de cada job, limitado a su espacio `NIIF17/<componente>` | DevOps (IaC) |
| Logs de la Step Function y X-Ray en lambdas | DevOps (IaC) |
| Que validación, remediación, Silver, SCD y certificación reciban el mismo ID y usen el mismo contrato | Nosotros, al modularizar cada componente |

## Orden propuesto
1. **Extracción.** Es la etapa que más tiempo y costo consume, la que más carga la fuente Oracle y la que tiene un lineamiento nuevo de Víctor (2026-11-20).
2. **Remediación y validación técnica.** Comparten el contrato `parametros_extraccion.json`.
3. **SCD.** Ya está corregido; se modulariza al final, sobre la red de pruebas que ya existe.
