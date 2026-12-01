# Plan de trabajo: repo `data-datalake-niif-pcr-cedidas-glue-job`

Parte de la [malla 2 de PCR (Primas Cedidas)](README.md). Base: la rama `quality` del repo (commit `9adb82c`, del 2026-11-28). Las líneas citadas son de esa versión. Todo lo de esta página se comprobó leyendo el código; lo que falta confirmar en DEV está marcado.

## Objetivo
El mismo de Emisiones, según el estándar de [Modularización](../../README.md). El componente sale con las cuatro cosas, sin dejar ninguna para después:

1. **Código modular y limpio:** arquitectura hexagonal, sin comentarios y con pruebas que aseguran que los resultados no cambian (estándar, secciones 4 y 5).
2. **Deuda técnica cerrada junto con su configuración:** JSON de `cfg-datalake-niif-config-s3`, `cnf-mallas` y configuradora en el mismo cambio.
3. **Observabilidad en tres niveles** con un solo `ejecucion_id` que entra, viaja y sale del componente (secciones 6 y 7).
4. **Menos tiempo, con las cifras iguales.** Meta: **1,5 h como máximo** para la extracción completa de la malla (sección 8).

Sale cuando cumple la [lista de verificación](#lista-de-verificación-del-estándar-sección-9) de abajo. Emisiones es el ejemplo: lo que ya existe allá (contrato de log, ID de ejecución, telemetría, métricas por `PutMetricData`, pool de sesiones y pausa) se reutiliza con el mismo diseño, no se reinventa.

## Qué hay hoy en el repo
| Archivo | Estado |
|---|---|
| `src/jobs/extraccion_estandar_cedida.py` | El job de extracción, 312 líneas en un solo archivo. Una fase por corrida |
| `src/jobs/validacion_tecnica_cedidas.py` | 1.088 líneas. Copia de la validación de Emisiones |
| `tests/` | **No existe** |
| `tox.ini` | Corre `pytest tests` (carpeta inexistente), cobertura mínima 0 y excluye `src/**.py` |
| `tox.init`, `Dockerfile` | Vacíos |
| `README.md` | Nombra archivos (`..._primas_cedidas.py`, `Makefile`, `requirements.txt`, `run_local.sh`) y tablas (`ANP_*`, `PRV_*`) que no son los del repo |
| `Jenkinsfile` | `glueJobsNiffPipeline`, publica `src/` en `s3://niif-<amb>-assets/glue-resources/pcr-cedidas`. Emisiones usa `glueJobsPipelineNiif`: *por confirmar* con DevOps si es otro pipeline o un error de nombre |

## Paso 0. Medir lo que ya corrió en DEV (antes de tocar nada)
Regla del estándar: medir primero. Script: `validaciones\scripts\medir-tiempos-cedidas-dev.sh` (solo lectura). Preguntas que responde:
1. ¿Qué jobs y qué Step Function corren la malla, con qué clúster y qué argumentos?
2. ¿El script desplegado es el de `quality`?
3. ¿Cuánto tarda cada fase y cada lote completo, y cuántas DPU-hora gasta? Es el "antes" contra la meta de 1,5 h.
4. ¿Qué método usó cada fase (`IN_KEYS` o lectura completa) y con cuántas llaves?
5. ¿Existen el `READY` y las tablas `em_*` de Emisiones, y cuándo se escribieron?
6. ¿Existe el `parametros_extraccion.json` que exige la validación técnica?

Con la salida se fija la línea base en `tiempos\registro-tiempos.csv` (niveles job, fase y tabla, como Emisiones).

## Paso 1. Código modular y limpio (estándar, secciones 4 y 5)
**Fase 1 hecha sobre `quality` (2026-11-30):** 7 commits en `feature/pcr-cedidas-modular`. Paquete hexagonal completo, script de entrada delgado y copia de referencia del job anterior. 204 pruebas en Docker, 100 % de cobertura. La equivalencia se prueba con Spark real: el job anterior y el nuevo corren con los mismos datos en 4 escenarios (lectura por llaves, lectura completa, sin acuerdos y fase sin rama), y se comparan el estado, el archivo de control, cada lectura a Oracle, cada dataset escrito y los errores. Falta: el merge con la entrega de Manuel (1.4) y la deuda técnica (1.9).

**Avance (2026-11-30), rama `feature/pcr-cedidas-modular` desde `quality`.** Por decisión del usuario, primero va lo que no depende de qué versión del script quede como base, mientras se suben los componentes nuevos de la malla. Tres commits:
1. "Entorno de pruebas de Cedidas": Dockerfile, dependencias, `conftest.py`, `tox.ini` y Sonar midiendo `src` sin el script del job; se quita `tox.init`.
2. "Paquete hexagonal de la extracción de Cedidas": capas de `ceded_extraction` y prueba de arquitectura.
3. "Compilador de SQL y estrategia de llaves de Cedidas": SQL por ventana, por llaves (`IN` en grupos) y de lectura completa, límites, método según las llaves, validación de contrato, fase y ventana, y rutas. Ese código es igual en `quality` y en la versión de DEV del 29 nov.

104 pruebas en verde en Docker (Python 3.8, como Jenkins), 100 % de cobertura del paquete. Las pruebas de equivalencia cargan las funciones del script actual sin ejecutarlo y las comparan con el código nuevo usando la configuración real de las 17 fuentes. Cambios a propósito en el SQL o en las rutas hacen fallar las pruebas.

**Espera a la versión base:** la copia de referencia y la caracterización del flujo, el `READY` y el universo con `em_*`, de dónde sale `num_partitions` (`lectura_completa` en `quality`, `estrategia_llaves` en DEV) y el `parametros_extraccion.json`.

1. Rama `feature/pcr-cedidas-modular` desde `quality`.
2. Copia de referencia del job en `tests/fixtures/referencia/`, idéntica (única excepción a la regla de comentarios).
3. Pruebas de caracterización contra esa copia, con dobles de Spark, Glue y S3:
   - el SQL que arma cada fase (ventana, `IN` por grupos de 900, `MIN`/`MAX` y lectura completa);
   - la elección del método según el número de llaves (0, hasta 5.000, más de 5.000);
   - el control del `READY` (estado y periodo), las fases válidas y la regla de `VENTANA_ID = 0`;
   - el archivo de control de cada fase y las columnas que agrega la escritura.
4. Paquete hexagonal con las mismas capas de Emisiones. Nombre del paquete *propuesta*: `ceded_extraction`.
   ```text
   src/
   ├── jobs/extraccion_estandar_cedida.py   solo llama a run_job()
   └── ceded_extraction/
       ├── domain/            execution_id, log_contract, metrics, error_taxonomy, sql_compiler, phase_plan, key_strategy
       ├── application/       run_extraction, run_phases, extract_dataset, tracing, contract_telemetry, metrics_buffer, ports
       ├── adapters/inbound/  glue_job
       ├── adapters/outbound/ s3_store, oracle_reader, parquet_writer, glue_connection, cloudwatch_metrics, stdout_events
       ├── config/            composition, settings
       └── transformations.py semijoin con el universo, columnas técnicas, deduplicación
   ```
   Las piezas de lectura se copian del paquete `emissions_extraction` (rama `feature/pcr-emisiones-tiempos`), como pide el [catálogo común](../../README.md#82-parámetros-de-lectura-reutilizables), y no se reescriben:
   - `domain/concurrency_policy.py`, `read_plan.py` y `table_tuning.py`;
   - `application/parallel_runs.py`;
   - `adapters/outbound/glue_connection.py` y `oracle_reader.py`.

   `domain/spark_filter.py` y `application/spark_contexts.py` no se copian: el filtro en Spark no aplica a Cedidas (el catálogo lo explica en "Cuándo aplica cada uno").
5. `tests/test_architecture.py` copiado de Emisiones: falla si una capa importa lo que no debe.
6. Sin valores quemados: 5.000, 900, 20, 20.000, 500.000 y el driver salen de la configuración; eventos, métricas y campos de log son constantes en `domain/`. Se quita la función `semi` sin uso.
7. `tox.ini`, `Dockerfile`, `requirements.txt` y el README del repo reales. Cobertura de 80 % o más.

## Paso 2. Deuda técnica, junto con su configuración
Cada punto toca código y configuración en el mismo cambio. Hoy la configuración solo existe en S3 de DEV: el primer paso es traerla a `cfg-datalake-niif-config-s3` (con la salida de la sección 7 del script).

| Tema | En el código | Corrección propuesta |
|---|---|---|
| Contrato con la validación | La extracción deja un archivo de control por fase; la validación lee `parametros_extraccion.json` | Un solo contrato: la extracción publica el `parametros_extraccion.json` del lote, como Emisiones, que es el que leen validación y remediación. Se confirma con la salida de DEV |
| Dependencia de Emisiones | Lee `em_3`, `em_opr`, `em_pub_acu` y `em_st_cob`, que ningún job de los repos produce | Se decide con la salida de DEV: quién las produce y con qué contrato. Sin eso la malla no corre |
| Valores fijos | 5.000, 900, 20, 20.000, 500.000 y el driver de Oracle, con valor por defecto en el código | Todo en la configuración, sin valores por defecto que oculten un error |
| Errores | Siempre `SUCCESS`; un error de Spark sale sin clasificar | `ERROR_CLASIFICADO` y estado real del lote; el error se relanza |
| IaC | Ni el job ni la Step Function están en la IaC | Solicitud a DevOps, con la definición que hoy corre en DEV |

### Configuración con los nombres del catálogo común
Cedidas tiene parámetros de lectura propios (`ventanas`, `estrategia_llaves`, `conexion.fetchsize`). Se pasan a los nombres del [catálogo común](../../README.md#83-el-catálogo); el mapa clave por clave está en la sección "Ejemplo: Primas Cedidas" de ese documento y no se repite aquí. Reglas del catálogo que aplican:
1. **Apagados por defecto.** En los pasos 1 a 3 el código sigue leyendo las claves de hoy y da el mismo resultado; las claves del catálogo se agregan en el paso 5, apagadas, y se encienden una por una.
2. **Mismos nombres que Emisiones.** Solo la lectura por llaves sin tabla completa (punto 2 del paso 5) no tiene equivalente; su nombre se define al diseñarla y se agrega al catálogo.
3. **Tipos validados en `cargar_configuracion`**, antes de tocar Oracle.
4. **Eventos `CONCURRENCIA_APLICADA` y `ADVERTENCIA_CLAVES_SIN_EFECTO`**, como en Emisiones.
5. **`cnf-mallas` y configuradora en el mismo cambio.** En DEV la Step Function completa (`niif-dev-primas-cedidas`) arranca con `ConfigurarPrimasCedidas`, una lambda. *Por confirmar:* cuál es y si rearma el JSON de configuración, que hoy está solo en S3 (`primas-cedidas/config_extraccion_primas_cedidas.json`).

## Paso 3. El `ejecucion_id` (estándar, sección 6)
| Punto del estándar | Hoy en Cedidas (código) | Cambio |
|---|---|---|
| 3.1 Estructura | Llega `--ID_EJECUCION`, obligatorio, sin validar (`:11-14`) | Validar 1 a 80 caracteres, letras, números, `_` y `-`. Formato `<MALLA>-<periodo>-<AAAAMMDDTHHMMSSZ>`; el código de la malla está *por confirmar* (la configuradora aún no maneja Cedidas) |
| 3.2 Cómo llega | `--ID_EJECUCION` | Acepta `--EJECUCION_ID` (canal del estándar) como opcional. *Propuesta:* `--ID_EJECUCION` se sigue aceptando mientras la orquestación de DEV lo envíe; si llegan los dos y no coinciden, error de configuración clasificado. Si no llega o es inválido, ID de respaldo con sufijo UUID4 de 12 y evento `EJECUCION_ID_RESUELTO` con su origen |
| 3.3 Propagación interna | Se usa directo de los argumentos | Se fija una vez en el contexto del log y en la configuración en memoria; nunca como dimensión de métrica |
| 3.4 Lo que entrega | Ya va en la columna `id_ejecucion` de cada fila (`:186`) y en el archivo de control (`:308`) | Se mantiene, y va también en el `parametros_extraccion.json` del lote |
| Dato de otro componente | El `READY` de Emisiones trae su `id_ejecucion` y se copia como `ready_emisiones` (`:308`) | *Propuesta:* es el ID de otra malla, no se compara con el propio; queda como `id_ejecucion_emisiones` en `EJECUCION_ID_RESUELTO` para cruzar las dos corridas |

## Paso 4. Observabilidad en tres niveles (estándar, sección 7)
- **Logs:** contrato `niif17-log/1` en cada línea, con `malla`, `etapa`, `periodo_negocio`, `lote_cargue_id` y `ejecucion_id`. Hoy hay un solo `print` del estado al final (`:312`).
- **Eventos mínimos:** `COMPONENTE_INICIO`/`COMPONENTE_FIN`, `EJECUCION_ID_RESUELTO`, `PASO_INICIO`/`PASO_FIN`, `ERROR_CLASIFICADO` y `METRICAS`, más los propios de la malla (por ejemplo `FASE_INICIO` y `DATASET_FIN` con método de lectura, llaves y filas).
- **Métricas:** `NIIF17/Extraccion` (el mismo espacio de Emisiones; la dimensión `malla` las separa), `DuracionMs`, `FilasSalida` y `Errores`, por `PutMetricData` en lotes. Si no se publican, `ADVERTENCIA_METRICAS_NO_PUBLICADAS` y el job sigue.
- **Trazas por logs.** Tramos propuestos:
  ```text
  extraccion_cedidas (componente)
  ├── cargar_configuracion
  ├── resolver_conexion
  ├── validar_dependencia_emisiones
  ├── cargar_universo
  └── extraer_fase ── extraer_dataset ─┬ leer_llaves
                                        ├ leer_oracle
                                        └ escribir_bronce
  ```
  Lectura y escritura se miden por separado desde el principio (en Emisiones llegó después).

## Paso 5. Tiempo: 1,5 h como máximo, sin tocar Oracle (estándar, sección 8)
Las propuestas salen de lo verificado en el código; se confirman o descartan con la medición del paso 0 y con los `PASO_FIN` del paso 4.

**Medido en el paso 0 (2026-11-30):** las 6 fases lentas leen la tabla completa y se quedan con el 1,0 % al 1,5 % de las filas. Ejemplos:
- `04C`: 94 M de 6.195 M filas, en 570 min;
- `02`: 4,04 M de 417 M filas, leyendo la tabla 20 veces.

**El paralelo solo no alcanza.** La cadena `02` → `03A` → `03B` → `03C` → `04C` suma 1.251,9 de 1.695,9 min, y cada fase usa las llaves de la anterior. Aunque todo lo demás corra a la vez, esa cadena sigue tardando unas 21 h. Hay que bajar el tiempo de cada eslabón: dejar de leer tablas completas (puntos 2 y 3) ataca el 97 %.

Los parámetros van con los nombres del [catálogo común](../../README.md#83-el-catálogo):
1. **Tope de sesiones** (`max_sesiones_oracle` = 9, `max_particiones_jdbc`): hoy cada lectura completa abre 20 particiones sin tope global (`estrategia_llaves.num_partitions`, `:98-103`).
2. **Lectura por llaves sin tabla completa:** con más de 5.000 llaves hoy se recorren tablas de 442 a 6.195 millones de filas para quedarse con el 1 % (`:161-164`). Se lee por rangos de llave con semijoin exacto (opción D, [diseno-lectura-por-rangos.md](../../Extraccion/diseno-lectura-por-rangos.md)) o en lotes de `IN`. Las columnas de cruce tienen índice en Oracle. Es la única pieza sin equivalente en el catálogo: su nombre se define al diseñarla.
3. **Fase 2 en una sola lectura:** hoy 20 ventanas `MOD(ABS(COR_ID))` recorren `REINSURANCEOPERATION` 20 veces (`:48-63`). Primero, `lectura_paralela` por rangos de `COR_ID`: una lectura repartida, dentro del tope de sesiones. Después, por las llaves del universo, con la pieza del punto 2 (`COR_ID` tiene el índice `IX_RO_CXT01`).
4. **Una corrida con todas las fases y paralelo entre ramas** (`modo_fase`, `max_concurrencia_jdbc`): hoy son 15 corridas de Glue en serie, cada una con su arranque y su lectura de `em_*`. Dependencias (`:226-303`):
   - `01`, `05A`, `05B` y `07` no dependen de otra fase;
   - `05C` depende de `05B`; `06A`, de `02`; `06B`, de `06A`;
   - `03A`, de `02`; `03B`, de `03A`; `03C`, de `03B`; `04A` a `04D`, de `03C`.

   Así, `05`, `06` y `07` corren junto a la cadena `03`, no después.
5. **Reanudar** (`permitir_reanudacion`): reemplaza el archivo de control por fase como forma de no repetir lo ya leído. En la línea base hubo 24 corridas repetidas o fallidas (83,5 DPU-hora).
6. **Ajustes:** `fetchsize` por tabla y `particiones_escritura` (hoy `coalesce(4)` fijo); conteo sin releer el parquet (`:189-195`).
7. **Diagnóstico:** `medir_lectura` en la primera corrida del paso 5, para separar lectura de Oracle y escritura.
8. Lo que dependa de otros se pide: índices al DBA (por Víctor), workers y argumentos a DevOps.

Cada cambio se mide en DEV y pasa la prueba de equivalencia: conteo, suma de control de montos y diferencia exacta igual a 0.

## Paso 6. Entrega
- Código en la rama del repo corporativo, por PR, y despliegue por Jenkins.
- Configuración en `cfg-datalake-niif-config-s3`, `cnf-mallas` y la configuradora, en el mismo cambio.
- Solicitud a DevOps: job y Step Function en la IaC, `--extra-py-files`, `--EJECUCION_ID` = `$$.Execution.Name` y `cloudwatch:PutMetricData` limitado a `NIIF17/Extraccion`.
- Evidencia de antes y después en `validaciones\salidas\` y en `tiempos\registro-tiempos.csv`.

## Lista de verificación del estándar (sección 9)
| Punto | Hoy |
|---|---|
| Capas `domain`, `application`, `adapters/inbound`, `adapters/outbound` y `config`, con la prueba de arquitectura | No: un solo script |
| Sin comentarios ni docstrings; sin valores quemados; cobertura de 80 % o más | No: comentarios, valores fijos y sin pruebas |
| Pruebas de caracterización: mismas salidas que el código original | No |
| Recibe el `ejecucion_id` por su canal y emite `EJECUCION_ID_RESUELTO` | No: `--ID_EJECUCION` sin validar |
| El ID en todas las líneas de log y en todo lo que entrega | Parcial: columna y archivo de control sí; logs no |
| Logs `niif17-log/1`, cortos, sin datos personales ni trazas completas | No |
| `COMPONENTE_*`, `PASO_*`, `ERROR_CLASIFICADO` y métricas en `NIIF17/<componente>` | No |
| Tiempo medido antes y después en DEV, con cifras iguales | Antes, sí: 28,3 h y 561,9 DPU-hora (paso 0, 2026-11-30). Después: pendiente |
| Configuración actualizada en el mismo cambio | No: la configuración no está versionada |
| Lo de DevOps anotado | Paso 6 |

## Preguntas abiertas
1. ¿Quién produce las tablas `em_*` y el `READY` de Emisiones que lee esta malla?
   - **Respondida en parte (DEV, 2026-11-30):** el paso `PrepararReutilizablesEmisiones` de la Step Function `niif-dev-primas-cedidas` llama al job `niif-dev-preparacion-reutilizables-emisiones`.
   - **Falta:** su código y su repo.
2. ¿Qué pieza arma el `parametros_extraccion.json` que lee la validación técnica?
   - **Respondida:** la versión de DEV del 29 nov del script de extracción. Nunca ha corrido y no está en `quality`.
3. ¿Qué orquesta las 15 fases en DEV (Step Function, otro job o a mano)?
   - **Respondida:** las fases `01` y `02` se lanzaron a mano.
   - La Step Function `niif-dev-extraccion-primas-cedidas` corrió de `03A` a `07` en 21,7 h.
   - `niif-dev-primas-cedidas` (la malla completa) no tiene ejecuciones exitosas.
4. ¿`glueJobsNiffPipeline` existe en la librería de Jenkins?
5. ¿Cuál es el código de la malla para el `ejecucion_id`?
   - **En DEV:** `PC`. La ejecución se llama `PC-<periodo>-<AAAAMMDDhhmmss>`, con la hora de Colombia.
   - **Falta:** confirmar si se queda `PC` y pasar la hora a UTC con la `Z`.
6. **Nueva:** ¿qué versión del script de extracción hizo la línea base? El script actual de DEV es posterior a la corrida.
7. **Nueva:** ¿la versión de DEV del 29 nov conserva el arranque (fase, conexión, `READY` y universo)? En la diferencia con `quality` esas líneas desaparecen.
