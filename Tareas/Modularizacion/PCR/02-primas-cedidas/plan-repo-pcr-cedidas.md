# Plan de trabajo: repo `data-datalake-niif-pcr-cedidas-glue-job`

Parte de la [malla 2 de PCR (Primas Cedidas)](README.md). Base: la rama `quality` del repo (commit `9adb82c`, del 2026-11-28). Las líneas citadas son de esa versión. Todo lo de esta página se comprobó leyendo el código; lo que falta confirmar en DEV está marcado.

## Objetivo
El mismo de Emisiones, según el estándar de [Modularización](../../README.md). El componente sale con las cuatro cosas, sin dejar ninguna para después:

1. **Código modular y limpio:** arquitectura hexagonal, sin comentarios y con pruebas que aseguran que los resultados no cambian (estándar, sección 1 y 2).
2. **Deuda técnica cerrada junto con su configuración:** JSON de `cfg-datalake-niif-config-s3`, `cnf-mallas` y configuradora en el mismo cambio.
3. **Observabilidad en tres niveles** con un solo `ejecucion_id` que entra, viaja y sale del componente (secciones 3 y 4).
4. **Menos tiempo, con las cifras iguales.** Meta: **1,5 h como máximo** para la extracción completa de la malla (sección 5).

Sale cuando cumple la [lista de verificación](#lista-de-verificación-del-estándar-sección-6) de abajo. Emisiones es el ejemplo: lo que ya existe allá (contrato de log, ID de ejecución, telemetría, métricas por `PutMetricData`, pool de sesiones y pausa) se reutiliza con el mismo diseño, no se reinventa.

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

## Paso 1. Código modular y limpio (estándar, secciones 1 y 2)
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

## Paso 3. El `ejecucion_id` (estándar, sección 3)
| Punto del estándar | Hoy en Cedidas (código) | Cambio |
|---|---|---|
| 3.1 Estructura | Llega `--ID_EJECUCION`, obligatorio, sin validar (`:11-14`) | Validar 1 a 80 caracteres, letras, números, `_` y `-`. Formato `<MALLA>-<periodo>-<AAAAMMDDTHHMMSSZ>`; el código de la malla está *por confirmar* (la configuradora aún no maneja Cedidas) |
| 3.2 Cómo llega | `--ID_EJECUCION` | Acepta `--EJECUCION_ID` (canal del estándar) como opcional. *Propuesta:* `--ID_EJECUCION` se sigue aceptando mientras la orquestación de DEV lo envíe; si llegan los dos y no coinciden, error de configuración clasificado. Si no llega o es inválido, ID de respaldo con sufijo UUID4 de 12 y evento `EJECUCION_ID_RESUELTO` con su origen |
| 3.3 Propagación interna | Se usa directo de los argumentos | Se fija una vez en el contexto del log y en la configuración en memoria; nunca como dimensión de métrica |
| 3.4 Lo que entrega | Ya va en la columna `id_ejecucion` de cada fila (`:186`) y en el archivo de control (`:308`) | Se mantiene, y va también en el `parametros_extraccion.json` del lote |
| Dato de otro componente | El `READY` de Emisiones trae su `id_ejecucion` y se copia como `ready_emisiones` (`:308`) | *Propuesta:* es el ID de otra malla, no se compara con el propio; queda como `id_ejecucion_emisiones` en `EJECUCION_ID_RESUELTO` para cruzar las dos corridas |

## Paso 4. Observabilidad en tres niveles (estándar, sección 4)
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

## Paso 5. Tiempo: 1,5 h como máximo, sin tocar Oracle (estándar, sección 5)
Las propuestas salen de lo verificado en el código; se confirman o descartan con la medición del paso 0 y con los `PASO_FIN` del paso 4.
1. **Pool de sesiones con tope:** la lectura completa abre 20 particiones por defecto (`:98-103`). Se lleva al mismo pool de Emisiones: **9 sesiones como máximo**, compartidas, y tablas por fase, todo en el JSON.
2. **Lectura por llaves sin tabla completa:** con más de 5.000 llaves hoy se recorren tablas de 417 a 6.195 millones de filas (`:161-164`). Leer por rangos de llave con semijoin exacto (opción D, [diseno-lectura-por-rangos.md](../../Extraccion/diseno-lectura-por-rangos.md)) o en lotes de `IN`. Las columnas de cruce tienen índice en Oracle.
3. **Fase 2 sin recorrer la tabla en cada ventana:** leer `REINSURANCEOPERATION` por las llaves del universo (`COR_ID` tiene el índice `IX_RO_CXT01`) en vez de `MOD(ABS(COR_ID))` (`:48-63`).
4. **Fases independientes en paralelo y menos corridas de Glue:** las fases 04A-04D dependen solo de `03C`; 05A y 05B solo de `em_pub_acu`; 06A de la fase 2 y 06B de 06A; 07 de nada (`:242-303`). Correrlas a la vez dentro del tope de sesiones, como el núcleo y los casos de Emisiones, y no pagar el arranque y la lectura del Bronce de Emisiones en cada fase.
5. **Lectura partida solo donde ayuda,** tabla por tabla, comparando dentro de la misma corrida (la Oracle de DEV varía de 2 a 4 veces entre días).
6. **Conteo sin releer el parquet** (`:189-195`) y `coalesce(4)` revisado con el volumen real.
7. Lo que dependa de otros se pide: índices al DBA (por Víctor), workers y argumentos a DevOps.

Cada cambio se mide en DEV y pasa la prueba de equivalencia: conteo, suma de control de montos y diferencia exacta igual a 0.

## Paso 6. Entrega
- Código en la rama del repo corporativo, por PR, y despliegue por Jenkins.
- Configuración en `cfg-datalake-niif-config-s3`, `cnf-mallas` y la configuradora, en el mismo cambio.
- Solicitud a DevOps: job y Step Function en la IaC, `--extra-py-files`, `--EJECUCION_ID` = `$$.Execution.Name` y `cloudwatch:PutMetricData` limitado a `NIIF17/Extraccion`.
- Evidencia de antes y después en `validaciones\salidas\` y en `tiempos\registro-tiempos.csv`.

## Lista de verificación del estándar (sección 6)
| Punto | Hoy |
|---|---|
| Capas `domain`, `application`, `adapters/inbound`, `adapters/outbound` y `config`, con la prueba de arquitectura | No: un solo script |
| Sin comentarios ni docstrings; sin valores quemados; cobertura de 80 % o más | No: comentarios, valores fijos y sin pruebas |
| Pruebas de caracterización: mismas salidas que el código original | No |
| Recibe el `ejecucion_id` por su canal y emite `EJECUCION_ID_RESUELTO` | No: `--ID_EJECUCION` sin validar |
| El ID en todas las líneas de log y en todo lo que entrega | Parcial: columna y archivo de control sí; logs no |
| Logs `niif17-log/1`, cortos, sin datos personales ni trazas completas | No |
| `COMPONENTE_*`, `PASO_*`, `ERROR_CLASIFICADO` y métricas en `NIIF17/<componente>` | No |
| Tiempo medido antes y después en DEV, con cifras iguales | No: falta el paso 0 |
| Configuración actualizada en el mismo cambio | No: la configuración no está versionada |
| Lo de DevOps anotado | Paso 6 |

## Preguntas abiertas
1. ¿Quién produce las tablas `em_*` y el `READY` de Emisiones que lee esta malla?
2. ¿Qué pieza arma el `parametros_extraccion.json` que lee la validación técnica?
3. ¿Qué orquesta las 15 fases en DEV (Step Function, otro job o a mano)?
4. ¿`glueJobsNiffPipeline` existe en la librería de Jenkins?
5. ¿Cuál es el código de la malla para el `ejecucion_id`?
