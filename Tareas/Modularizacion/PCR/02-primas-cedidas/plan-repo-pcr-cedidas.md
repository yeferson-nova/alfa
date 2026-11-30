# Plan de trabajo: repo `data-datalake-niif-pcr-cedidas-glue-job`

Parte de la [malla 2 de PCR (Primas Cedidas)](README.md). Base: la rama `quality` del repo (commit `9adb82c`, del 2026-11-28). Las líneas citadas son de esa versión. Todo lo de esta página se comprobó leyendo el código; lo que falta confirmar en DEV está marcado.

Sigue el mismo orden que el [plan de Emisiones](../01-emisiones/plan-repo-pcr-emisiones.md). Lo que ya existe en Emisiones (contrato de log, ID de ejecución, telemetría, pool de sesiones y pausa) se reutiliza con el mismo diseño, no se reinventa.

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
Script: `validaciones\scripts\medir-tiempos-dev.sh` (solo lectura). Preguntas que responde:
1. ¿Qué jobs y qué Step Function corren la malla, con qué clúster y qué argumentos?
2. ¿El script desplegado es el de `quality`?
3. ¿Cuánto tarda cada fase y cada lote completo, y cuántas DPU-hora gasta?
4. ¿Qué método usó cada fase (`IN_KEYS` o lectura completa) y con cuántas llaves?
5. ¿Existen el `READY` y las tablas `em_*` de Emisiones, y quién las dejó (fecha de escritura)?
6. ¿Existe el `parametros_extraccion.json` que exige la validación técnica?

Con la salida se fija la línea base en `tiempos\registro-tiempos.csv` y se decide la meta de tiempo de la malla (la del proceso PCR es 90 minutos).

## Paso 1. Red de seguridad y código modular (los resultados no cambian)
1. Rama `feature/pcr-cedidas-modular` desde `quality`.
2. Copia de referencia del job en `tests/fixtures/referencia/`, idéntica.
3. Pruebas de caracterización, con dobles de Spark, Glue y S3:
   - el SQL que arma cada fase (ventana, `IN` por grupos de 900, `MIN`/`MAX` y lectura completa);
   - la elección del método según el número de llaves (0, hasta 5.000, más de 5.000);
   - el control del `READY` (estado y periodo), las fases válidas y la regla de `VENTANA_ID = 0`;
   - el archivo de control de cada fase y las columnas que agrega la escritura.
4. Paquete hexagonal, con la misma estructura de Emisiones:
   - **dominio:** el modelo de configuración (contrato 3.0), el catálogo de fases, el compilador de SQL y la estrategia de lectura por llaves;
   - **aplicación:** el caso de uso "extraer fase" y los puertos;
   - **adaptadores:** Spark JDBC, Glue, S3 y telemetría;
   - **raíz de composición:** el script del job, delgado.
5. Limpieza: la función `semi` sin uso, los valores fijos pasan a constantes con nombre, `tox.ini` y `Dockerfile` reales, `requirements.txt` y el README del repo.
6. Cobertura de 80 % o más.

## Paso 2. Deuda técnica, junto con su configuración
Cada punto toca código y configuración en el mismo cambio. Hoy la configuración solo existe en S3 de DEV: el primer paso es traerla a `cfg-datalake-niif-config-s3` (con la salida de la sección 7 del script).

| Tema | En el código | Corrección propuesta |
|---|---|---|
| Contrato con la validación | La extracción deja un archivo de control por fase; la validación lee `parametros_extraccion.json` | Un solo contrato: la extracción publica el resumen del lote en el formato que lee la validación (como Emisiones), o la validación lee los archivos de control. Se decide con la salida de DEV |
| Dependencia de Emisiones | Lee `em_3`, `em_opr`, `em_pub_acu` y `em_st_cob`, que ningún job de los repos produce | Se decide con la salida de DEV: quién las produce y con qué contrato. Sin eso la malla no corre |
| Valores fijos | 5.000, 900, 20, 20.000, 500.000 y el driver de Oracle, con valor por defecto en el código | Todo en la configuración, sin valores por defecto que oculten un error |
| Errores | Siempre `SUCCESS`; un error de Spark sale sin clasificar | Errores clasificados y estado real del lote |
| ID de ejecución | `ID_EJECUCION` obligatorio y sin validar | Mismo comportamiento de Emisiones: si no llega o es inválido, se genera uno y se deja el evento `EJECUCION_ID_RESUELTO` |
| IaC | Ni el job ni la Step Function están en la IaC | Solicitud a DevOps, con la definición que hoy corre en DEV |

## Paso 3. Observabilidad en 3 niveles
Igual que Emisiones: contrato `niif17-log/1` en cada línea, `PASO_INICIO`/`PASO_FIN` por fase y por tabla con `duracion_ms`, `ERROR_CLASIFICADO` y métricas por `PutMetricData` (mismo permiso pendiente de DevOps). Lectura y escritura medidas por separado desde el principio.

## Paso 4. Tiempo, sin tocar Oracle
Las propuestas salen de lo verificado en el código; se confirman o descartan con la medición del paso 0.
1. **Pool de sesiones:** la lectura completa abre 20 particiones por defecto. Se lleva al mismo pool de Emisiones (`max_sesiones_oracle`, `max_particiones_jdbc`) para no pasar el tope acordado.
2. **Lectura por llaves sin tabla completa:** con más de 5.000 llaves, leer por rangos de llave con semijoin exacto (opción D, [diseno-lectura-por-rangos.md](../../Extraccion/diseno-lectura-por-rangos.md)) o en lotes de `IN`, en vez de recorrer tablas de 400 a 6.000 millones de filas. Las columnas de cruce tienen índice en Oracle.
3. **Fase 2 sin recorrer la tabla en cada ventana:** leer `REINSURANCEOPERATION` por las llaves del universo (`COR_ID` tiene el índice `IX_RO_CXT01`) en vez de `MOD(ABS(COR_ID))`.
4. **Menos corridas de Glue:** varias fases en una corrida, en el orden de sus dependencias (como el núcleo y los casos de Emisiones), para no pagar el arranque y la lectura del Bronce de Emisiones en cada fase. Se decide con la medición de cuánto pesa el arranque.
5. **Conteo sin releer el parquet** y `coalesce(4)` revisado con el volumen real.

Cada cambio se mide en DEV y pasa la prueba de equivalencia: mismas filas por tabla y diferencia 0.

## Paso 5. Entrega
- Código en la rama del repo corporativo, por PR, y despliegue por Jenkins.
- Configuración en `cfg-datalake-niif-config-s3` (y en `cnf-mallas` y la configuradora, si la malla entra a la configuradora).
- Solicitud a DevOps: job y Step Function en la IaC, `--extra-py-files`, `--EJECUCION_ID` y el permiso de métricas.
- Evidencia de antes y después en `validaciones\salidas\`.

## Preguntas abiertas
1. ¿Quién produce las tablas `em_*` y el `READY` de Emisiones que lee esta malla?
2. ¿Qué pieza arma el `parametros_extraccion.json` que lee la validación técnica?
3. ¿Qué orquesta las 15 fases en DEV (Step Function, otro job o a mano)?
4. ¿`glueJobsNiffPipeline` existe en la librería de Jenkins?
