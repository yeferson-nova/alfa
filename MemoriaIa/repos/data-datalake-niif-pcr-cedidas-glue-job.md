---
tipo: repo
estado: vigente
actualizado: 2026-11-30
repo: data-datalake-niif-pcr-cedidas-glue-job
categoria: glue
paso: "2 · Bronce (extracción) y validación técnica"
malla: pcr-cedidas
---
# data-datalake-niif-pcr-cedidas-glue-job
> Jobs de Glue de la malla Primas Cedidas (2 de 4 del proceso PCR): extracción Oracle a Bronce por fases y validación técnica. Versión inicial de Manuel, sin pruebas; el README no coincide con el código.

## Rol en el flujo
- Segunda malla del proceso PCR (Emisiones → Primas Cedidas → Reaseguros → Primas PCR; [[reunion-extraccion-victor]], [[proceso-pcr]]). Entrega prevista el 2026-12-05 ([[pendientes]]).
- **Depende de Emisiones:** antes de extraer exige el archivo `READY` de Emisiones (estado `READY` y mismo periodo) y lee su Bronce (`em_3`, `em_opr`, `em_pub_acu`, `em_st_cob`) para armar el universo de operaciones ([[data-datalake-niif-pcr-emisiones-glue-job]]).

## Entradas y salidas
- Extracción: argumentos `JOB_NAME`, `RUTA_CONFIG_EXTRACCION`, `PERIODO_NEGOCIO`, `LOTE_CARGUE_ID`, `ID_EJECUCION`, `FASE`, `VENTANA_ID`. Config con `version_contrato` 3.0 (otra versión falla). Cada corrida del job ejecuta **una fase**: `01_UNIVERSO`, `02_OPERACIONES` (por ventana: `MOD(ABS(llave), total)`), `03A`–`03C` (operación → grupo → componente → detalle), `04A`–`04D`, `05A`–`05C` (acuerdos), `06A`–`06B` (coberturas) y `07_CATALOGOS`.
- Cada fase lee las llaves de la anterior desde Bronce y consulta Oracle: hasta `limite_in` llaves (5.000) con `IN` en grupos de 900; más, lectura completa particionada con semi-join en Spark. Sale Parquet (`coalesce(4)`, con `periodo_negocio`, `lote_cargue_id`, `id_ejecucion`) y un archivo de control por fase (`salida.control_fase`).
- Validación técnica: entra `RUTA_CONFIG_VALIDACION` y `parametros_extraccion.json` (exige `estado_extraccion` `SUCCESS`). Deja `estado_validacion` y `estado_hallazgos_validacion`; no detiene el flujo.

## Recursos AWS que toca
- Conexión Glue a Oracle, S3 `niif-{env}-assets` (config y publicación en `glue-resources/pcr-cedidas`) y buckets Bronce. La IaC del job y de la Step Function: por confirmar en [[iac-analytics-datalake-niif-operations-manager]].

## Código
- `src/jobs/extraccion_estandar_cedida.py` (312 líneas) y `src/jobs/validacion_tecnica_cedidas.py` (1.088 líneas). Sin `tests/`; `Dockerfile` y `tox.init` vacíos. No es hexagonal.

## Estado
- En Alfa (traído el 2026-11-30): `origin/quality`, commit `9adb82c`. Otras ramas y despliegue: por confirmar.

## Brechas y relacionadas
- **README desactualizado (propuesta, sin ID):** nombra `extraccion_estandar_primas_cedidas.py` y `validacion_tecnica_primas_cedidas.py` (los archivos son `..._cedida.py` y `..._cedidas.py`), un árbol con `tests/`, `Makefile`, `requirements.txt` y `run_local.sh` que no existen, y una tabla de origen (`ANP_*`, `PRV_*`) que no es la del código (`REINSURANCEOPERATION*`, `RI_PARTICIPATION`...).
- **Sin pruebas ni calidad (propuesta):** `tox.ini` corre `pytest tests` (carpeta inexistente) con cobertura mínima 0 y `py38`/`py310`, mientras Sonar usa Python 3.12; el estándar pide pruebas ([[est-desarrollo-hexagonal]]).
- **Pipeline (por confirmar):** el `Jenkinsfile` llama `glueJobsNiffPipeline`; los demás repos de Glue usan `glueJobsPipeline` o `glueJobsPipelineNiif`.
- **Observabilidad (propuesta):** usa `print` y no el contrato `niif17-log/1` ([[roadmap-observabilidad]]).
- **Costo de lectura (propuesta):** cada dataset se relee de S3 para contarlo, y las llaves se cuentan y se traen al driver (`count` y `collect`) antes de armar el `IN`.
- Relacionado: [[oracle-acsele-pcr]], [[modularizacion-extraccion]], [[repo-alfa-repos]]
