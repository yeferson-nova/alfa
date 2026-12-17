---
tipo: repo
estado: vigente
actualizado: 2026-12-16
repo: data-datalake-niif-cedidas-glue-job
categoria: glue
paso: "3 · Silver"
malla: pcr-cedidas
---
# data-datalake-niif-cedidas-glue-job
> Paso Silver de Primas Cedidas: un solo job de Glue. Es un repo distinto de `pcr-cedidas` (extracción y validación técnica).

## Rol en el flujo
- Va después de [[data-datalake-niif-pcr-cedidas-glue-job]]; usa la salida de Emisiones por su archivo `READY` ([[data-datalake-niif-pcr-emisiones-glue-job]]).
- El job lo declara [[iac-analytics-datalake-niif-operations-manager]] (`job_silver_primas_cedidas`, G.2X, 10 nodos, 180 min).

## Entradas y salidas
- Argumentos: `JOB_NAME`, `RUTA_CONFIG`, `RUTA_PARAMETROS_EXTRACCION`, `PERIODO_NEGOCIO`, `LOTE_CARGUE_ID`, `ID_EJECUCION`, `FECHA_INICIO`.
- Escribe la salida `silver_preparado_primas_cedidas` y un archivo de control, y actualiza `parametros_extraccion.json` (`estado_preparacion_silver`, ruta y conteo).
- Falla si quedan registros `IDENTIFICAR TIPO` y la config lo exige.

## Recursos AWS que toca
- S3 `niif-{env}-assets` (`glue-resources/primas-cedidas`, el pipeline publica `src/` con su carpeta `jobs/`) y los buckets Bronce y Silver.
- Lee de Emisiones `niif/emisiones/reutilizables/periodo_negocio=P/` (`em_opr`, `em_3`, `em_pub_acu`, `em_st_cob`) y exige su `READY.json`: si reutilizables falla, este job no corre.

## Código
- `src/jobs/silver_primas_cedidas.py` (131 líneas, muy densas): construye tablas intermedias `pc_*` y la salida final. Script único, sin pruebas.
- El `README.md` no coincide: describe extracción y validación, que no están en el repo.
- `Jenkinsfile`: `glueJobsNiffPipeline`.

## Estado
- En Alfa: `quality`, commit `3daff31c6e` (traído el 2026-12-16, sync `0f41f58` en `origin/main`).
- DEV (2026-12-16): el job `niif-dev-silver-primas-cedidas` usa `glue-resources/primas-cedidas/jobs/silver_primas_cedidas.py`, 20861 bytes (mismo tamaño que el repo), subido el 2026-12-07.
- Código nuevo nuestro: ninguno.

## Brechas y relacionadas
- Sin brechas con ID todavía. Hallazgos frente al README de Modularización: sin `--EJECUCION_ID` ni los 3 niveles; valores quemados (`rol_id == 8275`, tipos de contrato, nombres de propiedades); un `count()` por cada tabla `pc_*`; escribe el `parametros_extraccion.json` compartido; `tox.ini` con cobertura mínima 0 y archivos vacíos `Dockerfile` y `tox.init`.
- Relacionado: [[data-datalake-niif-pcr-cedidas-glue-job]]
