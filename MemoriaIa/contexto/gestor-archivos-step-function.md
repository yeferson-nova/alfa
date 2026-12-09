---
tipo: contexto
estado: vigente
actualizado: 2026-12-09
---
# Step Function `niif-<amb>-gestor-archivos`

> Carga por archivo de "Campos Única Vez" (landing → Bronce → Gold SCD). Tiene fijo un solo Excel: no recibe los CSV de parámetros actuariales. Revisado el 2026-12-09 en Git y en la consola de DEV.

## Dónde está
- Definición: `iac-analytics-datalake-niif-operations-manager`, `stacks/app-integration/step_functions/datafiles/niif_sfn_gestor_archivos.json`; declarada en DEV, QA y PRD (`parameters.tf`, `used_sfn`).
- Job `niif-<amb>-gestor-archivos`: script `glue-resources/primas-previsional/gestor_archivos_previsional.py` (`job_gestor_archivos` en `stacks/analytics/glue_jobs/parameters.tf`, con openpyxl); código en [[data-datalake-niif-primas-previsional-glue-job]] (`src/jobs/gestor_archivos_previsional.py`, exige `--USE_JSON_CONFIG true`). El `scd_gestor_archivos_previsional.py` es otro job (Gold SCD), no este.
- Configuración: `cfg-datalake-niif-config-s3`, `src/glue-resources/primas-previsional/niif17_campos_unica_vez.json` (caso) y `src/previsional/json_global_gestor_archivos.json` (global: tipos de dato, logs).

## Flujo
```
PrepararFechaCarga → GenerarLoteCargue (pipeline-estado, counter#campos_unica_vez)
→ job gestor-archivos (--CONFIG_KEY fijo = niif17_campos_unica_vez.json, --PERIOD NO_APLICA)
→ ValidarSalidaOUT (landing NIIF17_CAMPOS_UNICA_VEZ/OUT/…/CAMPOS_UNICA_VEZ.xlsx)
→ crawler Bronce → job gold-scd (previsional/niif17_reserva_matematica_cargue_unico_gold.json)
→ crawler Gold → RegistrarPipelineCompleto
Falla en cualquier paso → crawler de logs → RegistrarFalloPipeline
```

## Qué valida el job
- Un solo `CAMPOS_UNICA_VEZ.xlsx`, hoja `Hoja1`, en `s3://niif-<amb>-landing/NIIF17_CAMPOS_UNICA_VEZ/IN/`.
- Existencia, nombre, extensión, hoja, estructura y orden de columnas, nulos, tipos, dominios (ej. `RAMO`), cantidad de archivos, vacío, encabezados duplicados y duplicados.
- Válido: Bronce `NIIF17_CAMPOS_UNICA_VEZ/CAMPOS_UNICA_VEZ/` con `ID_LOTE_CARGUE` y número de registro (`overwrite`), archivo a `OUT`. Inválido: a `ERROR`, detalle en Silver `LOGS/FILES_VALIDATION/`.

## Uso real en DEV (consola, 2026-12-09)
- Creada el 11 sept 2026. 6 ejecuciones manuales `cargue-unico-*` en 15 meses: 3 fallidas el 29 sept, 2 fallidas y 1 exitosa el 22 oct (00:59, 7 min 20 s). Ninguna después. Es un cargue único, no periódico.
- QA: por confirmar con DevOps (`list-executions`).

## Límites y opciones
- No procesa los CSV de [[parametros-actuariales-prm]]: el `--CONFIG_KEY` está fijo.
- *Propuesta:* el job es genérico por JSON; con un JSON por parámetro y una ejecución que pase su `--CONFIG_KEY` podría cargarlos. No existe hoy.
- Las carpetas de landing las crea [[cfg-datalake-niif-params-s3-landing]].
