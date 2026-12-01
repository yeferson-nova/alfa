---
tipo: repo
estado: vigente
actualizado: 2026-12-01
repo: data-datalake-niif-pcr-cedidas-glue-job
categoria: glue
paso: "2 · Bronce (extracción) y validación técnica"
malla: pcr-cedidas
---
# data-datalake-niif-pcr-cedidas-glue-job
> Jobs de Glue de la malla Primas Cedidas (2 de 4 del proceso PCR): extracción Oracle a Bronce por fases y validación técnica. Versión inicial de Manuel, sin pruebas; el README no coincide con el código.

## Rol en el flujo
- Segunda malla del proceso PCR (Emisiones → Primas Cedidas → Reaseguros → Primas PCR; [[reunion-extraccion-victor]], [[proceso-pcr]]). Entrega prevista el 2026-12-05 ([[pendientes]]).
- **Depende de Emisiones:** exige el archivo `READY` de Emisiones (estado `READY` y mismo periodo) y lee su Bronce (`em_3`, `em_opr`, `em_pub_acu`, `em_st_cob`) para armar el universo de operaciones ([[data-datalake-niif-pcr-emisiones-glue-job]]).

## Entradas y salidas
- Extracción: argumentos `JOB_NAME`, `RUTA_CONFIG_EXTRACCION`, `PERIODO_NEGOCIO`, `LOTE_CARGUE_ID`, `ID_EJECUCION`, `FASE`, `VENTANA_ID`. Config con `version_contrato` 3.0 (otra versión falla). Cada corrida del job ejecuta **una fase**: `01_UNIVERSO`, `02_OPERACIONES` (por ventana: `MOD(ABS(llave), total)`), `03A`–`03C` (operación → grupo → componente → detalle), `04A`–`04D`, `05A`–`05C` (acuerdos), `06A`–`06B` (coberturas) y `07_CATALOGOS`.
- Cada fase lee las llaves de la anterior desde Bronce y consulta Oracle: hasta `limite_in` llaves (5.000) con `IN` en grupos de 900; más, lectura completa particionada con semi-join en Spark. Sale Parquet (`coalesce(4)`, con `periodo_negocio`, `lote_cargue_id`, `id_ejecucion`) y un archivo de control por fase (`salida.control_fase`).
- Validación técnica: entra `RUTA_CONFIG_VALIDACION` y `parametros_extraccion.json` (exige `estado_extraccion` `SUCCESS`). Deja `estado_validacion` y `estado_hallazgos_validacion`; no detiene el flujo.

## Recursos AWS que toca
- Conexión Glue a Oracle, S3 `niif-{env}-assets` (config y `glue-resources/pcr-cedidas`) y buckets Bronce; sin IaC ([[iac-analytics-datalake-niif-operations-manager]]).

## Código
- En `quality`: `src/jobs/extraccion_estandar_cedida.py` (312 líneas) y `validacion_tecnica_cedidas.py` (1.088), sin pruebas ni hexagonal. Modular en curso (§Estado).

## Estado
- En Alfa (traído el 2026-11-30): `origin/quality`, commit `9adb82c`. Otras ramas y despliegue: por confirmar. Huellas sha256 (12) de `quality`: extracción `2904f364d82a`, validación `81e0f64a4e39`.
- **En el plan PCR desde el 2026-11-30** ([[proceso-pcr]]). Humano, con líneas citadas: `Tareas\Modularizacion\PCR\02-primas-cedidas\` (README, `plan-repo-pcr-cedidas.md`, `validaciones\scripts\medir-tiempos-cedidas-dev.sh`). Sin código cambiado.
- **En DEV (medido 2026-11-30, `validaciones\salidas\medir-tiempos-cedidas-dev-20261130-195549.txt`):** 6 jobs fuera de IaC (extracción G.2X×10, validación sin corridas, Silver, 3 de diagnóstico). **El job de extracción corre otro script:** `primas-cedidas/niif-dev-extraccion-estandar-primas-cedidas.py` (379 líneas, sha `59c1ebd928fb`), no el de `quality` que Jenkins publicó en `glue-resources/pcr-cedidas/jobs/`. La validación de DEV sí = `quality`.
- **Línea base (lote `20261126000946`; 01-02 a mano, 03A-07 por la Step Function `niif-dev-extraccion-primas-cedidas` en 1.304,3 min):** 1.695,9 min (28,3 h) y 561,9 DPU-h sumando la última corrida exitosa por fase/ventana; 03A→07 = 21,4 h (las "casi 20 h" del usuario). `04C` 570, `02` 412 (20 ventanas), `06B` 351, `03C` 144, `03B` 85, `06A` 78 min = 97 %. Meta 1,5 h (×19). En `tiempos\registro-tiempos.csv`.
- **2.ª medición (2026-11-30, `...-20261130-200625.txt`, fase 0 cerrada):** lectura completa confirmada en las 6 fases lentas (llaves 3,9-13,8 M; guarda 1,0-1,5 % de la tabla; la 02 lee `REINSURANCEOPERATION` 20 veces). Dos Step Functions fuera de IaC: `niif-dev-extraccion-primas-cedidas` (15 fases) y `niif-dev-primas-cedidas` (malla completa, 0 ejecuciones exitosas, valida con `niif-dev-val-tecnica-emisiones`); ejecución `PC-<periodo>-<AAAAMMDDhhmmss>` en hora Colombia. `READY` y `em_*` existen (24 nov), por el nombre de `niif-dev-preparacion-reutilizables-emisiones`.
- **Versión de la línea base desconocida:** el script de DEV es del 29 nov 04:03 UTC, posterior a la corrida; escribe `parametros_extraccion.json` pero en su diferencia con `quality` desaparece el arranque (`JDBC`, `RESULTS`, `universe`...): fallaría con `NameError`; nunca corrió. Decisión pendiente del usuario: base del paso 1 (`quality` o DEV). Hay una entrega de Manuel "COMPONENTES ACTUALIZADOS DE PRIMAS CEDIDAS" (30 nov: jobs, configuraciones, Step Functions, lambda del caso, CNF/PRG, IAM, notificación) pendiente de subir a los repos.
- **Fase 1 (modular) hecha sobre `quality` (2026-11-30), rama `feature/pcr-cedidas-modular` en `alfa-repos`, 7 commits locales sin enviar** (`324446e`, `937a5af`, `de3c575`, `7a9e5f8`, `8772981`, `99eda41`, `26c98bc`). Paquete `ceded_extraction` hexagonal, script de entrada delgado, copia de referencia en `tests/fixtures/referencia/`. 204 pruebas en Docker, 100 % de cobertura (mínimo 80 %). Equivalencia con Spark real: el job anterior y el nuevo corren en mundos idénticos (S3, Glue y Oracle simulados; Oracle filtra por `MOD` e `IN`) en 4 escenarios y se comparan estado, control, cada lectura JDBC, cada parquet y las llamadas al Job. Pendiente: 1.4 (merge con la entrega de Manuel) y 1.9 (deuda técnica).

## Brechas y relacionadas
Verificadas en código el 2026-11-30; reciben ID cuando DEV las confirme.
- **Lectura completa con más de 5.000 llaves** (`:161-164`) en 20 particiones por defecto (`:98-103`, 20 sesiones a Oracle) sobre tablas de 417 a 6.195 M filas ([[oracle-acsele-pcr]]); fase 2 recorre `REINSURANCEOPERATION` por ventana sin usar `IX_RO_CXT01`. **Confirmado en DEV (2026-11-30):** pone el 97 % del tiempo y descarta ~99 % de lo leído. Ruta crítica `02`→`03A`→`03B`→`03C`→`04C` = 1.252 de 1.696 min: el paralelo solo no llega a la meta. Parámetros propios → catálogo común ([[proceso-pcr]] §Parámetros de lectura comunes).
- **Contrato roto:** la validación exige `parametros_extraccion.json` (`:445-459` de la validación); la extracción solo escribe `control_fase` (`:305-311`).
- **`em_*` y `READY` sin productor** en los repos (tablas intermedias de `M1_EMISIONES.sql`, `:212-220`); en DEV existen y los arma un job fuera de los repos conocidos.
- Sin IaC (job ni Step Function), sin JSON en `cfg-datalake-niif-config-s3` ni módulo en la configuradora.
- Calidad: siempre `SUCCESS`, `print` sin `niif17-log/1`, `ID_EJECUCION` sin validar, valores fijos, sin pruebas (`tox.ini` con cobertura 0), README de otro componente, `glueJobsNiffPipeline` por confirmar. Validación = copia de la de Emisiones.
- Preguntas en [[preguntas-abiertas]] §PCR Primas Cedidas.
- Relacionado: [[optimizacion-pcr-cedidas]] (contexto del paso de tiempo), [[oracle-acsele-pcr]], [[modularizacion-extraccion]], [[repo-alfa-repos]]
