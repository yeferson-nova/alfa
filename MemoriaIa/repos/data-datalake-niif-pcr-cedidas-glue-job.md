---
tipo: repo
estado: vigente
actualizado: 2026-12-02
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
- En `quality`: `src/jobs/extraccion_estandar_cedida.py` (312 líneas) y `validacion_tecnica_cedidas.py` (1.088), sin pruebas ni hexagonal. Modular en curso (§Estado). `validacion_tecnica_cedidas.py` no lo usa nadie (validado 2026-12-16: ningún job de la IaC ni de las Step Functions; Cedidas valida con `val-tecnica-emisiones`; en DEV solo hay un job hecho a mano con su propia copia y 0 ejecuciones). Decisión del usuario (2026-12-16): **no se elimina** todavía; se deja mientras se valida para quién es.

## Estado
- En Alfa (traído el 2026-11-30): `origin/quality`, commit `9adb82c`. Otras ramas y despliegue: por confirmar. Huellas sha256 (12) de `quality`: extracción `2904f364d82a`, validación `81e0f64a4e39`.
- **En el plan PCR desde el 2026-11-30** ([[proceso-pcr]]). Humano, con líneas citadas: `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\02-primas-cedidas\` (README, `plan-repo-pcr-cedidas.md`, `validaciones\scripts\medir-tiempos-cedidas-dev.sh`). Sin código cambiado.
- **En DEV (medido 2026-11-30, `validaciones\salidas\medir-tiempos-cedidas-dev-20261130-195549.txt`):** 6 jobs fuera de IaC (extracción G.2X×10, validación sin corridas, Silver, 3 de diagnóstico). **El job de extracción corre otro script:** `primas-cedidas/niif-dev-extraccion-estandar-primas-cedidas.py` (379 líneas, sha `59c1ebd928fb`), no el de `quality` que Jenkins publicó en `glue-resources/pcr-cedidas/jobs/`. La validación de DEV sí = `quality`.
- **Línea base (lote `20261126000946`; 01-02 corridas fuera de la Step Function, en DEV pueden ser pruebas: no sacar conclusiones de su orden; 03A-07 por la Step Function `niif-dev-extraccion-primas-cedidas` en 1.304,3 min):** 1.695,9 min (28,3 h) y 561,9 DPU-h sumando la última corrida exitosa por fase/ventana; 03A→07 = 21,4 h (las "casi 20 h" del usuario). `04C` 570, `02` 412 (20 ventanas), `06B` 351, `03C` 144, `03B` 85, `06A` 78 min = 97 %. Meta 1,5 h (×19). En `tiempos\registro-tiempos.csv`.
- **2.ª medición (2026-11-30, `...-20261130-200625.txt`, fase 0 cerrada):** lectura completa confirmada en las 6 fases lentas (llaves 3,9-13,8 M; guarda 1,0-1,5 % de la tabla; la 02 lee `REINSURANCEOPERATION` 20 veces). Dos Step Functions fuera de IaC: `niif-dev-extraccion-primas-cedidas` (15 fases) y `niif-dev-primas-cedidas` (malla completa, 0 ejecuciones exitosas, valida con `niif-dev-val-tecnica-emisiones`); ejecución `PC-<periodo>-<AAAAMMDDhhmmss>` en hora Colombia. `READY` y `em_*` existen (24 nov), por el nombre de `niif-dev-preparacion-reutilizables-emisiones`.
- **`develop` de Manuel (`fa9f338`, 2026-11-30 16:30; traído el 2026-12-02, rama `corporativo/cedidas-develop` en `alfa-repos`, aún no en `quality`):** renombra la extracción a `extraccion_estandar_cedidas.py` (389 líneas) y agrega `reutilizables_emisiones.py` (122, productor de `em_*` y `READY`, `--RUTA_CONFIG`; lee Silver por catálogo). La extracción = script de DEV + arranque restaurado + `alfa-datalake-dev-*` cambiado por `{env}` **sin definir: `NameError` en el primer `write_dataset` de toda fase** (pyflakes, `:65-66`), después de escribir el parquet. Además: 01 ya no reinicia el JSON compartido si es de otra ejecución (DEV sí lo hacía): una 2.ª ejecución del periodo falla salvo que la ruta cambie; `02` deja en `total_registros` solo la última ventana; leer-modificar-escribir del JSON sin bloqueo (carrera si hay fases en paralelo); 17 datasets y rutas fijas en código; `num_partitions` pasa a `estrategia_llaves` (la config de DEV ya lo tiene: 20, sin cambio de cifra). Sin pruebas ni cambios de config en el repo. Línea base: sigue sin versión confirmada.
- **Modular + observabilidad hechas en local (2026-12-02), rama única `feature/pcr-cedidas-modular` en `alfa-repos` (decisión del usuario; tiempos va aparte), sobre `develop` `fa9f338`, sin enviar** (`ef8ea6a`, `7f81b96`, `1171825`, `c266dc7`, `0ea1eee`, `5320f29`, `a076271`, `c289077`, `e87bc38`, `f75cf86`; respaldo previo `respaldo/pcr-cedidas-modular`). Paquete `ceded_extraction`, 308 pruebas en Docker, 100 % de líneas, mínimo 90 %; 23 daños a propósito, todos detectados. Opcionales nuevos: `particiones_escritura` (`control_extraccion` o `fuentes.<tabla>`, 4 por defecto) y `caso_uso`. El usuario pidió conservar la funcionalidad: el catálogo de fases sigue en código, como en `develop`. Equivalencia con Spark real contra el `develop` original (con `env` inyectado): control, `parametros_extraccion.json`, lecturas JDBC y parquet iguales. `env` corregido: rutas desde `salida.ruta_base` y `salida.ruta_base_silver` (opcional; sin ella se deriva y avisa). Observabilidad copiada de Emisiones; `fase` y `ventana_id` en cada línea; ID: `ID_EJECUCION` (o `EJECUCION_ID`; si difieren, se detiene); sin ID válido usa `PRIMAS_CEDIDAS-<periodo>-L<lote>`, igual en las 15 fases porque el JSON compartido exige el mismo. Lectura de Oracle y escritura salen en un solo tramo. Siguen igual que `develop` (pendientes técnicos): ventanas de la 02 en el conteo, JSON sin bloqueo, periodo repetido, `READY` sin lote. Falta: DEV.

## Brechas y relacionadas
Verificadas en código el 2026-11-30; reciben ID cuando DEV las confirme.
- **Lectura completa con más de 5.000 llaves** (`:161-164`) en 20 particiones por defecto (`:98-103`, 20 sesiones a Oracle) sobre tablas de 417 a 6.195 M filas ([[oracle-acsele-pcr]]); fase 2 recorre `REINSURANCEOPERATION` por ventana sin usar `IX_RO_CXT01`. **Confirmado en DEV (2026-11-30):** pone el 97 % del tiempo y descarta ~99 % de lo leído. Ruta crítica `02`→`03A`→`03B`→`03C`→`04C` = 1.252 de 1.696 min: el paralelo solo no llega a la meta. Parámetros propios → catálogo común ([[proceso-pcr]] §Parámetros de lectura comunes).
- **Contrato roto:** la validación exige `parametros_extraccion.json` (`:445-459` de la validación); la extracción solo escribe `control_fase` (`:305-311`).
- **`em_*` y `READY`:** el productor llegó en `develop` (`reutilizables_emisiones.py`), dentro de este repo; su config (`RUTA_CONFIG`) no está versionada.
- Sin IaC (job ni Step Function), sin JSON en `cfg-datalake-niif-config-s3` ni módulo en la configuradora.
- Calidad: siempre `SUCCESS`, `print` sin `niif17-log/1`, `ID_EJECUCION` sin validar, valores fijos, sin pruebas (`tox.ini` con cobertura 0), README de otro componente, `glueJobsNiffPipeline` por confirmar. Validación = copia de la de Emisiones, sin el bloque que suma `fallos_tabla` a `resultados_fallos`: sus reglas no tienen efecto en tablas con datos (familia de ARQ-73).
- **Fuera de este repo (2026-12-02, `02-primas-cedidas\README.md` §Flujo y `01-emisiones\backlog-loop\`):** Cedidas no está en `case_registry.py` de la configuradora ni en las listas fijas de carpetas de certification, copy y mov; `remediacion_estandar.py` lee la raíz de la tabla y falla con dos lotes (probado en Spark local); el Silver de Cedidas está en [[data-datalake-niif-cedidas-glue-job]] (traído el 2026-12-16).
- Preguntas en [[preguntas-abiertas]] §PCR Primas Cedidas.
- Relacionado: [[optimizacion-pcr-cedidas]] (contexto del paso de tiempo), [[oracle-acsele-pcr]], [[modularizacion-extraccion]], [[repo-alfa-repos]]
