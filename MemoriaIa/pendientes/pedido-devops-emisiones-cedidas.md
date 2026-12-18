---
tipo: pendiente
estado: vigente
actualizado: 2026-12-18
---
# Pedido único a DevOps: Emisiones y Cedidas

> Lista acumulada de lo que se le pedirá a DevOps (Caro) para el flujo completo de Emisiones y de Cedidas. Decisión del usuario (2026-12-17): **no se envía nada suelto**; todo va en **un solo pedido** cuando el usuario lo ordene. Enviado el 2026-12-17 y el 2026-12-18; Caro respondió el 2026-12-18. **Lo vigente es la sección "Estado en DEV"**; las listas de abajo son el detalle de lo pedido.

## Regla
- Cada hallazgo que requiera a DevOps se agrega aquí, no se envía aparte. Lo de `cnf-mallas` y la configuradora va en [[cambios-cnf-mallas]].
- En el pedido se nombran solo los repos corporativos, sus rutas y sus ramas o commits (nunca el proceso personal, ver [[repo-alfa-repos]]).

## Estado en DEV (2026-12-18 20:32 UTC, segundo despliegue de Caro)
Fuente: salida de `verificar-despliegue-emisiones-cedidas.sh dev verificar` (20 puntos por revisar, 4 avisos).

**No ejecutar todavía**

| Flujo | Qué lo bloquea | Quién |
|---|---|---|
| Emisiones | **Confirmado:** falta `glue-resources/emisiones-vida/modulos.zip`. El despliegue de las 19:23:40 UTC publicó los 3 scripts y no el zip (los otros 4 repos sí lo tienen). Los 3 Silver fallarían con `ModuleNotFoundError`. Causa sin validar: falta el log de Jenkins de `data-datalake-emisiones-vida-glue-job` | Caro |
| Emisiones | `cnf-mallas` `CICLO#001` con otros SQL (ver [[pendientes]], "BLOQUEA ejecutar Emisiones") y configuradora anterior (PR #38) | Nosotros |
| Cedidas | PR #10 sin desplegar: el `pcr-cedidas/modulos.zip` es el de las 16:05 UTC, sin `reusables_preparation` ni contrato 4.0, pero S3 ya tiene `EXTRACCION` 4.0. `cnf-mallas` sin `PREPARACION_REUTILIZABLES`, con `EXTRACCION` 3.0 y `SILVER` 2.0: la configuradora devolvería S3 a esas versiones | Nosotros |

**Quedó bien**
- **Jobs estándar resueltos (confirmado con `revisar-estandar.py`):** `niif-dev-scd` ya tiene `--extra-py-files` y los roles de `scd`, `val-tecnica` y `remediacion-estandar` pueden leer `estandar/modulos.zip` (19:09 UTC). Aún sin ejecutar con el código nuevo.
- El pipeline sí genera los zip: `pcr-emisiones/modulos.zip` es nuevo (19:22 UTC) y trae `niif_glue_common` (código del PR #54).
- Configuración de Cedidas en S3: `EXTRACCION` 4.0 con `max_sesiones_oracle` 9 y `SILVER` 3.0 (contenido del PR #140).
- Silver de Cedidas modular publicado (código del PR #6). Step Functions con `--EJECUCION_ID` (Cedidas, 15 de 15 fases). Permiso `NIIF17/*` en los 5 roles.

**Sin validar:** si #54, #140, #35, #6 y #20 figuran como fusionados en GitHub; se deduce del código publicado.

**Cuidado al leer la salida del script:** la fecha "modificada" de las Step Functions es la de creación (`creationDate`, línea 283), no sirve para saber si se actualizaron.

## PR a `develop` abiertos para DEV (2026-12-17, base para un rollback)
Abiertos por el usuario; sin fusionar al 2026-12-17. Rollback en DEV: botón "Revert" de cada PR fusionado (crea un PR de reversa a `develop`), en orden inverso al despliegue. Anotar el commit de `develop` antes de fusionar cada uno.

| Repo | PR | Rama | `develop` antes de fusionar |
|---|---|---|---|
| `cfg-datalake-niif-config-s3` | https://github.com/alfa-analitica/cfg-datalake-niif-config-s3/pull/140 | `feature/pcr-cedidas-modular` | `6f4c4a1` |
| `data-datalake-niif-pcr-emisiones-glue-job` | https://github.com/alfa-analitica/data-datalake-niif-pcr-emisiones-glue-job/pull/54 | `feature/pcr-emisiones-optimizacion` | `b1b84f6` |
| `data-datalake-emisiones-vida-glue-job` | https://github.com/alfa-analitica/data-datalake-emisiones-vida-glue-job/pull/20 | `feature/silver-emisiones-modular` | `120cea3` |
| `data-datalake-niif-pcr-cedidas-glue-job` | https://github.com/alfa-analitica/data-datalake-niif-pcr-cedidas-glue-job/pull/10 | `feature/pcr-cedidas-modular` | `0aed701` |
| `data-datalake-niif-cedidas-glue-job` | https://github.com/alfa-analitica/data-datalake-niif-cedidas-glue-job/pull/6 | `feature/pcr-cedidas-modular` | `29f02b4` |
| `data-datalake-niif-rmd-ext-estandar-glue-job` | https://github.com/alfa-analitica/data-datalake-niif-rmd-ext-estandar-glue-job/pull/35 | `feature/pcr-cedidas-modular` | `2ad23c1` |
| `sc-datalake-niif-configuration-general` | https://github.com/alfa-analitica/sc-datalake-niif-configuration-general/pull/38 | `feature/pcr-cedidas-modular` | `f3b9c04` |

- [x] PR #38 de la configuradora: conflicto en `src/conf_emisiones.py` (nuestra rama lo borra; `develop` lo cambió con `0114754` de `fix/emisiones`, `prod`→`prd`, y `d8d695e`, igual a nuestro `c9b8c5e`). Los dos cambios ya están en `niif_configuration` (`contract.py:43`, `execution.py:7-53`). Resuelto 2026-12-17 con merge de `origin/develop` sin cambios de archivos: commit corporativo `ecfd487` (antes `c5c7293`), subido por el usuario. Punto de rollback: `develop` de la configuradora antes de fusionar #38 = `f3b9c04`.
- [ ] PR #38 cerrado por error por el usuario (2026-12-17): reabrirlo ("Reopen pull request") o abrir uno nuevo `feature/pcr-cedidas-modular` → `develop` y anotar aquí el número.
- [ ] Cerrar sin fusionar el PR #37 de la configuradora (`feature/pcr-cedidas-modular-v3`, "Ambiente prd en la configuradora general"): su cambio ya va en #38 (`8cc0519`).
- [ ] Falta el PR de `iac-analytics-datalake-niif-operations-manager` (`feature/stepfunctions-emisiones-cedidas`), que aplica DevOps.

## Step Functions (rama nuestra `feature/stepfunctions-emisiones-cedidas`)
- [ ] Desplegar `niif-snf-emisiones.json` (commits `723c46e` y `853ba96`): la de DEV más `--EJECUCION_ID` en las 14 tareas de Glue y con `--RUTA_CONFIG_SCD` en el Silver de Generales, que DEV había quitado y que exigen el script de PRD (`silver_generales.py:1210`) y el modular (`profiles.py:69`). Sirve para PRD tal como está hoy (scripts de un solo archivo) y para el código modular: revisado tarea por tarea con `revisar_args.py` (2026-12-17). En DEV hoy falta ese argumento: el Silver de Generales fallaría.
- [ ] Desplegar `niif-snf-primas-cedidas.json` y `niif-snf-extraccion-primas-cedidas.json` (commit `7b52b66`): ID de la ejecución hacia la configuradora y los jobs, sin `periodoNegocio` en la entrada, reintentos en los crawlers. Detalle y simulación en [[pendientes]] §Auditoría 2026-12-17.

## Código nuestro por desplegar (rama `feature/pcr-cedidas-modular`)
- [ ] Configuradora `sc-datalake-niif-configuration-general` con `f2368cd` (usa el ID de la ejecución que manda la Step Function).
- [ ] Configuradora con `cd7701d` (paquete modular para Emisiones y Cedidas; el zip lleva `src/niif_configuration` y `src/niif_glue_common`). Al rol de la Lambda: `cloudwatch:PutMetricData` con `cloudwatch:namespace` `NIIF17/Configuracion` (o `NIIF17/*`, como los roles de los jobs). Sin ese permiso la configuradora sigue y deja `ADVERTENCIA_METRICAS_NO_PUBLICADAS` en el log.
- [ ] Jobs de Cedidas modulares: extracción, reutilizables (incluye la corrección de `duplicate column`, `211a7b9`) y Silver (`data-datalake-niif-cedidas-glue-job`).
- [ ] Configuración de `cfg-datalake-niif-config-s3` (sin `pcr_vida/`, `e5730bc`).

## Cambios del 2026-12-17 (vigilante, tope de sesiones global, avisos explicados)
- [ ] Extracción de Emisiones (`data-datalake-niif-pcr-emisiones-glue-job`, rama `feature/pcr-emisiones-optimizacion`): `1d0a592`, `967608f`, `3a86864` y el README `1bb49c6`. El `modulos.zip` debe llevar los archivos nuevos de `niif_glue_common` (`activity_watch`, `activity_watchdog`, `activity_events`, `oracle_session_probe`, `spark_jobs`).
- [ ] Extracción, Silver de Cedidas, rmd-ext y configuradora (rama `feature/pcr-cedidas-modular`): `c42c9af` y `4e5e318` (misma librería común en las 4).
- [ ] Configuración (`cfg-datalake-niif-config-s3`): `4dcaa5e` (sonda y vigilante en los 3 JSON de extracción de Emisiones) y `cd90b2c` (`max_sesiones_oracle` 9 en PCR Vida y Cedidas).
- No es de DevOps, va aparte: permiso `SELECT` sobre `V_$SESSION`, `V_$SQL` y `V_$SESSION_LONGOPS` para el usuario de servicio (vía Andrés → DBA). Sin él, el vigilante se apaga solo y el job sigue.

## Jobs de Glue de Cedidas
- [ ] Rutas de los scripts: los jobs apuntan a `glue-resources/pcr-cedidas/jobs/extraccion_estandar_cedidas.py` y `.../jobs/reutilizables_emisiones.py`, pero el pipeline los sube sin `jobs/` (falla con `LAUNCH ERROR ... does not exist`, como Emisiones el 2026-12-09). Ajustar el job o el pipeline.
- [ ] Timeout de los jobs de extracción: bajar el de 48 h (`parameters.tf:735` Emisiones, `:1073` Cedidas) a un techo de último recurso; el control real lo hace el vigilante de actividad (`c42c9af`). Valor: *propuesta*, a acordar con la línea base.
- [ ] *Propuesta, sin validar:* `--conf spark.task.reaper.enabled=true` en los jobs de extracción, para que el ejecutor libere la tarea que el vigilante cancela.
- [ ] `--extra-py-files` con `modulos.zip` (paquetes modulares y `niif_glue_common`) en extracción, reutilizables y Silver de Cedidas.
- [ ] Lo mismo para los jobs estándar `niif-<amb>-remediacion-estandar` y `niif-<amb>-scd` cuando se despliegue su versión modular.

## Emisiones
- [ ] `pcr-vida-preparacion` en DEV ejecuta `pcr-vida/preparacion_vida_desde_cero_v7.py`, no lo de la IaC; `pcr-satelites-preparacion` no existe (sin validar el motivo).
- [ ] `val-tecnica-emisiones` falló por `spark.driver.maxResultSize` y una vez por `LAUNCH ERROR Invalid input to --conf` (revisar la configuración del job).

## S3
- [ ] Borrar `s3://niif-<amb>-assets/pcr_vida/` en cada ambiente (en DEV, 6 objetos). Ya se quitó del repo de configuración (`e5730bc`).

## Avisos (no son de nuestro alcance)
- [ ] Previsional: `glue_jobs/parameters.tf:898` (`gold-scd`), `:931` (`gestor-archivos`) y `niif_sfn_gestor_archivos.json:115` apuntan a `glue-resources/`, donde en DEV no están los JSON; sí están en `previsional/`.
- [ ] `glue_jobs/parameters.tf` declara `job_val_tecnica` dos veces (líneas 350 y 378).
