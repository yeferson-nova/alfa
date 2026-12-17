---
tipo: pendiente
estado: vigente
actualizado: 2026-12-17
---
# Pedido único a DevOps: Emisiones y Cedidas

> Lista acumulada de lo que se le pedirá a DevOps (Caro) para el flujo completo de Emisiones y de Cedidas. Decisión del usuario (2026-12-17): **no se envía nada suelto**; todo va en **un solo pedido** cuando el usuario lo ordene. Nada de esto está enviado.

## Regla
- Cada hallazgo que requiera a DevOps se agrega aquí, no se envía aparte. Lo de `cnf-mallas` y la configuradora va en [[cambios-cnf-mallas]].
- En el pedido se nombran solo los repos corporativos, sus rutas y sus ramas o commits (nunca el proceso personal, ver [[repo-alfa-repos]]).

## Step Functions (rama nuestra `feature/stepfunctions-emisiones-cedidas`)
- [ ] Desplegar `niif-snf-emisiones.json` (commits `723c46e` y `853ba96`): la de DEV más `--EJECUCION_ID` en las 14 tareas de Glue y con `--RUTA_CONFIG_SCD` en el Silver de Generales, que DEV había quitado y que exigen el script de PRD (`silver_generales.py:1210`) y el modular (`profiles.py:69`). Sirve para PRD tal como está hoy (scripts de un solo archivo) y para el código modular: revisado tarea por tarea con `revisar_args.py` (2026-12-17). En DEV hoy falta ese argumento: el Silver de Generales fallaría.
- [ ] Desplegar `niif-snf-primas-cedidas.json` y `niif-snf-extraccion-primas-cedidas.json` (commit `7b52b66`): ID de la ejecución hacia la configuradora y los jobs, sin `periodoNegocio` en la entrada, reintentos en los crawlers. Detalle y simulación en [[pendientes]] §Auditoría 2026-12-17.

## Código nuestro por desplegar (rama `feature/pcr-cedidas-modular`)
- [ ] Configuradora `sc-datalake-niif-configuration-general` con `f2368cd` (usa el ID de la ejecución que manda la Step Function).
- [ ] Configuradora con `cd7701d` (paquete modular para Emisiones y Cedidas; el zip lleva `src/niif_configuration` y `src/niif_glue_common`). Al rol de la Lambda: `cloudwatch:PutMetricData` con `cloudwatch:namespace` `NIIF17/Configuracion` (o `NIIF17/*`, como los roles de los jobs). Sin ese permiso la configuradora sigue y deja `ADVERTENCIA_METRICAS_NO_PUBLICADAS` en el log.
- [ ] Jobs de Cedidas modulares: extracción, reutilizables (incluye la corrección de `duplicate column`, `211a7b9`) y Silver (`data-datalake-niif-cedidas-glue-job`).
- [ ] Configuración de `cfg-datalake-niif-config-s3` (sin `pcr_vida/`, `e5730bc`).

## Jobs de Glue de Cedidas
- [ ] Rutas de los scripts: los jobs apuntan a `glue-resources/pcr-cedidas/jobs/extraccion_estandar_cedidas.py` y `.../jobs/reutilizables_emisiones.py`, pero el pipeline los sube sin `jobs/` (falla con `LAUNCH ERROR ... does not exist`, como Emisiones el 2026-12-09). Ajustar el job o el pipeline.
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
