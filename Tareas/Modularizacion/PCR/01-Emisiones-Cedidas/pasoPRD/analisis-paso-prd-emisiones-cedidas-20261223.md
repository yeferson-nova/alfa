# Paso a PRD de Emisiones y Cedidas: qué pasó el 23-dic-2026

> Todas las horas están en hora de Bogotá (UTC-5). Las salidas de AWS están en `salidas\` y el log de Jenkins en `logPrdjenkis.txt`.

## 1. Resumen

- El 23-dic a las 19:01, en PRD, el script `preparar-despliegue-emisiones-cedidas.sh prd preparar aplicar --vaciar-gold` se **detuvo sin escribir nada** y salió con `EL DESPLIEGUE NO ES CORRECTO`.
- Después, por decisión del equipo, se cargó `cnf-mallas` (9 filas, con respaldo) y se programaron las dos mallas (Emisiones a las 22:00 del 23-dic, Cedidas a las 19:00 del 24-dic), ejecutando los mismos scripts entregados, sin modificarlos.
- Lo frenaron 12 puntos. **Jenkins, los PR y la IaC no fallaron. 11 de los 12 puntos fueron falsas alarmas del script de verificación**, y solo uno es un error real:

| # | Problema | Afecta a | Origen | ¿Real? |
|---|---|---|---|---|
| 1 | Faltan `s3://niif-prd-assets/generales/parametros_extraccion.json` y `s3://niif-prd-assets/satelites/parametros_extraccion.json` (10 de los 12 puntos) | Nadie: el archivo lo crea la primera ejecución de Emisiones | Script de verificación (`verificar` y `clasificar` del `preparar`) | No |
| 2 | "El rol `niif-prd-jobs-silver-emisiones` no puede leer `s3://alfa-datalake-prd-bronce/niif/primas_cedidas/acsele_alfa`" | Nadie: el permiso está en la IaC y desplegado en PRD | Script de verificación (simula sobre la raíz, no sobre la ruta que lee el job) | No |
| 3 | La configuración pide la conexión `datalake-prd-acsele-sop-connection`, pero en PRD la conexión se llama `datalake-prd-acsele-prd-connection` | Cedidas (extracción). Emisiones, sin validar | Repo `cfg-datalake-niif-config-s3`, fila 41 de `cnf-mallas-prd` y la IaC del job de Cedidas | Sí |

## 2. Cronología del 23-dic

| Hora | Qué pasó | Evidencia |
|---|---|---|
| 16:05 | DBA otorga el GRANT SELECT sobre `V_$SESSION`, `V_$SQL` y `V_$SESSION_LONGOPS` a `DATALAKE_ACSELE_PRD` | Captura de la evidencia del despliegue |
| 18:17 a 18:24 | Jenkins despliega la IaC `iac-analytics-datalake-niif-operations-manager` en PRD (rama `main`). Termina en `Finished: SUCCESS` | `logPrdjenkis.txt` |
| 18:26:30 | El pipeline de `cfg-datalake-niif-config-s3` sube los JSON a `niif-prd-assets` | `salidas\05-s3-parametros-extraccion-prd.txt` |
| Sin hora | Primera ejecución del `preparar`: falla con "No existe niif-prd-extraccion-estandar-emisiones". La causa era que CloudShell no tenía credenciales (`CredentialsNotProvided`), no el job | `salidas\01` y `salidas\02` |
| Sin hora | Después de recargar la consola: el rol es `AWSReservedSSO_ALFA-PRD-DATALAKE-ADM` y el job y las Step Functions existen | `salidas\03` |
| 19:01 | Segunda ejecución del `preparar`: se frena en la fase 3 con 12 puntos DESPLIEGUE, sin escribir nada | `salidas\04` |

## 3. ¿Falló Jenkins?

No. Lo muestra el log `logPrdjenkis.txt`:

- Es el pipeline de `iac-analytics-datalake-niif-operations-manager`, rama `main`. Termina con `===> SUCCES: Pipeline successful.` y `Finished: SUCCESS`.
- `analytics/glue_jobs`: `No changes` y `Apply complete! Resources: 0 added, 0 changed, 0 destroyed` (23:23 UTC). Los jobs y roles de PRD ya eran iguales a lo que dice `main`. Terraform leyó `silver_primas_cedidas_job_policy` y no encontró nada que cambiar.
- `app-integration/step_functions`: 9 Step Functions actualizadas en su lugar, entre ellas `emisiones` (definición y registros de `OFF` a `ALL`). Se agregó la salida `primas_cedidas` y `extraccion_primas_cedidas` pasó a apuntar a `niif-prd-extraccion-primas-cedidas`.
- `database`: 1 cambio en la tabla `niif-prd-notification-certification`.
- No hay ningún `Error:` de Terraform.

El pipeline de configuración (`cfg-datalake-niif-config-s3`) subió a PRD exactamente lo que hay en Git. Lo prueban los tamaños: cada archivo de PRD pesa lo del repo menos 2 bytes por cada `{env}` que se reemplaza por `prd`.

| Archivo | Tamaño en Git | Veces que aparece `{env}` | Tamaño esperado | Tamaño en PRD |
|---|---:|---:|---:|---:|
| `pcr-vida/parametros_extraccion.json` | 81.047 | 206 | 80.635 | 80.635 |
| `generales/parametros_extraccion_generales.json` | 28.517 | 129 | 28.259 | 28.259 |
| `satelites/parametros_extraccion_satelites.json` | 36.605 | 169 | 36.267 | 36.267 |

## 4. ¿Fallaron los PR de QA a PRD?

**No.** Se revisó en las ramas corporativas de `iac-analytics-datalake-niif-operations-manager` (24-dic):

- El permiso del Bronce de Cedidas está en `develop`, `quality` y `main`. Lo agregó Leidy Carolina Posada el 21-dic, en los commits `a5a8409` ("feat ajuste politica") y `b1051ae` ("feat ajuste codigo2").
- `git log origin/main..origin/quality` sobre `stacks/analytics/glue_jobs` no devuelve nada: `quality` no tiene ningún commit que falte en `main`.

## 5. Causa de cada problema

### 5.1 Faltan los `parametros_extraccion.json` de generales y satélites

- La Step Function `niif-prd-emisiones` pasa `--RUTA_PARAMETROS_EXTRACCION = s3://niif-prd-assets/<caso>/parametros_extraccion.json` a PreparacionSilver, Remediacion y GoldSCD. El `preparar` exige que ese archivo exista.
- Ese archivo lo escribe la extracción de Emisiones al terminar cada caso (`data-datalake-niif-pcr-emisiones-glue-job`, `src/emissions_extraction/application/run_extraction.py`, líneas 143 a 145). Es un resultado de la ejecución, no configuración.
- **En DEV y QA** existía porque ya se había ejecutado Emisiones. La salida de QA del 21-dic marca `OK ... generales/parametros_extraccion.json existe` y `OK los 3 contratos de Emisiones son de la misma ejecucion`.
- **En PRD** Emisiones nunca se ha ejecutado con la versión nueva. Lo único que hay es lo que trae el repo `cfg-datalake-niif-config-s3`:
  - `src/pcr-vida/parametros_extraccion.json`: una semilla con `EMISIONES-202606-20261125T200536Z`. Por eso PCR Vida no aparece en la lista de lo que falta;
  - `src/generales/parametros_extraccion_generales.json` y `src/satelites/parametros_extraccion_satelites.json`: tienen **otro nombre**. Solo los nombran permisos viejos de la IaC y ningún job ni Step Function los lee.
- **El script no lo previó.** La función `clasificar` del `preparar` cuenta como DESPLIEGUE todo lo que no reconoce, y por eso este caso de primera ejecución frena el paso.
- **Responsable:** Desarrollo, por el script, que no contempló un ambiente sin ejecuciones previas. Los jobs que leen el archivo (Silver, Remediación y Gold) van después de la extracción, que lo crea, así que la ejecución no lo necesita de antemano.

### 5.2 Permiso del Silver de Cedidas sobre su Bronce

**El permiso existe. El punto fue una falsa alarma del script de verificación.**

- El 21-dic, en `cfg-datalake-niif-config-s3` (`config_extraccion_primas_cedidas.json` y `config_silver_primas_cedidas.json`), el Bronce de Cedidas pasó a `niif/primas_cedidas/acsele_alfa`. Es el cambio "Bronce propio para primas cedidas".
- El mismo día, Carolina agregó los permisos en la IaC (`iac-analytics-datalake-niif-operations-manager`, `stacks/analytics/glue_jobs/data.tf`, rama `main`):
  - `silver_primas_cedidas_job_policy`, adjunta al rol `jobs-silver-emisiones` (`parameters.tf`, `managed_policy_documents.primas-cedidas`). Las líneas 4426 a 4441 dan lectura y listado sobre `bronce/niif/primas_cedidas/acsele_alfa/*/periodo_negocio=*/lote_cargue_id=*/data/*`;
  - `remediacion_estandar_emisiones_job_policy`, statement `LeerBronzePrimasCedidas`, para la remediación.
- Jenkins de PRD reportó `analytics/glue_jobs: No changes`, así que PRD ya tenía esos permisos.
- **El Silver lee exactamente esa ruta:** `{ruta_base}/{tabla}/periodo_negocio=.../lote_cargue_id=.../data/`. Es el `patron` de `config_silver_primas_cedidas.json`, y lo arma `bronze_path` en `data-datalake-niif-cedidas-glue-job`, `src/ceded_silver/domain/outputs.py`, líneas 29 a 32.
- **El script de verificación simuló otra ruta:** leer y listar en la raíz `.../primas_cedidas/acsele_alfa/`. Toma `ruta_base` y no el `patron`. El permiso es más estrecho que la raíz, así que la simulación lo dio por negado.
- **Por qué no salió en DEV ni en QA:** ese control ("rutas de su configuracion") entró al script el 23-dic y no se había ejecutado allá. En QA, con esta misma IaC, la remediación y el Silver de Cedidas terminaron `SUCCEEDED` el 23-dic.
- **Responsable:** Desarrollo, por el script de verificación.

### 5.3 Nombre de la conexión a Oracle (ACSELE)

- En PRD la conexión se llama `datalake-prd-acsele-prd-connection` (confirmado por el usuario el 23-dic). Es el patrón `datalake-{env}-acsele-{env}-connection`, el mismo que usa la IaC para el job de extracción de Emisiones (`iac-analytics-datalake-niif-operations-manager`, `stacks/analytics/glue_jobs/parameters.tf`, `connections` de `extraccion-estandar-emisiones`) y su permiso (`data.tf`, `connection/...-acsele-${terraform.workspace}-connection`).
- Lo que pide `datalake-{env}-acsele-sop-connection`, un nombre que en PRD no existe:
  - el job `extraccion-estandar-primas-cedidas` en la misma IaC (`connections`);
  - `config_extraccion_primas_cedidas.json` en `cfg-datalake-niif-config-s3`;
  - la fila 41 de `cnf-mallas-prd`: `"connection_name": "datalake-prd-acsele-sop-connection"`;
  - también `config_extraccion_pcr_vida.json`, `config_extraccion_generales.json` y `config_extraccion_satelites.json` de `cfg-datalake-niif-config-s3`.
- En DEV y QA no falló porque allá existen las dos conexiones (la salida de QA muestra `datalake-qa-acsele-sop-connection`).
- **El job lee el nombre de la configuración.** La extracción llama a `get_connection` con `fuente.connection_name` (`data-datalake-niif-pcr-emisiones-glue-job`, `run_extraction.py`, línea 68, y `glue_connection.py`, línea 26). Con `acsele-sop` en PRD, la extracción falla.
- **Emisiones, sin validar.** La configuradora publica la `fuente` de Emisiones copiando lo que hay en `cnf-mallas` de PRD (`emissions.py`, línea 184). Las filas de Emisiones del zip no cambian `fuente`. Si la fila de PRD dice `acsele-prd`, Emisiones queda bien al ejecutarse. Si dice `acsele-sop`, también falla. El `preparar` mostró el error solo una vez, con el nombre "de Cedidas", porque agrupa por nombre de conexión y los 4 casos piden el mismo.
- **Responsables:**
  - Desarrollo, por la fila 41 del zip de `cnf-mallas-prd`;
  - el repo de configuración, que ya traía ese nombre desde la versión original;
  - la IaC del job de Cedidas.

  No es un problema de Jenkins.

## 6. Qué hace falta para destrabar, sin cambiar nada por consola en PRD

| # | Acción | Quién | ¿Cambia el `.sh`? |
|---|---|---|---|
| 1 | Nada que cambiar en los repos ni en la IaC por los puntos 1 y 2. El script de verificación se corrige después, por DEV, luego QA y luego PRD: que trate como resultado de la ejecución los `parametros_extraccion.json` que todavía no existen, y que simule los permisos sobre el `patron` y no sobre la raíz | Desarrollo | Sí, más adelante |
| 2 | (Ya no aplica: el permiso existe) | | |
| 3 | Hacer que Cedidas use `datalake-prd-acsele-prd-connection`. Hay que cambiar la fila 41 del zip `cnf-mallas-prd` (cambia la huella del zip en el txt), `config_extraccion_primas_cedidas.json` y la IaC del job de Cedidas. La otra salida, crear en PRD una conexión `acsele-sop` por la IaC, la decide DevOps | Desarrollo y DevOps | No cambia el `.sh`, pero sí la huella del zip |
| 4 | Volver a ejecutar en PRD el paso 2 (huellas) y el paso 3 (`preparar`) del txt | Leidy | No |

Otra salida es corregir la función `clasificar` del `preparar`. Eso cambia la huella del `.sh` y obliga a cancelar el paso. Queda para después, por el camino normal: DEV, luego QA y luego PRD.

## 7. Pendiente de validar

- Ejecutar `validar-ramas-paso-prd.ps1` en el equipo corporativo, donde los repos están en `C:\Users\ynova\Git\ReposAws`. El script solo lee (hace `git fetch` y comandos de consulta) y deja la salida en esta carpeta. Muestra:
  - el último commit de cada rama (`develop`, `quality` y `main`) de los 8 repos más la IaC base, y qué archivos cambian entre `quality` y `main` y entre `develop` y `quality`;
  - qué `parametros_extraccion` hay en cada rama de `cfg-datalake-niif-config-s3` y su historia en `main`;
  - la conexión y la ruta del Bronce de Cedidas en cada rama;
  - si alguna rama de la IaC tiene el permiso sobre `primas_cedidas/acsele_alfa` y si alguna crea la conexión.
- En PRD, solo lectura: `aws glue get-connections --hide-password --query 'ConnectionList[].Name' --output text`, para ver si la conexión existe con otro nombre.
- En PRD, solo lectura: la `fuente.connection_name` de las filas `EXTRACCION` de Emisiones en `niif-prd-cnf-mallas`, y que el `Input` del horario `niif-prd-emisiones-202606-20261223-2200` traiga `codigoMalla`.

## 8. Archivos de esta carpeta

| Archivo | Qué es |
|---|---|
| `logPrdjenkis.txt` | Log de Jenkins del despliegue de la IaC en PRD |
| `salidas\01-preparar-sin-credenciales.txt` | Primera ejecución del `preparar` (CloudShell sin credenciales) |
| `salidas\02-diagnostico-credenciales.txt` | Diagnóstico: `CredentialsNotProvided` |
| `salidas\03-diagnostico-con-credenciales.txt` | Rol, jobs y Step Functions de PRD |
| `salidas\04-preparar-prd-20261224-000139.txt` | Segunda ejecución del `preparar`, que se frena por los 12 puntos |
| `salidas\05-s3-parametros-extraccion-prd.txt` | Los `parametros_extraccion` que hay en `niif-prd-assets` |
| `validar-ramas-paso-prd.ps1` | Script de solo lectura para comparar las ramas en el equipo corporativo |
