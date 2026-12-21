---
tipo: referencia
estado: vigente
actualizado: 2026-12-21
---
# Comandos del script de verificación y reparación de Emisiones y Cedidas

> Comandos listos para copiar del único script de validación del flujo PCR (Emisiones + Primas Cedidas), en DEV, QA o PRD. Sirve para verificar el despliegue y reparar lo que falló en DEV sin cambiar el script en PRD.

Script: `Tareas\Modularizacion\PCR\01-emisiones\validaciones\scripts\verificar-despliegue-emisiones-cedidas.sh` (se sube a CloudShell del ambiente; en QA y PRD lo ejecuta DevOps). Salidas en `...\validaciones\salidas\`. Estado y contexto en [[pendientes]] §Estado del flujo Emisiones + Cedidas.

## Encabezado de cada bloque en CloudShell
```bash
export AWS_PAGER="" AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1 && cd ~
```

## Comandos para PRD (guardados por pedido del usuario, 2026-12-21)
```bash
bash verificar-despliegue-emisiones-cedidas.sh prd verificar
bash verificar-despliegue-emisiones-cedidas.sh prd reparar contrato-emisiones            # simula
bash verificar-despliegue-emisiones-cedidas.sh prd reparar contrato-emisiones aplicar    # respaldo en ~ y escribe
bash verificar-despliegue-emisiones-cedidas.sh prd reparar cedidas datos                 # muestra la ejecucion y los argumentos
bash verificar-despliegue-emisiones-cedidas.sh prd reparar cedidas remediacion aplicar
```
Para DEV o QA, cambiar `prd` por `dev` o `qa`. **Paso a paso completo para Caro (9 pasos, todos los comandos en una línea, con huellas del `.sh` y de `cnf-mallas-prd.zip`):** `Tareas\Modularizacion\PCR\comandos-prd-emisiones-cedidas.txt`. Si cambia el `.sh` o el zip, actualizar ahí sus `sha256`.

## Modos de solo lectura
- `verificar`: código desplegado (huellas de 11 paquetes, 12 scripts y la configuradora), Step Functions, `cnf-mallas` igual a lo entregado, timeout de extracción ≥ 2880, conexiones, horarios del manager, permisos, Bronce separado, contratos de Emisiones del mismo lote, Pymes.
- `estado`: cómo van las últimas ejecuciones. `flujo`: después de ejecutar, datos del periodo en Bronce, Silver y Gold.
- `json` (2026-12-21): valida los archivos de `cnf-mallas-<amb>/filas` antes de cargarlos (JSON válido, tabla, las 10 filas sin repetir, ambiente, huellas de `HUELLAS_CNF` y `quitar`) y el `cargar-cnf-mallas.py` (`HUELLA_CARGADOR_CNF`, igual en los 3 ambientes). Se ejecuta en la carpeta donde se descomprimió el zip. `verificar` compara además el JSON publicado en S3 con `cnf-mallas` valor por valor (con las marcas `{env}`, `{region}` y `{account_id}` reemplazadas, como la configuradora): AVISO antes de ejecutar, debe quedar OK después.

## Reparar (`reparar <accion> [simular|aplicar]`, simula por defecto; `aplicar` guarda respaldo en `~` antes de escribir)
| Acción | Qué arregla |
|---|---|
| `lote-cedidas` | Lotes de Cedidas en `niif/ACSELE/acsele_alfa` → ruta de `cnf-mallas` (copia, compara y borra con inventario) |
| `parametros-cedidas` | Rutas de Bronce viejas en `primas-cedidas/parametros_extraccion.json` |
| `contrato-emisiones` | `parametros_extraccion.json` de Emisiones sobrescrito con un lote viejo (restaura por versionado) |
| `pymes` | Quita 55139 de `PROGRAMACION#EMISIONES` |
| `contrato-cedidas` | `parametros_extraccion.json` de Cedidas de otro lote (restaura por versionado la versión del lote de la última ejecución) |
| `gold <caso>` | Tipos del Silver incompatibles con el Gold: copia Gold y `_control_scd` a `s3://<gold>/respaldo_scd/scd_<caso>/<marca>/` (fuera de `niif/`, el crawler no lo cataloga), compara tamaños, escribe `inventario.json` y solo después borra; el SCD hace primera carga. Se detiene si `niif-<amb>-scd` está activo. En PRD solo con aprobación de negocio |
| `gold-revertir <caso>` | Devuelve el último respaldo de `gold <caso>`; se detiene si el Gold ya tiene archivos (no mezcla) |
| `cedidas <paso>` | Completa la última ejecución fallida de Cedidas: `datos`, `crawler-bronze`, `validacion`, `remediacion`, `silver`, `crawler-silver`, `gold`, `crawler-gold`, en ese orden |

## Regla: llegar a PRD sin cambios (decisión del usuario, 2026-12-21)
- En PRD no se permite cambiar scripts durante la ejecución: si algo hay que cambiar, se cancela el paso a PRD y hay multa. Por eso el `.sh` debe llegar listo para validar y reparar.
- **Condición:** las huellas son del código del 2026-12-21 (`FECHA_HUELLAS`). Si cambia cualquier archivo de los jobs, de la configuradora o de las filas de `cnf-mallas` antes de PRD, hay que recalcularlas y volver a probar el `.sh` en DEV y QA.
- **Obligación del agente:** todo cambio a lo que ya está hecho (código de los 11 jobs, configuradora, `cfg`, filas `cnf-mallas-<amb>`, rutas, Step Functions) se ajusta en el `.sh` en el mismo cambio: `HUELLAS_PAQUETES`, `HUELLAS_SCRIPTS`, `HUELLAS_CONFIGURADORA`, `HUELLAS_CNF`, `FECHA_HUELLAS` y las revisiones o reparaciones afectadas. Sin eso, el cambio no está terminado.
- **Cómo se calculan:** SHA-256 (16 primeros caracteres) sobre los `.py` del paquete ordenados por ruta relativa (`<paquete>/...`), con CRLF pasado a LF, en el formato `ruta\0contenido\0`; scripts: SHA-256 del archivo con LF. `cnf-mallas`: SHA-256 del JSON de cada campo de `asignar` con llaves ordenadas, números normalizados y el ambiente cambiado por `ENV`. El código de referencia es el de la rama `feature/pcr-optimizacion` (rama única de PCR); las mismas funciones (`huella`, `huella_campo`) están en el `.sh`.

## Antes de usarlo en PRD
- **Tipos Silver contra Gold (2026-12-21, por ESQUEMA_INCOMPATIBLE de Satélites en QA y DEV):** sección 9 de `verificar` aplica en los 4 casos (`CASOS_GOLD`: pcr_vida, generales, satelites, primas_cedidas) la regla de `standard_scd/domain/schema_evolution.py` (`amplia` = `widens`): tipos incompatibles = FALTA, ampliaciones o columnas nuevas = AVISO; además llaves y columnas de cambio del `config_scd` presentes en el Silver. Referencia: `ESQUEMAS_SILVER` y `FECHA_ESQUEMAS`, que se toman con `dev esquemas` (catálogo de Silver y Gold, solo lectura) y **se recalculan cuando cambia el código de un Silver**, igual que las huellas. Gold y Silver se buscan en el catálogo por la ruta (`salida.ruta_gold` del `config_scd` y `ruta_silver_preparada` del `parametros_extraccion.json`). Probado en local con los 6 tipos de QA: los marca todos.
- **Columnas con `{env}` en Git (decisión del usuario, 2026-12-21):** `RUD_`, `IOD_`, `COD_ISINHERITE{env}ENT` y `DOCUMENTOIDENTIDAD{env}ALUE` en `config_val_tec_generales.json` (785, 1641) y `config_val_tec_satelites.json` (785, 1533, 2621, 3298) de `cfg-datalake-niif-config-s3` **se quedan con `{env}`**. El `.sh` las acepta con el ambiente que llega (`COLUMNAS_CON_AMBIENTE`) y marca FALTA cualquier otro nombre con un ambiente adentro. `dev verificar` 20:04 UTC con `0cdeb042`: solo esos 2 FALTA, sección 9 sin `??`. Sin validar cómo trata la validación técnica una columna que no existe en el Bronce; se verá en la validación de Generales y Satélites de la ejecución de QA de Julio.
- **Reparación de tipos (2026-12-21):** el FALTA de tipos de la sección 9 trae el comando `reparar gold <caso>`; AVISO de catálogo desactualizado si el último archivo del Gold es posterior al `UpdateTime` de la tabla. `gold` y `gold-revertir` probados en local contra un S3 simulado (simular no escribe, segunda ejecución sin cambios, carpeta vecina intacta, revertir no mezcla). txt de PRD actualizado (paso 4.1 `esquemas`, paso 5 con `gold`, `gold-revertir` y `contrato-cedidas`). `ESQUEMAS_SILVER` cargado con `dev esquemas` del 2026-12-21 15:45 Bogotá (`FECHA_ESQUEMAS = "2026-12-21"`): los 4 casos con 0 diferencias entre Silver y Gold de DEV; generales 135, pcr_vida 83, primas_cedidas 73 y satelites 130 columnas; satelites con los tipos de M1 (opción A). sha256 del `.sh`: `856a5fb4`. Falta probarlo: `dev verificar` y `qa verificar` (en QA el Gold está vacío: debe salir OK de primera carga, y el Silver del catálogo comparado con `ESQUEMAS_SILVER`).
- **Pendiente (2026-12-21, revisión total):** el `.sh` cambió (sha256 `f98ac308`, antes `0cdeb042`); volver a probarlo en DEV y QA (`json` y `verificar`). Agregado: modo `json`; JSON publicado contra `cnf-mallas` valor por valor; por cada tarea de las 3 Step Functions, argumentos obligatorios (`ARGUMENTOS_OBLIGATORIOS`), JSON válido sin ambiente ajeno ni columnas dañadas (`IDENTIFICADOR_DANADO`) y permisos simulados del rol sobre cada ruta (escritura de `parametros_extraccion.json` en remediación, SCD y Silver, verificado en `remediate.py:39`, `scd.py:107`, `prepare_silver.py:114` y `:79`); `--EJECUCION_ID` obligatorio en Cedidas y su hija; rol del job lee script y `modulos.zip`; `--conf` bien formado; configuradora puede publicar; permisos de reutilizables; `parametros_extraccion.json` de Cedidas sin la base vieja; carpeta `pcr_vida/`; lectores del stream de `prg-programaciones` (AVISO en DEV, FALTA en QA/PRD); sección 9 `ERRORES_CONOCIDOS` (31 errores vistos, `??` = sin revisión en la ejecución). Probado solo en local (sintaxis, pyflakes, funciones con datos de ejemplo). Al ver un error nuevo, agregarlo a `ERRORES_CONOCIDOS` en el mismo cambio.
- **DEV probado (2026-12-21, 14:10 a 14:21 Bogotá):** `dev verificar` en 0 FALTA y 7 avisos que no bloquean; `reparar` de `lote-cedidas`, `parametros-cedidas`, `contrato-emisiones` y `pymes` en "Nada que reparar"; `reparar cedidas datos` OK. QA probado el mismo día, 14:24 Bogotá, con Emisiones de Julio en ejecución: solo 1 FALTA, los 3 contratos de Emisiones de lotes distintos, que es esperado mientras la extracción no termina (pcr-vida seguía con `20261125200536`; generales y satélites ya con `20261221160016`). Los FALTA de permisos ya no salen; `lote-cedidas`, `parametros-cedidas` y `pymes` en "Nada que reparar". Volver a ejecutar `qa verificar` cuando termine Emisiones.
- Lo que encontró la primera prueba: en DEV, las filas `cnf-mallas` `PRIMAS_CEDIDAS/EXTRACCION` y `SILVER` seguían con la ruta vieja `niif/ACSELE/acsele_alfa` (S3 ya tenía la nueva). La configuradora la habría vuelto a publicar. Se cargó `cnf-mallas-dev` de Cedidas (solo cambiaron `salida.ruta_base` y `bronze.ruta_base`; respaldo `~/respaldo-cnf-mallas-dev-20261221T191951018637Z`). El zip viejo del 18-dic seguía en CloudShell: revisar la fecha con `unzip -l` antes de cargar.
