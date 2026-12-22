---
tipo: inprod
estado: vigente
actualizado: 2026-12-15
---
# Incidente: Emisiones no termina en QA y Cedidas sin reutilizables (10 y 11 dic 2026)

> La Step Function `niif-qa-emisiones` (`EMISIONES-202606-20261210T150550Z`, lote `20261210150552`) falló después de la extracción. Causas: cambio de IVA/RRC desplegado a medias, configs de validación dañadas por un reemplazo `DEV`→`qa`, un `parametros_extraccion.json` viejo subido en un despliegue y la remediación descartando tablas `REUSED`. Se sacó a mano hasta Silver y se dejó el READY para Cedidas el 11 dic 21:50 UTC. El job de reutilizables nunca había terminado bien en QA.

Relacionado: [[data-datalake-niif-pcr-emisiones-glue-job]], [[data-datalake-emisiones-vida-glue-job]], [[data-datalake-niif-rmd-ext-estandar-glue-job]], [[cfg-datalake-niif-config-s3]], [[iac-analytics-datalake-niif-operations-manager]], [[data-datalake-niif-pcr-cedidas-glue-job]], [[inprod-rvi-lotes-ausentes-qa-20261130]] (misma `construir_ruta_destino_silver` y el mismo patrón de despliegue que pisa el estado), [[tiempos-pcr-emisiones]].

Versión de QA: la **no modular**. Las salidas y scripts de ese diagnóstico se borraron el 2026-12-22 (siguen en el historial de Git del repo `alfa`, commit `f66987b`).

## Causas confirmadas (con evidencia)
1. **IVA/RRC a medias** (`RRC_IVA_COMISION_V1`, bloque `ajuste_iva_comision_rrc`). Tocó 5 archivos de `niif-qa-assets`:
   - `silver_generales.py` (`9de5bf98f3b2`): función `iva_comision_intermediario`, columna `iva_comision_intermediario`.
   - `silver_satelites.py` (`7f7b4dfa1540`): `preparar_iva_comision_rrc`, llena `IVA_COMIS_AGE`.
   - `config_val_tec_generales.json` y `config_val_tec_satelites.json`.
   - `config_scd_generales.json`: columna `IVA_COMISION_INTERMEDIARIO`.

   Exige `openitem`, `openitemreference`, `uaadetail`, `property`, `stca_doctype` y `stst_systemproperty`, que la extracción no baja. En DEV se quitaron de la extracción el 1 dic.
   - Validación de Generales y Satélites: FAILED.
   - Silver Generales: FAILED por `openitem`.
   - Silver Satélites: FAILED por Lake Formation, porque `spark.table` de una tabla inexistente cae a la base `default`, sin permiso para el rol `niif-qa-jobs-silver-emisiones`.
   - Las configs y la SCD se subieron el 11 dic a las 14:47:05 UTC; los scripts, antes.
2. **Reemplazo `DEV`→`qa` en todo el archivo** de las configs de validación: `RUD_ISINHERITEDEVENT` quedó `RUD_ISINHERITEqaENT`, y también se dañaron `IOD_`, `COD_` y `DOCUMENTOIDENTIDADDEVALUE`.
3. **`pcr-vida/parametros_extraccion.json` con el lote `20261125200536`**, subido en el mismo segundo (14:47:05 UTC). La remediación copió a Silver el lote viejo. *Propuesta:* es un despliegue de `cfg-datalake-niif-config-s3` que pisa archivos de ejecución, el mismo patrón de ARQ-72.
4. **La remediación descarta las tablas `REUSED`.** La extracción se completó en 2 ejecuciones: `jr_a10d`, y luego `jr_e208` con 115/115 tablas en Bronce. En total 192,9 DPU-h y 544,4 min, contra 373,8 el 9 dic. En la versión de QA (`b2f1935a5cd2`, distinta al repo `3ba36abe5b2a`), `debe_disponibilizar_dataset` (`:202-207`) solo copia `SUCCESS`/`COMPLETE`, así que las `REUSED` quedaron `SKIPPED` y Silver quedó sin tablas.
5. **El Redrive no relanza nada:** el `Catch` lleva a `FalloMalla`.

## Reutilizables para Cedidas (`niif-qa-preparacion-reutilizables-emisiones`)
- Antes del 11 dic tenía 0 ejecuciones exitosas: 1 FAILED (`duplicate column`) y 2 STOPPED. Lo usa Cedidas (`extraccion_estandar_cedida.py:212-220`).
- Fallas de origen en `config_preparacion_reutilizables_emisiones.json`:
  - Lee del catálogo Silver, donde `periodo_negocio` y `lote_cargue_id` son a la vez partición y columna (`duplicate column`), y lee todos los lotes.
  - Las ramas apuntan a `t_data_domain/<caso>/silver_preparado_<caso>/`, que no escribe nadie.
  - Las 3 tablas de coberturas apuntan a un catálogo de Bronce donde no existen.
- Sin `s3:PutObject` en `alfa-datalake-qa-silver/niif/emisiones/reutilizables/*`: la política `silver_emisiones_job_policy` (`data.tf:3143-3256`) no la incluía.

## Arreglo aplicado en QA (lo ejecutó el usuario)
- Restaurados con `copy-object` los 5 archivos a la versión anterior al IVA:
  - val generales, desde `Xy4LzZ…`, nueva `Fzmevd.c6Otl7sLfybxEYmkrZADcgfzv`;
  - val satelites, desde `4l2hWo3c…`, nueva `UOPPSdh_ArQXTIQdORTBGqnVymVn5CqZ`;
  - SCD generales, desde `QtkggfyF…`, nueva `nwjJTbk5BdGkTZ5d7VRVAgfSYeOfRDqf`;
  - `silver_generales.py` del 20 nov (`79ac6b6b07fc`);
  - `silver_satelites.py` del 20 nov (`fc3010a920be`, nueva `yQid6iAp0R0wR_2RXDBJm6xwxyBew3s9`).
- `corregir-manifiestos-reused.sh aplicar`: `REUSED` pasó a `COMPLETE` con `datos_nuevos true`. Resultado: pcr-vida 25/25, generales 45/45 y satelites 32 de 59.
- `continuar-emisiones-silver.sh` (`a2b9ec5e72dc`): validación → remediación → Silver por caso, con los mismos argumentos que la Step Function.
  - Silver pcr_vida: 252 s.
  - Silver generales: 316 s.
  - Silver satelites: 1084 s.
- Config de reutilizables, solo en QA (respaldo en CloudShell `~/reutilizables-actual.json`):
  - 11 tablas del núcleo y de acuerdos en `s3_parquet` sobre `niif/ACSELE/acsele_alfa/<t>/periodo_negocio={P}/lote_cargue_id={L}/caso_uso=pcr_vida/data/`.
  - Coberturas en `niif/ACSELE/<t>/…/caso_uso=satelites/data/`, sin `acsele_alfa`.
  - Ramas en `preparacion_emisiones/<caso>/periodo_negocio={P}/`. Satélites queda **fija** en `ejecucion_preparacion=420fa49764b24aa0bf3b8343071cbc92/`, porque ese Silver no escribe por periodo (`silver_satelites.py:707`).
- DevOps agregó el permiso `EscribirReutilizablesEmisiones` en la IaC y lo aplicó en QA.
- `jr_7d8575b5`: SUCCEEDED en 129 s. READY y 4 tablas: `em_3`, `em_opr` y `em_pub_acu` con 72 archivos cada una; `em_st_cob` con 1, sin revisar. Cedidas sigue por su flujo normal.
- Cedidas (`PRIMAS-CEDIDAS-202606-20261211220804`) vuelve a ejecutar el job en su paso `00_REUTILIZABLES_EMISIONES` con **su propio** `--LOTE_CARGUE_ID` (`20261211220804`). El marcador `{LOTE_CARGUE_ID}` de las rutas buscó ese lote: `Path does not exist`, a los 46 s. Arreglo en QA: las 14 rutas con el lote de Emisiones fijo (`20261210150552`); respaldo en `~/reutilizables-con-marcador.json`. El READY queda con el lote de Cedidas (`:121`). *Fondo, pendiente:* el lote de lectura debe salir de lo publicado por Emisiones, no del argumento.

## El IVA en Git `quality` al 2026-12-11 (superado: ver "Estado en Git al 2026-12-15")
- `cfg-datalake-niif-config-s3` `quality` `c4dfa26`: 5 archivos (`config_extraccion_*`, `config_val_tec_*` de generales y satelites, `config_scd_generales.json`).
- `data-datalake-emisiones-vida-glue-job` `quality` `599083f` (PR #14): `silver_generales.py` y `silver_satelites.py`.
- `data-datalake-niif-pcr-emisiones-glue-job` `quality` `9cb0fe5`: solo el `README.md`.
- Riesgo: el próximo despliegue de `quality` a QA deshace la restauración manual. Falta comparar el hash de los scripts con `9de5bf98f3b2`/`7f7b4dfa1540`.

## Estado en Git al 2026-12-15 (`main` = `quality` del 14 dic, `bc9a828`; `develop` del 11 dic, `da58754`)
- **Silver ya sin el IVA en Git:** `silver_generales.py` `79ac6b6b07fc` y `silver_satelites.py` `fc3010a920be` en las dos ramas, iguales a los restaurados en QA (versión del 20 nov). `silver_generales.py` no tiene `iva_comision`.
- **Configs con el IVA todavía** (`cfg-datalake-niif-config-s3`): `config_extraccion_generales/satelites` con el bloque `ajuste_rrc_iva_comision` (`RRC_IVA_COMISION_V1`) y las 6 tablas; `config_val_tec_*` y `config_scd_generales.json` también. *Riesgo, sin probar:* la SCD de Generales espera `IVA_COMISION_INTERMEDIARIO`, que el Silver de Git no produce.
- **Pymes (55139):** en las listas de productos del núcleo y de los ciclos de Generales en las dos ramas (ARQ-67 corregido en la configuración de Git). `silver_generales.py` lo nombra 1 vez; los conceptos de PCE-1b no se revisaron.
- **Nuestra extracción modular** (`feature/pcr-emisiones-optimizacion`) valida sin error las 3 configs de `main` (`normalize_config` + `validate_config`); la extracción del IVA es solo configuración. Los fixtures del repo (10 dic) tienen Pymes pero no las 6 tablas del IVA.
- Compromisos de negocio (correo de Zulmira, 2026-11-25): Pymes en las pruebas de diciembre; ajuste de Protección Financiera (Manuel); validar la lógica del IVA de comisión de intermediario contra el RRC.

## Pendiente
- Ver [[pendientes]] §Emisiones QA 11 dic.
- Avisar a Manuel y DevOps: no desplegar `quality` de Silver ni de configs a QA hasta que la extracción baje las 6 tablas del IVA o se revierta.
- *Brechas propuestas, sin ID todavía:* remediación con `REUSED`, Silver Satélites sin partición por periodo, config de reutilizables sin probar, despliegue que pisa `parametros_extraccion.json`.
