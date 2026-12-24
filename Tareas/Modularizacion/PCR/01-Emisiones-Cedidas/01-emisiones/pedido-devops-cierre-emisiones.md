# Pedido a DevOps: cierre de Emisiones

Fecha: 2026-12-16. Malla: `niif-${env}-emisiones`.

Para cerrar Emisiones vamos a entregar código nuevo en tres repos. Para que funcione en los ambientes, necesitamos cuatro cambios de infraestructura y respuestas a tres preguntas sobre el pipeline. Los cambios de infraestructura van en el repo `iac-analytics-datalake-niif-operations-manager`. Nosotros no modificamos la IaC: aquí va el cambio exacto, para que lo apliquen ustedes.

## Qué entregamos

| Repo | Rama | Qué trae |
|---|---|---|
| `data-datalake-emisiones-vida-glue-job` | `feature/silver-emisiones-modular` | Los 3 Silver (Vida, Generales y Satélites) con código modular, configuración externa, salida de Satélites por periodo y logs `niif17-log/1` con `ejecucion_id` |
| `data-datalake-niif-pcr-emisiones-glue-job` | `feature/pcr-emisiones-optimizacion` | Extracción y validación técnica modulares, reintento ante caídas de Oracle y sonda TCP |
| `cfg-datalake-niif-config-s3` | `feature/config-emisiones-iva` | `config_silver_<caso>.json` de los 3 casos, 6 tablas del IVA pasadas de la fase 10 a la 8, y `COALESCE(<columna>, 0)` en el resumen de `emisiones/emisiones.json` |

## Orden de despliegue

```
1. cfg-datalake-niif-config-s3   → publicar los JSON en niif-${env}-assets
2. IaC (puntos 1 a 4 de abajo)   → apply
3. Repos de Glue                  → develop (DEV)
4. Ejecución completa de Emisiones en DEV
5. Si DEV pasa                    → quality (QA) y luego main (PRD)
```

Si se despliega el código antes que los pasos 1 y 2, los jobs fallan al arrancar. Sin `--RUTA_CONFIG_SILVER` los Silver se detienen a propósito. Sin `--extra-py-files` todos fallan con `ModuleNotFoundError`.

## Cambios de infraestructura

### 1. `--RUTA_CONFIG_SILVER` en las 3 tareas Silver

Archivo: `stacks/app-integration/step_functions/datafiles/niif-snf-emisiones.json`. Va en `Arguments`, junto a `--S3_SLV_PREP_PATH`, en las líneas 153, 267 y 382.

| Tarea | Job | Argumento nuevo |
|---|---|---|
| `PreparacionSilver_PCR_VIDA` | `niif-${env}-silver-vida` | `"--RUTA_CONFIG_SILVER": "s3://niif-${env}-assets/pcr-vida/config_silver_pcr_vida.json"` |
| `PreparacionSilver_GENERALES` | `niif-${env}-silver-generales` | `"--RUTA_CONFIG_SILVER": "s3://niif-${env}-assets/generales/config_silver_generales.json"` |
| `PreparacionSilver_SATELITES` | `niif-${env}-silver-satelites` | `"--RUTA_CONFIG_SILVER": "s3://niif-${env}-assets/satelites/config_silver_satelites.json"` |

Estos JSON los publica el pipeline de `cfg-datalake-niif-config-s3`, desde `src/pcr-vida/`, `src/generales/` y `src/satelites/`. El rol `jobs-silver-emisiones` ya puede leer esas carpetas (`glue_jobs/data.tf`, sentencias `AdministrarAssetsSilverEmisiones` y `LeerAssetsEmisiones`), así que no hace falta otro permiso.

### 2. `--extra-py-files` en 5 jobs

Archivo: `stacks/analytics/glue_jobs/parameters.tf`, en `default_arguments` de cada job.

| Job | Línea | Paquete |
|---|---|---|
| `extraccion-estandar-emisiones` | 728 | `s3://${var.project}-${terraform.workspace}-assets/glue-resources/pcr-emisiones/modulos.zip` |
| `val-tecnica-emisiones` | 1037 | `s3://${var.project}-${terraform.workspace}-assets/glue-resources/pcr-emisiones/modulos.zip` |
| `silver-generales` | 948 | `s3://${var.project}-${terraform.workspace}-assets/glue-resources/emisiones-vida/modulos.zip` |
| `silver-vida` | 978 | `s3://${var.project}-${terraform.workspace}-assets/glue-resources/emisiones-vida/modulos.zip` |
| `silver-satelites` | 1008 | `s3://${var.project}-${terraform.workspace}-assets/glue-resources/emisiones-vida/modulos.zip` |

Ejemplo para un Silver:

```hcl
          "--extra-py-files" = "s3://${var.project}-${terraform.workspace}-assets/glue-resources/emisiones-vida/modulos.zip"
```

La ruta exacta del zip depende de la respuesta a la pregunta A. Los roles ya pueden leer `glue-resources/*`.

### 3. Permitir las métricas `NIIF17/*`

Archivo: `stacks/analytics/glue_jobs/data.tf`, sentencia `PublishGlueJobMetrics` de `glue_jobs_common_policy` (líneas 3540 a 3558). Hoy solo deja publicar en el namespace `Glue`, así que se rechazan las métricas de la extracción, la validación y el Silver.

Hoy:

```hcl
    condition {
      test     = "StringEquals"
      variable = "cloudwatch:namespace"
      values = [
        "Glue"
      ]
    }
```

Cambio:

```hcl
    condition {
      test     = "StringLike"
      variable = "cloudwatch:namespace"
      values = [
        "Glue",
        "NIIF17/*"
      ]
    }
```

Hay que cambiar `StringEquals` por `StringLike`, porque `StringEquals` no acepta el comodín `*`. Los namespaces que usamos son `NIIF17/Extraccion`, `NIIF17/ValidacionTecnica` y `NIIF17/PreparacionSilver`.

### 4. Publicar la configuración de `cfg-datalake-niif-config-s3`

Ejecutar el pipeline del repo con la rama `feature/config-emisiones-iva`. Archivos que cambian:

| Archivo | Cambio |
|---|---|
| `src/generales/config_silver_generales.json` | Nuevo |
| `src/pcr-vida/config_silver_pcr_vida.json` | Nuevo |
| `src/satelites/config_silver_satelites.json` | Nuevo |
| `src/generales/config_extraccion_generales.json` | 6 tablas de la fase 10 a la 8 |
| `src/satelites/config_extraccion_satelites.json` | 6 tablas de la fase 10 a la 8 |
| `src/emisiones/emisiones.json` | Resumen de la notificación: `COALESCE(<columna>, 7)` → `COALESCE(<columna>, 0)`, montos redondeados a pesos (`ROUND(<suma>, 0)`) y formato con punto de miles |

Las 6 tablas son `OPENITEM`, `OPENITEMREFERENCE`, `UAADETAIL`, `PROPERTY`, `STCA_DOCTYPE` y `STST_SYSTEMPROPERTY`.

## Preguntas sobre el pipeline

12 repos de Glue en `quality` usan ahora `glueJobsNiffPipeline`. No tenemos el código de esa librería, por eso preguntamos.

**A. ¿`glueJobsNiffPipeline` genera un zip con los paquetes de `src/`?** Nuestros repos tienen paquetes Python dentro de `src/` (`niif_glue_common`, `emissions_silver`, `emissions_extraction`, `emissions_validation`), además de los scripts de entrada en `src/jobs/`. Necesitamos saber si el pipeline los publica en un zip, con qué nombre y en qué ruta de `niif-${env}-assets`. Eso define el valor de `--extra-py-files` del punto 2. Si no lo hace, ¿cómo prefieren publicarlo?

**B. ¿El pipeline ejecuta `tox` o `pytest`?** Las pruebas del Silver necesitan Java y PySpark 3.5 y tardan unos 12 minutos. Si el pipeline las ejecuta, el agente de Jenkins necesita Java, o hay que acordar qué subconjunto se ejecuta ahí.

**C. ¿`data-datalake-niif-pcr-emisiones-glue-job` también pasa a `glueJobsNiffPipeline`?** En `quality` sigue con `glueJobsClientesPipeline`, a diferencia de los otros 12 repos. Si se migra, lo ajustamos en la misma entrega.

## Cómo verificamos en DEV

Después del despliegue ejecutamos Emisiones completo en DEV y revisamos:

- Que los 5 jobs arranquen sin `ModuleNotFoundError` ni `SilverConfigError`.
- Que Satélites escriba en `s3://alfa-datalake-dev-silver/niif/preparacion_emisiones/satelites/periodo_negocio=<periodo>/`.
- Que el log de cada job tenga eventos `niif17-log/1` con `ejecucion_id`, en `/aws-glue/jobs/output` con la secuencia `eventos/EMISIONES/<job>/<job_run_id>`.
- Que aparezcan métricas en los namespaces `NIIF17/*` (`aws cloudwatch list-metrics --namespace NIIF17/PreparacionSilver`).
