---
tipo: contexto
estado: vigente
actualizado: 2026-12-09
---
# Parámetros actuariales, base PRM y gestor de archivos

> Los 8 parámetros actuariales de NIIF 17 (6 CSV en `Docs-arquitecturarchvios de parametrizacion`, más IPC Tasa Técnica y Gastos), dónde viven (Bronce `NIIF17_*`, bucket y base `niif-prm`), los jobs `files-bronce-quality` y `prm-historic`, y que ningún job de los repos los lee ni los encadena una Step Function. Ver [[reunion-gestor-archivos-parametros-20261209]] y [[gestor-archivos-step-function]].

## Los 6 CSV (actuariales, no contables)
- `tablasmortalidadniif17`, `tablasmortalidadniif4`, `factormejoratablasmortalidadniif17` (112 filas por edad), `deslizamiento` (120), `factorcambiobeneficiarios` (3, por origen de renta), `primaliquidez` (1, valor 0,8).
- Separador `|`. Columnas de control: `id_lote_cargue`, `fecha_carga`, `activo`, `fec_ini_vig` y `fec_fin_vig`. Sirven a Reserva Matemática ARP y RVI.

## Dónde viven (IaC `iac-analytics-datalake-niif`, confirmado en código)
- Bronce: `s3://<bronce>/NIIF17_<PARAMETRO>/<PARAMETRO>/`, crawler a `bronce-catalog-db` (prefijo `files_`), `stacks/analytics/glue_crawlers/parameters.tf:383-394`.
- PRM: bucket `prm`, carpetas `NIIF/PRM_<PARAMETRO>/`, crawler `…-niif-prm` a la base `…-niif-prm` (prefijo `niif_`, "Glue catalog database for PRM"), `glue_crawlers/parameters.tf:703-735` y `glue_catalog/parameters.tf:18`.
- *Hipótesis:* la "DB de PDM" que mencionan es esta base PRM, o "PDM" es el modelo físico de datos que pide DWH. No confirmado.

## Quién los lee
- Ningún job ni lambda de los 35 repos, en ninguna rama, lee esas tablas, rutas o la base PRM. Las columnas `PRM_DESLIZAMIENTO` de Silver ARP y RVI salen de campos de la fuente, no de estas tablas.
- Única referencia: el job de la IaC `…-primasarl-silver-transformation` con `--PARAMS_NAME ['deslizamiento','gastos']` en Parameter Store; su script (`pcrtradicional_silver_dev_transformation.py`) no está en ningún repo. Parece declaración vieja.
- *Por confirmar:* quién ejecuta el paso Bronce → PRM y quién consume `niif_prm_*`. Existen los jobs `files-bronce-quality` y `prm-historic` (IaC `iac-analytics-datalake-niif`, `glue_jobs/parameters.tf`), pero sus scripts no están en ningún repo y ninguna Step Function los encadena. Ver [[reunion-gestor-archivos-parametros-20261209]].

## Destino y tarea nueva (2026-12-09)
- Consumidor final: Prophet (Actuaría), que lee los vigentes de cada parámetro en el SFTP de FIS. La operacionalización es la tarea [[gestor-parametros-actuariales]]; el flujo manual actual (`files-bronce-quality` → `prm-historic`) es la solución de GFT, no desplegada en PRD.

## Step Function `gestor-archivos`
- No carga estos CSV: solo procesa el Excel de Campos Única Vez. Detalle en [[gestor-archivos-step-function]].

## "Gestor operativo"
- El pedido de DWH (Andrés, 2026-12-09, canal de la daily) es el export de "la versión actualizada y optimizada del gestor operativo que está en desarrollo"; la optimización se ajusta en DEV. Eso apunta al flujo de extracción de las mallas y al repo `iac-analytics-datalake-niif-operations-manager`, no a los parámetros. Ver [[reunion-gestor-archivos-parametros-20261209]] §Pedido de DWH.
- "GestOper" aparece como nombre del archivo `Tablas Origen GestOper.txt` de la reunión de parámetros; no se confirmó que sea lo mismo que pide DWH. Preguntar a Andrés qué piezas esperan antes de exportar.
- No confundir con el gestor de configuración ([[programacion-mallas]]).
