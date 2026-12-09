---
tipo: contexto
estado: vigente
actualizado: 2026-12-09
---
# Parámetros actuariales, base PRM y gestor de archivos

> Qué son los CSV de `Docs\05-arquitectura\archvios de parametrizacion`, dónde viven (Bronce `NIIF17_*`, bucket y base `niif-prm`), que ningún job nuestro los lee y que no los carga la Step Function `gestor-archivos` ([[gestor-archivos-step-function]]). Revisado el 2026-12-09 a pedido del usuario (pedido de DWH).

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
- *Por confirmar:* quién carga los CSV a Bronce y quién los pasa a PRM; probablemente los consumen los motores actuariales o Athena. Pregunta en [[preguntas-abiertas]].

## Step Function `gestor-archivos`
- No carga estos CSV: solo procesa el Excel de Campos Única Vez. Detalle en [[gestor-archivos-step-function]].

## "Gestor operativo"
- El término no está definido en documentos de Alfa. En la memoria lo usamos como etiqueta del repo `iac-analytics-datalake-niif-operations-manager` (interpretación nuestra). En el proyecto, "gestor" casi siempre es el gestor de configuración ([[programacion-mallas]]). Ante un pedido de "export del gestor operativo", preguntar qué piezas esperan.
