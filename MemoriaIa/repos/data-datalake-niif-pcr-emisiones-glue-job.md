---
tipo: repo
estado: vigente
actualizado: 2026-12-11
repo: data-datalake-niif-pcr-emisiones-glue-job
categoria: glue
paso: "2 · Bronce (extracción)"
malla: transversal
---
# data-datalake-niif-pcr-emisiones-glue-job
> Extracción Oracle a Bronce de la malla 1 (Emisiones) del proceso PCR, origen Acsel-e: un solo job para los casos PCR Vida, Generales y Satélites (núcleo común una vez y luego cada caso).

## Rol en el flujo
- Primer job de `niif-snf-emisiones` (malla 1 de 4 del proceso PCR: Emisiones → Primas Cedidas → Reaseguros → Primas PCR; ver [[reunion-extraccion-victor]]). Paso 2 del diagrama. No pertenece a las 6 mallas ALFAPRD.
- Entrega al resto de la cadena genérica y a `silver_vida_deudores.py` (repo `data-datalake-emisiones-vida-glue-job`).

## Entradas y salidas
- Entra: `RUTA_CONFIG_EXTRACCION` (el JSON `pcr_vida/config_extraccion_pcr_vida.json` de `cfg-datalake-niif-config-s3`, con fuente Oracle ACSELE y un ciclo de dependencias).
- Sale: Parquet Bronce por lote y `parametros_extraccion.json` con checkpoint y estado.

## Recursos AWS que toca
- Conexión Glue a Oracle, S3 `niif-{env}-assets` y buckets Bronce/Silver. Se despliega a `glue-resources/pcr-emisiones`.

## Código
- `src/jobs/extraccion_estandar_emisiones.py`: en `quality` (sync `fbfeded`, 2026-11-25) tiene **853 líneas** (agrega advertencia si el SQL del núcleo difiere, ARQ-67; antes 819). Sin pruebas; cobertura excluida en tox/Sonar. Plan del repo: `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\plan-repo-pcr-emisiones.md`, reescrito (commit `e1a13ac`): núcleo común + ramas por caso, fases CASCADA/PARALELO, dependencias con `EXISTS`, checkpoint `_control/_SUCCESS.json`. La versión anterior (~3400 líneas, con `sampleQuery` y llaves materializadas) solo queda en ramas viejas. Análisis de tiempos en [[modularizacion-extraccion]].
- Parece una copia más antigua en un punto (la función `combinar_lotes_respaldados` está arriba y sin parámetro de tabla), por confirmar.
- Es el único glue de estos repos con carpeta `tests/`, pero solo trae `conftest.py` y paquetes vacíos. Incluye `Dockerfile`, `Makefile`, `run_local.sh`. README es plantilla inicial.

## Estado
- En Alfa: `origin/quality`, commit 900fe44 (2026-11-06). Desplegado: por confirmar.
- `quality` frente a `main` (medido en GitHub el 2026-11-12): 8 commits solo en `quality`, 0 solo en `main`, 14 archivos distintos; `quality` va 14 archivos por delante de `main`: lo de QA no se ha promovido a PRD. Ver ARQ-50 en [[auditoria-repos-2026-11]].
- Código nuevo nuestro: ninguno.
- **Modularización (2026-11-20):** está en nuestro alcance (job de Glue, pasos 2 y 3). Entra en [[modularizacion-extraccion]]; sus copias en DEV son ARQ-60 ([[auditoria-extraccion-2026-11]]).

- **README reescrito (2026-11-30, `807df66` en `feature/pcr-emisiones-tiempos`, enviado al corporativo el 2026-11-30 en el lote `20261130-111853`; aplicación allá por confirmar):** índice, cadena que lo llama (programación → manager → scheduler → `configuration-general` → Step Function), entradas, conexión, salidas, armado de SQL, paralelo y cascada en 4 niveles, flags, filtro en Spark, formas de ejecución y errores frecuentes.

- **Decisión del usuario (2026-12-11), modularizar todo el repo sobre `develop`:** `validacion_tecnica_emisiones.py` y `reutilizables_emisiones.py` pasan a paquetes propios en `src/` (`emissions_validation/`, `emissions_reusables/`), con script delgado en `jobs/`. Lo común (contrato de log, `ejecucion_id`, taxonomía, telemetría, CloudWatch, latido, paralelo con tope y el motor genérico de reintentos) va a `src/niif_glue_common/`; lo de JDBC/Oracle queda en la extracción. Un solo `modulos.zip` para los 3 jobs; DevOps agrega `--extra-py-files` a los otros dos jobs. Base local: `corporativo/emisiones-develop-20261211`.
- **Avance (2026-12-11), rama `feature/pcr-emisiones-optimizacion`:** paso 1 listo sin commit (`niif_glue_common` con reintentos por Strategy: `RetryExecutor` + `RetryPolicy` LINEAL/FIJA/EXPONENCIAL + `RecoveryStrategy` por componente; 520 pruebas, 99 %). README reestructurado con estándar de industria y diagramas Mermaid de paquetes, con permiso del usuario. Commits `9283334` (común) y `e3f249c` (README). Paso 2 listo sin commit: copias idénticas de validación y reutilizables en `tests/fixtures/referencia/` y caracterización ejecutándolos completos (Spark local, S3 y Glue simulados en `tests/jobs/glue_script_runner.py`); 577 pruebas. Hallazgo nuevo de la caracterización: con `DECIMAL(p,s)` sobre texto la validación cuenta dígitos totales y no limita la parte entera a p−s (`1234.5` pasa con `DECIMAL(5,2)`); va con las correcciones explícitas del paso 4. Paso 2 en commit `6ff584d` (sin `LEEME.txt`: el usuario pidió no tocarlo). Paso 3 listo sin commit: `emissions_validation` hexagonal + script delgado; mismo resultado que el original en 11 escenarios y mismos errores en 8; única diferencia: archivos sin filas del lote dan `SIN_FILAS` en vez de `NameError`; 1 trabajo de Spark por tabla en vez de 3; `--EJECUCION_ID` opcional (si no llega, toma `id_ejecucion` del runtime); bloque opcional `reintentos` con estrategia común `S3_TRANSITORIO`; 709 pruebas. Al desplegar, el job de validación necesita `--extra-py-files` (avisar a DevOps). Paso 3 en `f8fe6ce` y README en `97aac55`. **Decisión del usuario (2026-12-11):** la validación es 100 % AWS, sin valor configurable de paralelo: valida todas las tablas a la vez con tantos hilos como núcleos tenga Spark (`defaultParallelism`); sin commit aún. **Efecto del paso 4 (verificado en `remediacion_estandar.py:432-437` y `:553-575`):** la remediación copia Bronce a Silver filtrando solo por lote y guarda los hallazgos aparte como `PENDIENTE_ANALITICA`; el paso 4 no cambia filas ni montos de Silver: cambia `estado_validacion`, los hallazgos y `calidad_fuentes` de Silver Satélites (`silver_satelites.py:610`). **Step Function `niif-dev-emisiones` (verificado en DEV 2026-12-11):** extracción `niif-dev-extraccion-estandar-emisiones` → por caso `niif-dev-val-tecnica-emisiones` (`--RUTA_CONFIG_VALIDACION`) → `niif-dev-remediacion-estandar` → `niif-dev-silver-{vida,generales,satelites}` (los dos con el mismo `<caso>/parametros_extraccion.json`) → `niif-dev-certification` → `niif-dev-scd` ×3. La config de validación de Satélites en S3 de DEV apunta al mismo runtime. El job de reutilizables no aparece en esa Step Function.
- **Paralelo en commit (2026-12-11):** `4e61a77` (validación de tablas en paralelo) y `2d99883` (README). Rama con 7 commits sin coautor y sin push; 714 pruebas, 99 %.
- **PAUSA DEL PASO 4 (decisión del usuario, 2026-12-11): no se toca hasta validar el comportamiento con Manuel o Julio.** Condición del usuario: no alterar cifras ni romper los jobs posteriores a Emisiones. Hecho verificado en código: el job original calcula las reglas TIPO, NULO, LONGITUD y PRECISION_ESCALA por columna (`tests/fixtures/referencia/validacion_tecnica_emisiones_referencia.py:1004`), pero solo las pasa al resultado en el bloque de `:871`, que corre cuando la tabla **siguiente** no tiene filas; `:896` vacía la lista. En la práctica solo reporta `SIN_FILAS`. El paquete lo conserva a propósito (`emissions_validation/application/run_validation.py:99`). Activar las reglas no cambia filas ni montos de Silver, pero sí `estado_validacion` (más FAILED), los hallazgos de remediación y `calidad_fuentes` de Silver Satélites. Preguntas en [[preguntas-abiertas]] §Validación técnica de Emisiones. Sin revisar aún: si `rmd-ext-estandar/src/jobs/scd.py` (probable `niif-dev-scd`) y `niif-dev-certification` filtran o se detienen por esos campos; otros consumidores encontrados por búsqueda: `validacion_tecnica.py` y `scd.py` de rmd-ext-estandar y de auxilios, Silver de primas ARL/endosos/rentas y reserva ARP/RVI (otras mallas).
- **Siguen sin la pausa:** paso 5 (`emissions_reusables`) y paso 6 (configs y aviso a DevOps de `--extra-py-files`).

## Brechas y relacionadas
- **ARQ-61** rutas quemadas por ambiente (`:52-53`, `:581`) y **ARQ-63** checkpoint reutilizado / `SUCCESS` con fuentes `INCOMPLETA` (`:607-611`, `:768-776`), versión `quality` `e1a13ac2`. Caso: [[inprod-pcr-emisiones-202606]].
- **ARQ-73:** la validación técnica (`src/jobs/validacion_tecnica_emisiones.py`, segundo job del repo, sin modularizar) no aplica sus reglas a las tablas con datos. Trabajo en [[pendientes]].
- Misma exposición que el proceso de extracción estándar a exclusión de llaves y Silver parcial: [[inprod-primas-arl-202606]]. PCR sin documento funcional: [[reunion-diseno-pcr]].
- Relacionado: [[familia-mallas-alfaprd]], [[arquitectura-niif17]], [[repo-alfa-repos]]
