---
tipo: feature
estado: vigente
actualizado: 2026-12-16
---
# Modularización de componentes (tarea transversal)

> Tarea abierta el 2026-11-20: pasar los jobs genéricos del medallón a código hexagonal, cerrando en el mismo cambio su deuda técnica (con su configuración) y su observabilidad. Abierta a más componentes.

Humano: `Tareas\Modularizacion\README.md`.

## Estándar común (2026-11-30, decisión del usuario)
- **Documento único (2026-11-30, decisión del usuario):** el README de `PCR` se unificó en `Tareas\Modularizacion\README.md`: estándar, forma de trabajar (§3), catálogo de parámetros (§8) y proceso PCR (§10.2). Las carpetas de malla solo llevan lo propio. Regla explícita en §5: ni comentarios ni parámetros o variables quemadas en el código.
- `Tareas\Modularizacion\README.md` es **el estándar para todos los componentes** (jobs, lambdas y otros), con la extracción de PCR Emisiones como ejemplo comprobado en código.
- Cubre: capas hexagonales y su prueba de arquitectura; código sin comentarios; estructura del `ejecucion_id` (`MALLA-periodo-AAAAMMDDTHHMMSSZ`, más 12 hex solo si se genera de respaldo); canal por el que llega en cada tipo de componente; cómo se entrega al siguiente (columna, archivo de control, DynamoDB, metadatos S3, payload o argumento); logs `niif17-log/1` cortos; métricas `NIIF17/<componente>`; trazas por `PASO_INICIO`/`PASO_FIN` en Glue; reducción de tiempos (5:21 → 2:09); lista de verificación.
- **Nombre del paquete común (2026-12-16, decisión del usuario):** `niif_glue_common` (antes `emissions_common`, que confundía en Cedidas). Mismo árbol `b0384b0` en los 3 repos modulares: `pcr-emisiones` `c056f00` (`feature/pcr-emisiones-optimizacion`), `emisiones-vida` `2fa8687` (`feature/silver-emisiones-modular`) y `pcr-cedidas` `acc3ea1` (`feature/pcr-cedidas-modular`). Los zips de `Tareas\Modularizacion\PCR\01-emisiones\` se regeneraron; los que están en DEV tienen el nombre viejo.
- **Código común por repo (2026-12-15, decisión del usuario):** cada repo modular lleva su propia copia del paquete común (`niif_glue_common`: contrato de log, `ejecucion_id`, eventos, métricas, reintentos, S3) y publica un solo zip para `--extra-py-files`; DevOps va actualizando los Jenkins. Cada componente tiene su propia observabilidad, pero conserva el `ejecucion_id` que llega desde el inicio del flujo. Primer caso: el Silver de Emisiones (`data-datalake-emisiones-vida-glue-job`, rama `feature/silver-emisiones-modular`).
- **Silver de Emisiones, fase 1 (modular) terminada el 2026-12-16, sin commit:** paquete `src/emissions_silver` (dominio, transformaciones, aplicación, adaptadores, config) y scripts delgados `src/jobs/silver_{generales,satelites,vida}.py`. Caracterización contra la copia del original en `tests/fixtures/referencia/`: diferencia exacta 0 en Generales (con y sin Gold), Vida y Satélites (datos, esquema, runtime y archivo de control). 268 pruebas y cobertura del 98 %. Única diferencia de bytes: Generales y Vida ya no agregan el salto de línea final al JSON del runtime. Hallazgos para la fase 2: Generales se cae si falta `oamihogarseguro` (`hogar_cod_tipo_bien`), la regex heredada `.0$` de Satélites en `CODIGO_COMPANIA` y `DIVIPOL_TOM`, y el `CAST` de decimal a texto que deja `.0000000000` (sin validar en DEV). Fase 1 en el commit `ea0a1b9`.
- **Silver de Emisiones, fase 2 (deuda técnica) hecha el 2026-12-16, sin commit.** Decisiones del usuario: `--RUTA_CONFIG_SILVER` obligatorio en los 3 casos (sin él, el job falla); una columna de Silver que Gold no tiene se conserva al final; el IVA queda siempre en `DECIMAL(38,10)` (`tipos_fijos` en la configuración); entran los 3 hallazgos. Cambios: `domain/silver_config.py` lee `config_silver_<caso>.json` (productos, compañía, estados, roles, conceptos, suma asegurada, IVA RRC, `tipos_fijos`), falla con `SilverConfigError` si falta una clave y emite `CONFIGURACION_SILVER_CARGADA` con la versión. Las constantes de negocio salieron del código; los JSON están en `tests/fixtures/config_silver/` y deben ir a `cfg-datalake-niif-config-s3` (`src/generales/`, `src/pcr-vida/`, `src/satelites/`). Una sola regex `\.0+$` para los ceros decimales (antes `.0$`, que con fuentes `decimal(38,10)` dejaba `50.00000000`). Generales crea todas las columnas de atributos opcionales (ya no se cae sin `oamihogarseguro`). 303 pruebas y cobertura del 98 %.
- **Silver de Emisiones, salida por periodo (2026-12-16, sin commit, decisión del usuario):** Satélites escribe en `preparacion_emisiones/satelites/periodo_negocio=P/` con `overwrite` y deja el control en `controles/periodo_negocio=P.json` (antes `ejecucion_preparacion=<hex>` con `errorifexists`). Se quitó la ruta por ejecución (`runtime_rules.py`, `profiles.py`, `contract.py`). La ruta exacta ya se publica en `ruta_silver_preparada` de `parametros_extraccion.json`, y SCD la lee de ahí. La caracterización declara esa diferencia contra el original; hay una prueba nueva que vuelve a ejecutar sobre el mismo periodo. 304 pruebas. Commit `e58ef59`.
- **Silver de Emisiones, fase 3 (observabilidad), commit `65ad6b5` (2026-12-16, sin coautor):** mismo patrón que la validación técnica. `domain/steps.py` (pasos `cargar_configuracion`, `registrar_fuentes`, `construir_silver`, `alinear_gold`, `escribir_silver`, `publicar_runtime`) y `domain/observability_profile.py` (catálogo `SLV-CFG/ORI/DAT/ESC/PER/PLA-001`, namespace `NIIF17/PreparacionSilver`). `ejecucion_id` = `--EJECUCION_ID` o el `id_ejecucion` del runtime o generado (`GENERADO_EN_SILVER`), ligado a cada línea `niif17-log/1` con periodo, lote y caso; eventos a CloudWatch Logs `/aws-glue/jobs/output`, secuencia `eventos/EMISIONES/<job>/<job_run_id>`. La columna `id_ejecucion` del dato no cambia (sigue saliendo del runtime). 322 pruebas, 98 %.
- *Propuesta* escrita ahí: si el ID llega por argumento y por dato y no coinciden, el componente se detiene con error de configuración. Emisiones no la aplica (primer paso).

## Qué es la tarea
- Cada componente sale con cuatro cosas (la cuarta, menos tiempo de ejecución, 2026-11-30): código modular con red de caracterización, brechas cerradas junto con su configuración (JSON, `cnf-mallas` y configurador, regla 12 de [[preferencias-usuario]]) y observabilidad (contrato de log v1 y `ejecucion_id`, fases 2a y 2c de [[roadmap-observabilidad]]).
- Reglas: medir antes de cambiar; los resultados no cambian (prueba de equivalencia); nada supuesto.
- Repo base: [[data-datalake-niif-rmd-ext-estandar-glue-job]], rama `feature/modular-rmd-ext-estandar` (solo la red de caracterización y las carpetas; le faltan los 6 commits de `bugfix/scd-freno-periodo`, hay que rebasarla) (2026-12-16: el trabajo pasó a `feature/pcr-cedidas-modular`, commits `144171f` y `7ec7432`, red de caracterización en verde con los scripts actuales, 80 pruebas).

## Componentes
| Componente | Nota | Estado |
|---|---|---|
| Extracción (estándar y Emisiones) | [[modularizacion-extraccion]] | En diseño (opción D) |
| Validación técnica | (por crear) | Sin empezar |
| Remediación | [[data-datalake-niif-rmd-ext-estandar-glue-job]] (reglas activables) | Sin empezar |
| SCD | [[fix-scd-freno-periodo]] | Corregido sin modular |

Componente nuevo: crear `Tareas\Modularizacion\<Componente>\` y una nota `modularizacion-<componente>` enlazada aquí.

Pendientes: [[pendientes]]. Brechas: [[auditoria-extraccion-2026-11]].
