---
tipo: feature
estado: vigente
actualizado: 2026-11-30
---
# Modularización de componentes (tarea transversal)

> Tarea abierta el 2026-11-20: pasar los jobs genéricos del medallón a código hexagonal, cerrando en el mismo cambio su deuda técnica (con su configuración) y su observabilidad. Abierta a más componentes.

Humano: `Tareas\Modularizacion\README.md`.

## Estándar común (2026-11-30, decisión del usuario)
- **Documento único (2026-11-30, decisión del usuario):** el README de `PCR` se unificó en `Tareas\Modularizacion\README.md`: estándar, forma de trabajar (§3), catálogo de parámetros (§8) y proceso PCR (§10.2). Las carpetas de malla solo llevan lo propio. Regla explícita en §5: ni comentarios ni parámetros o variables quemadas en el código.
- `Tareas\Modularizacion\README.md` es **el estándar para todos los componentes** (jobs, lambdas y otros), con la extracción de PCR Emisiones como ejemplo comprobado en código.
- Cubre: capas hexagonales y su prueba de arquitectura; código sin comentarios; estructura del `ejecucion_id` (`MALLA-periodo-AAAAMMDDTHHMMSSZ`, más 12 hex solo si se genera de respaldo); canal por el que llega en cada tipo de componente; cómo se entrega al siguiente (columna, archivo de control, DynamoDB, metadatos S3, payload o argumento); logs `niif17-log/1` cortos; métricas `NIIF17/<componente>`; trazas por `PASO_INICIO`/`PASO_FIN` en Glue; reducción de tiempos (5:21 → 2:09); lista de verificación.
- *Propuesta* escrita ahí: si el ID llega por argumento y por dato y no coinciden, el componente se detiene con error de configuración. Emisiones no la aplica (primer paso).

## Qué es la tarea
- Cada componente sale con cuatro cosas (la cuarta, menos tiempo de ejecución, 2026-11-30): código modular con red de caracterización, brechas cerradas junto con su configuración (JSON, `cnf-mallas` y configurador, regla 12 de [[preferencias-usuario]]) y observabilidad (contrato de log v1 y `ejecucion_id`, fases 2a y 2c de [[roadmap-observabilidad]]).
- Reglas: medir antes de cambiar; los resultados no cambian (prueba de equivalencia); nada supuesto.
- Repo base: [[data-datalake-niif-rmd-ext-estandar-glue-job]], rama `feature/modular-rmd-ext-estandar` (solo la red de caracterización y las carpetas; le faltan los 6 commits de `bugfix/scd-freno-periodo`, hay que rebasarla).

## Componentes
| Componente | Nota | Estado |
|---|---|---|
| Extracción (estándar y Emisiones) | [[modularizacion-extraccion]] | En diseño (opción D) |
| Validación técnica | (por crear) | Sin empezar |
| Remediación | [[data-datalake-niif-rmd-ext-estandar-glue-job]] (reglas activables) | Sin empezar |
| SCD | [[fix-scd-freno-periodo]] | Corregido sin modular |

Componente nuevo: crear `Tareas\Modularizacion\<Componente>\` y una nota `modularizacion-<componente>` enlazada aquí.

Pendientes: [[pendientes]]. Brechas: [[auditoria-extraccion-2026-11]].
