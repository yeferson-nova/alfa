---
tipo: feature
estado: vigente
actualizado: 2026-12-20
---
# Optimización de tiempos de Primas Cedidas

> Contexto para el agente de Cedidas (paso de tiempo, meta 1,5 h contra 28,3 h). El cuello es leer tablas completas de Oracle y descartar ~99 % en Spark; filtrar más en Spark no ayuda. Lo que baja el tiempo es que Oracle envíe menos filas: rangos de llave, filtros simples en la consulta y leer `REINSURANCEOPERATION` una vez. Es cambio de código, no solo de JSON.

Base medida en `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\02-primas-cedidas\README.md` (línea base y 2.ª medición) e ideas en `plan-repo-pcr-cedidas.md` (paso 5). Ficha: [[data-datalake-niif-pcr-cedidas-glue-job]]. Origen de la discusión: [[reunion-modularizacion-optimizacion-20261201]]. Tiempos medidos el 19-20 dic y propuestas nuevas en [[tiempos-flujo-pcr]].

## Por qué filtrar en Spark no ahorra tiempo
- Ya se filtra en Spark: con más de 5.000 llaves (`limite_in`) la fase hace lectura completa particionada y semi-join en Spark.
- Spark solo filtra lo que ya recibió: Oracle lee la tabla entera, los datos viajan a Glue y luego se descartan. El universo tiene de 3,9 a 13,8 M llaves, así que las 6 fases lentas (`04C`, `02`, `06B`, `03C`, `03B`, `06A` = 97 % del tiempo) leen tablas de 417 a 6.195 M filas y guardan ~1 %.
- El 99 % del costo (lectura en Oracle y transferencia) se paga antes de llegar a Spark.

## Qué sí baja el tiempo (sin tocar Oracle)
- **Rangos de llave:** `WHERE llave BETWEEN mín AND máx` en varias partes; Oracle filtra antes de enviar y Spark hace el cruce exacto sobre lo poco que llega. Funcionó en Emisiones ([[oracle-acsele-pcr]], tabla de lectura partida). Sirve si las llaves del periodo están acotadas: medir el rango antes.
- **Filtros simples en la consulta** (periodo, fecha, estado): Spark los empuja a Oracle por JDBC. Un cruce contra millones de llaves no se empuja.
- **`REINSURANCEOPERATION` una vez**, no 20 (una por ventana en la fase `02`); evaluar el índice `IX_RO_CXT01`.
- Spark sigue filtrando como paso final y exacto; las cifras no cambian (probar equivalencia contra la línea base).

## Qué se reutiliza de Emisiones y qué no
- **Sí:** forma de trabajar (línea base → modular → observabilidad → tiempo), arquitectura hexagonal, ID de ejecución, logs `niif17-log/1` y los parámetros de lectura del catálogo (tope de sesiones, particiones, `fetchsize`; estándar §8.2-8.5, [[proceso-pcr]]).
- **No:** en Emisiones el cuello es la consulta (87 % en Oracle por el contexto recalculado; se resolvió con concurrencia y lectura partida). En Cedidas es el volumen leído de más. Cada job tiene su propio código; "solo cambiar el JSON" no aplica todavía.

## Riesgos para el trabajo
- `em_*` y `READY` sin productor en los repos (los escribe `niif-dev-preparacion-reutilizables-emisiones`, por confirmar código y repo); sin ellos Cedidas falla al arrancar.
- Sin IaC ni configuración versionada; versión de la línea base desconocida (decisión pendiente del usuario: `quality` o DEV).
