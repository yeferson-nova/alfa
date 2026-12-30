---
tipo: inprod
estado: vigente
actualizado: 2026-12-30
---
# Incidente: Auxilios Funerarios 202602 falla en la extracción de QA (24 dic 2026)

> `niif-qa-extraccion-estandar-optimized` falla con `general/anp_distribucion_vig_pension: claves sin respaldo en su lote Bronze/Silver` (lote `1795127564`). Causa: ARQ-70 y ARQ-71, la misma de [[inprod-primas-rentas-202606]] §9 y [[inprod-rvi-lotes-ausentes-qa-20261130]]. Decisión del usuario (30 dic): no se copia el lote; se corrige en código. Sin empezar.

## Evidencia (QA, solo lectura, 30 dic; horas de Bogotá)
- Auxilios 202602 falló el 1, el 3 y el 24 de diciembre. El último que terminó bien fue 202601, el 19 nov. Solo se vio el mensaje de error del 24.
- El lote `1795127564` lo creó Rentas 202602 el 19 nov 17:32. Auxilios y Rentas comparten el `segmento_id` por periodo y tabla, así que Auxilios depende de ese lote.
- Bronce: ya no lo tiene; el 30 dic solo está el lote `1798149995` (RVI 202606, 24 dic 17:06).
- Silver: está solo en la raíz (20 archivos por tabla: 753.218 filas en `anp_distribucion_vig_pension` y 79.130 en `anp_pensiones`). Hay carpetas `caso_uso=` desde el 30 nov y Spark ignora la raíz.
- `anp_pensiones` está igual y sería la siguiente en fallar. `anp_pensionado_novedad` no tiene llaves de 202602: se extrae completa.
- Las dos tablas de giro están en Bronce con el lote `1796140528` (Auxilios, 1 dic).

## Decisión del usuario (2026-12-30): se corrige en código, no se copia
- La copia del lote a `caso_uso=auxilios_funerarios/data/` se descartó: solo destraba un periodo y las siguientes ejecuciones volverían a fallar. La revisión previa dio `PASS` en las dos tablas (20 archivos y filas completas cada una); **no se copió nada**.
- Auxilios 202602 sigue sin terminar en QA hasta que se despliegue el arreglo.

## Qué debe resolver el arreglo (diseño sin definir ni aprobar)
- **ARQ-70:** la extracción arma y revisa Silver en la raíz (`extraccion_estandar_optimized.py:1211-1213` y `:619-770`) y la remediación escribe y busca en `caso_uso=<caso>/data/`. Las dos deben ver los mismos lotes, incluidos los que ya están en la raíz.
- **ARQ-71:** Bronce compartido se escribe en `overwrite` sin partición por lote si no hay exclusión (`:1500-1520`): una malla borra el lote que otra necesita.
- **Llaves compartidas:** el `segmento_id` no lleva la malla (`:516-527`): Auxilios da por extraído lo que extrajo Rentas, pero la remediación busca el lote en la carpeta de Auxilios.
- **Reanudación sin comparar el periodo** (`:1049-1058`): con estado `FAILED`, otro periodo retoma el lote y salta las tablas exitosas del anterior.
- Es el job genérico de las 6 mallas: probar Rentas, Endosos, Auxilios, ARL, RVI y ARP. Revisar en el mismo cambio los JSON de `cfg-datalake-niif-config-s3` y las configuradoras.
- La remediación de la rama `feature/pcr-optimizacion` es la modular (`src/standard_remediation/domain/destination.py:37-38`), con la misma ruta `caso_uso=`.

## Abierto
- RVI 202603 falló en QA el 29 dic 16:00: sin revisar.
- Diseño del arreglo en código: por hacer (ver [[pendientes]]).

Relacionado: [[data-datalake-niif-auxilios-funerarios-glue-job]], [[data-datalake-niif-rmd-ext-estandar-glue-job]], [[auditoria-extraccion-2026-11]].
