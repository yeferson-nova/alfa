---
tipo: feature
estado: vigente
actualizado: 2026-11-30
---
# Proceso PCR: optimización, modularización y observabilidad

> Plan global de PCR (4 mallas en cadena). Objetivos por malla: extracción en 1,5 h como máximo, código modular y limpio, y observabilidad en 3 niveles. Empieza por la malla 1 (Emisiones). Humano: `Tareas\Modularizacion\PCR\README.md`.

## Qué es PCR (Víctor, 25 nov; [[reunion-extraccion-victor]])
- 4 mallas en cadena; cada una extrae, prepara y se certifica antes de la siguiente:
  1. **Emisiones** (primas emitidas; certifica Operaciones). **Existe:** `niif-snf-emisiones`, repo [[data-datalake-niif-pcr-emisiones-glue-job]], casos PCR Vida, Generales y Satélites.
  2. **Primas Cedidas** (certifica Operaciones), `M2`.
  3. **Reaseguros** (certifica el área de Reaseguros), `M3`.
  4. **Primas PCR** (certifica Actuaría), `M4`. Casi no lee Oracle: reutiliza lo de las mallas 1 a 3.
- La malla de 99 tablas para Analítica no es PCR. "PCR Vida" es un caso de la malla 1, no Primas PCR.
- **Alcance:** optimizar lo que existe. Manuel construye la versión base de cada malla; una malla entra al plan cuando está construida.

## Objetivos (decisión del usuario, 2026-11-25)
1. **Extracción en 1,5 h como máximo por malla.** Víctor pide de 2 a 3 h (3 a 4 h aceptable) para Emisiones. Línea base de Emisiones en DEV: 172 a 427 min ([[modularizacion-extraccion]]).
2. **Modular y limpio:** hexagonal, PEP 8, código limpio ([[est-desarrollo-hexagonal]]); la deuda técnica se cierra junto con su configuración ([[preferencias-usuario]]).
3. **Observabilidad en 3 niveles = logs, métricas y trazas** ([[roadmap-observabilidad]]).

## Reglas
- **Decisión del usuario (2026-11-25), ID de punta a punta en PCR:** el ID lo **genera la Step Function** (`$$.Execution.Name`); ese cambio es de la IaC (DevOps). **Nosotros lo recibimos de ahí en adelante** y lo pasamos en cada paso: configuradora, extracción, validación, remediación, Silver, SCD y certificación, hasta **certificar o no certificar y el cierre**. Es el mismo ID en todo el flujo y no se regenera en ningún paso. **Nunca se ejecuta sin ID y el ID nunca hace fallar un paso:** si la Step Function no lo envía o llega inválido, el paso genera uno único y lo propaga (hoy el job corre igual sin trazabilidad).
- Oracle no se toca (sin índices ni DDL; todo lo que sabemos de ella en [[oracle-acsele-pcr]]): se optimiza el lado Glue (pool de peticiones, pausa, concurrencia y recursos). Una sola conexión de servicio.
- Medir antes de cambiar, con corridas existentes. Resultados iguales (diferencia 0). No suponer.

## Carpetas (decisión del usuario, 2026-11-25)
- `Tareas\Modularizacion\PCR\README.md` (global) y una carpeta por malla: `01-emisiones`, `02-primas-cedidas`, `03-reaseguros`, `04-primas-pcr`.
- Dentro de cada malla: `README.md` y `validaciones\scripts\` (scripts y SQL) y `validaciones\salidas\` (resultados, con el nombre del script y la fecha). Las salidas de PCR **sí van en Git**, sin datos personales, IDs de cuenta, IP ni claves.
- ALFAPRD sigue en `Tareas\Modularizacion\Extraccion\` (`alfaprd\validaciones\scripts\`).

## Estado
- Malla 1: línea base medida (tiempo por tabla y uso del clúster) y registrada en [[tiempos-pcr-emisiones]]. Pool de sesiones = 1 hoy, parametrizable; el clúster se queda igual y se usa al máximo. **Código modular listo (2026-11-25):** rama `feature/pcr-emisiones-modular` en `alfa-repos`, 155 pruebas en verde, 98 % de cobertura, mismo comportamiento que QA. Siguen: empaquetado (DevOps), equivalencia en DEV, deuda técnica, observabilidad y optimización. Detalle técnico en [[modularizacion-extraccion]].
- Malla 1: corrida final en DEV de 128,8 min (2:09), cifras iguales ([[tiempos-pcr-emisiones]]).
- **Malla 2 (Primas Cedidas), desde 2026-11-30:** la versión base de Manuel está en `quality` (`9adb82c`). Análisis del código y plan en `Tareas\Modularizacion\PCR\02-primas-cedidas\`; ficha [[data-datalake-niif-pcr-cedidas-glue-job]]. Sigue medir en DEV las corridas existentes. Entrega 2026-12-05. **Objetivo (usuario, 2026-11-30): el mismo de Emisiones**, el estándar de `Tareas\Modularizacion\README.md` (4 objetivos, secciones 1-5 y lista de la sección 6), meta 1,5 h; el plan lo sigue punto por punto.
- Mallas 3 y 4: pendientes (Manuel).
