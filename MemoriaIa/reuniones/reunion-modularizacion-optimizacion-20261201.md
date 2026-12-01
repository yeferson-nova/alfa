---
tipo: tarea
estado: vigente
actualizado: 2026-12-01
---
# Reunión de modularización y optimización (2026-12-01)

> Víctor, Manuel, César y Yeferson. Prioridad siguiente: optimizar Primas Cedidas. Manuel propone un job de extracción por caso y "aplicar lo de Emisiones cambiando solo el JSON". Validado contra código y mediciones: la prioridad y las ~20 h son ciertas; lo del JSON no aplica (problema distinto, cambio de código).

Fuente: transcripción de Teams pegada por el usuario (10:33-10:35), sin guardar en el repo. Contexto técnico para el trabajo en [[optimizacion-pcr-cedidas]].

## Qué se dijo y qué es cierto
| Afirmación | Validación |
|---|---|
| Siguiente prioridad: Primas Cedidas; Yeferson ya empezó | **Sí.** Fase 0 (línea base) y fase 1 (modular, 204 pruebas, 100 % cobertura, 7 commits sin enviar) hechas el 30 nov. Falta decidir base: `quality` o script DEV del 29 nov ([[data-datalake-niif-pcr-cedidas-glue-job]]) |
| "Son 20 horas" | **Sí, algo más:** Step Function `03A`-`07` 21,7 h de reloj; con `01` y `02` a mano, 28,3 h y 561,9 DPU-h. Meta 1,5 h |
| Un job de extracción por caso (Emisiones, Cedidas, luego Reaseguros y Primas PCR), sin integrar todo aún | **Sí, así está:** repos y jobs separados; Cedidas con contrato 3.0, una fase por ejecución (15 fases) y ventanas en la `02` |
| "Lo de Emisiones se aplica igual; solo cambia el JSON de configuración" (Manuel) | **No del todo:** se reutiliza el proceso, la arquitectura y los parámetros de lectura; el cuello de Cedidas es otro y pide cambio de código ([[optimizacion-pcr-cedidas]]) |

## Riesgos que no salieron en la reunión
- `em_*` y `READY` no los produce ningún job de los repos; en DEV los escribió `niif-dev-preparacion-reutilizables-emisiones` (código y repo desconocidos).
- Cedidas sin IaC ni configuración versionada; jobs y 2 Step Functions creados a mano en DEV.
- Versión de la línea base desconocida (script DEV posterior y no ejecutable).

## Pendiente
- Usuario decide si comunica estas aclaraciones al equipo. Relacionado: [[proceso-pcr]], [[reunion-extraccion-victor]].
