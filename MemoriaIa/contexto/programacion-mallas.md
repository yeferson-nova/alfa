---
tipo: contexto
estado: vigente
actualizado: 2026-12-03
---
# Programación de mallas: de `prg-programaciones` a la Step Function

> Cómo una malla pasa de "programada" a "corriendo", dónde se decide cada destino y cómo diagnosticarlo en cualquier ambiente. Lo verificado en DEV y PRD el 2026-11-27 (caso [[inprod-emisiones-despliegue-prd-20261126]]).

## Cadena
1. Alguien deja el ítem `PROGRAMACION#<MALLA>` / `METADATA` de `niif-<amb>-prg-programaciones` en `activo = true`, `scheduleEstado = PENDIENTE` y `scheduleExpression = at(...)`, en hora de Bogotá.
2. El stream de la tabla manda el cambio a **cada** lambda conectada. En la IaC solo es `niif-<amb>-manager-configuration` ([[sc-datalake-niif-manager-configuration]]).
3. El manager arma el destino con `CONFIGURADORES_JSON[<MALLA>]`. Crea el schedule con el nombre `scheduleName` del ítem, en el grupo `niif-<amb>-programacion-configuradores`; si ya existe, lo actualiza. Después marca el ítem `PROGRAMADO`.
4. A la hora, el schedule invoca la configuradora con `publicar` y `ejecutar` en `true`, y se borra (`actionAfterCompletion: DELETE`). Tiene 2 reintentos y descarta el evento si falla.
5. La configuradora publica la configuración y arranca `niif-<amb>-<malla>`. La Step Function de Emisiones vuelve a invocar `configuration-general` en su primer estado ([[sc-datalake-niif-configuration-general]]).

## Dónde se decide cada cosa
| Qué | Dónde |
|---|---|
| Lambda destino del schedule | `CONFIGURADORES_JSON`, que sale de `local.configuradores` en `conf_manager/parameters.tf` ([[iac-analytics-datalake-niif-operations-manager]]). Emisiones → `configuration-general` (decisión del usuario, 2026-11-27; la IaC aún dice `configuration-emisiones`, ARQ-68). |
| Permiso del scheduler para invocar | El mismo mapa más `scheduler_lambdas_adicionales` (`conf_manager/data.tf`). |
| Hora, periodo y nombre | El ítem PRG. El nombre no se recalcula: en DEV y PRD trae `202608-20261120-163500` con periodo `202606`. |
| Ambiente en la configuradora | El nombre de la función (`niif-<amb>-configuration-general`). En PRD es `prd` (ARQ-62). |

## Diferencias por ambiente (2026-11-27)
- PRD: solo el manager sobre el stream; existen `configuration-general` y las 6 configuradoras por malla.
- DEV: además, G3 (`programador-configuraciones`, sin IaC) con su propio mapa: queda el destino del último que escribe (ARQ-69). Ver [[inventario-lambdas]].
- QA (salidas del 2026-12-03, `Tareas/Fixs/EjecucuionemisionesQA/`): solo el manager lee el stream. El manager desplegado ya no tiene `EMISIONES` en `CONFIGURADORES_JSON` y desde el 30 nov los horarios llaman a `niif-qa-configuration-general`, que procesa la malla: el código desplegado es distinto al del repo (26 nov).
- **Emisiones no arranca en QA (2026-12-03):** el horario se dispara y la lambda falla con `generales: fases invalidas [4, 5, 6, 7, 8, 9, 10]` (visto del 1 dic 17:36 al 2 dic 16:25, hora de Bogotá). Mismo bloqueo que tuvo DEV: fase 10 en `cnf-mallas`. ARL, ARP, RVI y Auxilios sí arrancan. Arreglo en [[pendientes]].

## Diagnóstico (solo lectura, cualquier ambiente)
- `Tareas\Fixs\emisionesprod27\scripts\diag-despliegue-emisiones.sh <dev|qa|prd> [días]`. Muestra:
  - lambdas y mapas;
  - quién lee el stream;
  - el ítem PRG y los schedules vivos;
  - CloudTrail (`CreateSchedule`, `UpdateSchedule`, `StartExecution` y despliegues);
  - errores de la configuradora;
  - el estado donde falló la Step Function;
  - jobs y métricas del scheduler (`TargetErrorCount`, `InvocationDroppedCount`).
- En CloudTrail, el rol del manager es `programador-config-role` y el de G3 es `programador-configuraciones-role`. Para distinguirlos, mirar `principalId`.
