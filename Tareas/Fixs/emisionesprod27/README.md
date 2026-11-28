# Fix: despliegue de Emisiones en PRD (27 nov 2026)

## Caso
La malla de Emisiones (PCR Vida, Generales y Satélites) falla en PRD después del paso a `main` del 26 de noviembre. En DEV y QA funciona. Todavía no se conoce la causa: falta la evidencia de PRD.

Componentes involucrados:
- Programador de configuradoras: `sc-datalake-niif-manager-configuration`, lambda `niif-<amb>-manager-configuration`. Crea el schedule de EventBridge que invoca la configuradora.
- Configuradora general: `sc-datalake-niif-configuration-general`, lambda `niif-<amb>-configuration-general`, módulo `conf_emisiones.py`.
- Step Function `niif-<amb>-emisiones`: `iac-analytics-datalake-niif-operations-manager`, archivo `stacks/app-integration/step_functions/datafiles/niif-snf-emisiones.json`.
- Jobs de Glue de la malla. Entre ellos, `niif-<amb>-remediacion-estandar`, del repo `data-datalake-niif-rmd-ext-estandar-glue-job`.

## Código revisado (rama `main`, 27 nov)
En los 7 repos de la malla, `quality` y `main` tienen el mismo código. Diferencias frente a la versión anterior:

| Pieza | Cambio |
|---|---|
| Step Function | La validación técnica llama a `niif-<amb>-val-tecnica-emisiones` (antes `val-tecnica`). Silver Generales recibe `--RUTA_CONFIG_SCD`. |
| Programador (IaC) | `CONFIGURADORES_JSON` se arma con el mapa `configuradores`, donde `EMISIONES` apunta a `niif-<amb>-configuration-emisiones`. El rol del scheduler ahora también puede invocar `configuration-general`. |
| `remediacion_estandar.py` | La ruta Silver se arma por caso (`caso_uso=<caso>`) y se acepta el estado `COMPLETE`. |

## Hechos comprobados en DEV (27 nov, 18:18 UTC)
- Hay dos lambdas activas sobre el stream de `prg-programaciones`: `manager-configuration` y `programador-configuraciones`. Cada una tiene su propio mapa de configuradores.
- Las dos intentaron crear el mismo schedule:
  - `manager-configuration` lo creó apuntando a `niif-dev-configuration-emisiones`;
  - `programador-configuraciones` intentó crearlo apuntando a `configuration-general` y recibió `ConflictException`.
- La lambda `niif-dev-configuration-emisiones` **no existe**.

## Puntos por confirmar en PRD (no son causa todavía)
1. **Ambiente `prd`.** `conf_emisiones.py` (líneas 26-35) solo acepta `dev`, `qa` y `prod`, y en PRD la lambda se llama `niif-prd-configuration-general`. Si este es el fallo, el log de la configuradora muestra `Ambiente no soportado en AWS_LAMBDA_FUNCTION_NAME: prd`. Solo afecta a Emisiones; los demás módulos no validan el ambiente.
2. **Destino del schedule.** Hay que ver a qué lambda apunta en PRD y si esa lambda existe.
3. **Job `val-tecnica-emisiones`.** Hay que ver si existe en PRD.
4. **Script de remediación.** Hay que ver si en PRD está la versión de `main`.

## Cómo se diagnostica
Script de solo lectura: `scripts/diag-despliegue-emisiones.sh`. Se corre en CloudShell, `us-east-1`:

```bash
bash diag-despliegue-emisiones.sh prd 7
bash diag-despliegue-emisiones.sh dev 7
```

- El segundo valor son los días hacia atrás que revisa.
- La corrida de `dev` sirve para comparar con PRD.
- Cada corrida deja `diag-despliegue-emisiones-<amb>-<fecha>.txt`, con cuentas y correos enmascarados. Ese archivo se guarda en `salidas/`.

El script revisa:
- las lambdas y sus mapas;
- quién lee el stream;
- la programación de Emisiones y sus schedules;
- CloudTrail: quién programó, quién arrancó y qué se desplegó;
- los errores de la configuradora;
- la Step Function y el estado exacto en que falló;
- los jobs de Glue: si existen, su script y sus últimas corridas;
- las métricas del scheduler.

## Resultado en PRD (salida `salidas/diag-despliegue-emisiones-prd-20261127T194533Z.txt`)

### Línea de tiempo (UTC)
| Hora | Evento |
|---|---|
| 26 nov 21:02 a 21:33 | Se suben los scripts de los jobs de Emisiones y del estándar. |
| 26 nov 21:23 a 21:38 | Despliegue: jobs `extraccion-estandar-emisiones`, `remediacion-estandar` y `val-tecnica-emisiones`; configuración y código del programador; Step Function `niif-prd-emisiones`; código de la configuradora general. |
| 26 nov 21:46 | El programador (`niif-prd-manager-configuration`) crea el schedule `niif-prd-emisiones-202608-20261120-163500` para `at(2026-11-26T22:00:00)` hora de Bogotá, con destino `niif-prd-configuration-emisiones`. |
| 27 nov 03:00 | El schedule se dispara: 1 intento, 1 error del destino y 1 evento descartado (métricas de EventBridge Scheduler). |

### Hechos
- `niif-prd-configuration-emisiones` **no existe**. La lambda que sí existe y sabe configurar Emisiones es `niif-prd-configuration-general`.
- La configuradora general tuvo **0 invocaciones** en 7 días.
- La Step Function `niif-prd-emisiones` **no tiene ninguna ejecución**.
- Los jobs propios de Emisiones no tienen corridas.
- El destino sale de `CONFIGURADORES_JSON` del programador. Ese mapa lo arma la IaC (`conf_manager/parameters.tf`, mapa `configuradores`, `EMISIONES = ...-configuration-emisiones`).
- En PRD solo existe ese programador. En DEV hay además un programador antiguo (`niif-dev-programador-configuraciones`) que lleva `EMISIONES` a `configuration-general`.
- El ítem `PROGRAMACION#EMISIONES` quedó en `scheduleEstado = PROGRAMADO`, con periodo `202606`. Su `scheduleName` trae `202608-20261120-163500`, un nombre que no corresponde al periodo.

### Causa
La corrida programada del 26 nov a las 22:00 (hora de Bogotá) falló en el primer paso: EventBridge Scheduler intentó invocar una lambda que no existe (`niif-prd-configuration-emisiones`) y descartó el evento. No llegó a la configuradora ni a la Step Function.

### Riesgo siguiente (por confirmar en el código desplegado)
Si el destino se corrige a `configuration-general`, el módulo `conf_emisiones.py` (líneas 26-35 de `main`) rechazaría el ambiente `prd`, porque solo acepta `dev`, `qa` y `prod`. En PRD todavía no se ha visto: la lambda nunca se invocó.

## Resultado en DEV (salida `salidas/diag-despliegue-emisiones-dev-20261127T195909Z.txt`)

### Por qué DEV funciona: dos programadores y gana el último que escribe
- En DEV hay dos lambdas sobre el stream de `prg-programaciones`:

  | Lambda | Destino de `EMISIONES` |
  |---|---|
  | `niif-dev-manager-configuration` | `configuration-emisiones` (no existe) |
  | `niif-dev-programador-configuraciones` | `configuration-general` |

- Del 17 al 23 nov solo `programador-configuraciones` creaba los schedules, siempre hacia `configuration-general`.
- El 27 nov, a las 18:18 y a las 19:37, el manager crea el schedule hacia `configuration-emisiones`. Un segundo después, `programador-configuraciones` recibe `ConflictException` y hace `UpdateSchedule` hacia `configuration-general`. Queda el destino correcto, y la configuradora general arranca la Step Function (18:19 y 19:38).
- El 27 nov a las 16:29 fue al revés: `programador-configuraciones` creó y **el manager actualizó al final** hacia `configuration-emisiones`. Las métricas marcan 1 error del destino y 1 evento descartado en esa hora. **Es el mismo fallo de PRD, reproducido en DEV.**
- En PRD solo existe el manager, así que siempre gana el destino errado.

### Otro hallazgo de DEV (no es el fallo de PRD)
- Las ejecuciones de DEV de las 18:19 y las 19:38 fallan en `ExtraccionConsolidada` con `ModuleNotFoundError: No module named 'emissions_extraction'`.
- En DEV el job `extraccion-estandar-emisiones` ya tiene el código modular (script de 125 bytes) y no tiene `--extra-py-files`, así que no encuentra el paquete `modulos.zip`.
- En PRD el script es la versión anterior (30.615 bytes) y no le afecta. Pero antes de llevar el código modular a QA y PRD, la IaC del job debe pasar `--extra-py-files`.

## Arreglo propuesto (pendiente de aprobación)
| # | Qué | Dónde | Quién |
|---|---|---|---|
| 1 | `EMISIONES = "${var.project}-${terraform.workspace}-configuration-general"` en el mapa `configuradores` | `iac-analytics-datalake-niif-operations-manager`, `stacks/serverless/lambdas/conf_manager/parameters.tf` | DevOps (IaC) |
| 2 | Aceptar `prd` como ambiente (hoy `prod`, que además daría nombres de tabla que no existen) | `sc-datalake-niif-configuration-general`, `src/conf_emisiones.py` y `src/lambda_function.py` | Desarrollo |
| 3 | Reprogramar: `scheduleEstado = PENDIENTE`, `scheduleExpression` nueva y `scheduleName` acorde al periodo | DynamoDB `niif-prd-prg-programaciones`, ítem `PROGRAMACION#EMISIONES` | Operación o DevOps |

El paso 3 va después de desplegar 1 y 2.

Decisión (27 nov): `niif-<amb>-configuration-emisiones` no debe existir. La configuradora de Emisiones es `niif-<amb>-configuration-general`.

## Estado
- [x] Código de `main`, `quality` y `develop` revisado.
- [x] Evidencia de DEV del programador.
- [x] Salida del script en PRD: causa identificada.
- [ ] Confirmar el punto del ambiente `prd` en el código desplegado de la configuradora.
- [x] Salida del script en DEV: explica por qué DEV funciona y reproduce el fallo de PRD (27 nov, 16:29).
- [ ] Salida del script en QA, para saber por qué allí funciona. El programador de QA tiene el mismo mapa errado (captura del 27 nov).
- [ ] `--extra-py-files` en el job `extraccion-estandar-emisiones` antes de llevar el código modular a QA y PRD.
- [ ] Aprobación y aplicación del arreglo.
