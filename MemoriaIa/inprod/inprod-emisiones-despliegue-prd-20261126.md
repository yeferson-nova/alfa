---
tipo: inprod
estado: vigente
actualizado: 2026-12-17
---
# Incidente: Emisiones no arrancó en PRD tras el despliegue del 26 nov 2026

> La corrida programada de Emisiones del 26 nov a las 22:00 (Bogotá) falló en PRD en el primer paso: el schedule apuntaba a `niif-prd-configuration-emisiones`, que no existe. La configuradora y la Step Function nunca corrieron. Detrás queda un riesgo: `conf_emisiones.py` no acepta el ambiente `prd` (ARQ-62). DEV y QA funcionan.

Tarea humana y evidencia: `Tareas\Fixs\emisionesprod27\` (`README.md`, `scripts\diag-despliegue-emisiones.sh`, `salidas\`). Relacionado: [[sc-datalake-niif-manager-configuration]], [[sc-datalake-niif-configuration-general]], [[iac-analytics-datalake-niif-operations-manager]], [[auditoria-extraccion-2026-11]] (ARQ-62).

## Evidencia PRD (script v2026-11-27.1, ventana 20 a 27 nov)
- **Despliegue** (26 nov, 21:23 a 21:38 UTC, rol SSO ADM): jobs `extraccion-estandar-emisiones`, `remediacion-estandar` y `val-tecnica-emisiones`; configuración y código del programador; Step Function; código de `configuration-general`.
- **Schedule** (21:46:54 UTC): lo crea `niif-prd-manager-configuration` (rol `programador-config-role`). Nombre `niif-prd-emisiones-202608-20261120-163500`, expresión `at(2026-11-26T22:00:00)` Bogotá, destino `niif-prd-configuration-emisiones`.
- **Disparo** (27 nov, ~03:00 UTC): métricas del scheduler con `InvocationAttemptCount`, `TargetErrorCount` e `InvocationDroppedCount` en 1 cada una.
- `niif-prd-configuration-emisiones` **no existe**. `configuration-general` tuvo 0 invocaciones en 7 días; la Step Function `niif-prd-emisiones`, 0 ejecuciones; los jobs de Emisiones, 0 corridas.
- En PRD no existe `programador-configuraciones`: el stream de `prg-programaciones` solo lo lee el manager.
- PRG `PROGRAMACION#EMISIONES`: `PROGRAMADO`, periodo `202606`; el `scheduleName` trae `202608-20261120-163500`, un nombre que no corresponde al periodo.
- La Step Function desplegada coincide con `main`: `val-tecnica-emisiones` y `--RUTA_CONFIG_SCD` en Silver Generales.

## Causa
- El mapa `configuradores` de la IaC (`conf_manager/parameters.tf:11`, `EMISIONES = ...-configuration-emisiones`) se convierte en `CONFIGURADORES_JSON` del manager (`jsonencode`, rama `main` del 26 nov). El manager arma el destino con ese mapa (`scheduler_configurators.py:30`, `:99-128`).

- **Cómo entró (historial de la IaC `conf_manager/parameters.tf`):**
  - Hasta el 12 nov el mapa tenía las 6 mallas por lambda, sin `EMISIONES`, y se pasaba como `CONFIGURADORES_JSON`.
  - El 20 nov (`quality`) se agregó `EMISIONES = ...-configuration-emisiones` siguiendo el patrón `configuration-<malla>`, y `CONFIGURADORES_JSON` se cambió por `CONFIGURADOR_GENERAL` + `CODIGOS_MALLA`. Con eso el mapa solo alimentaba la política del rol del scheduler.
  - El 26 nov (`main`) volvió `CONFIGURADORES_JSON = jsonencode(local.configuradores)` y se mantuvieron las otras dos. Desde ahí la línea errada pasó a ser el destino real.
  - El código del manager solo lee `CONFIGURADORES_JSON`: `CONFIGURADOR_GENERAL` y `CODIGOS_MALLA` no tienen efecto.

- **QA (captura de consola, 27 nov 14:53 COT):** `niif-qa-manager-configuration` tiene el mismo mapa: `"EMISIONES":"niif-qa-configuration-emisiones"`. Que QA funcione no viene del programador: falta ver por qué camino corrió.

## Por qué DEV funciona (salida DEV `…dev-20261127T195909Z`; QA, por confirmar)
- En DEV, dos lambdas leen el stream:
  - `manager-configuration` lleva `EMISIONES` a `configuration-emisiones`;
  - `programador-configuraciones` (G3, sin IaC conocida) la lleva a `configuration-general`.
- **Gana el último que escribe:**
  - Del 17 al 23 nov solo creaba schedules el programador viejo, hacia `general`.
  - El 27 nov a las 18:18 y 19:37, el manager creó y el viejo hizo `Conflict` → `UpdateSchedule` hacia `general`. La configuradora general arrancó la Step Function (18:19 y 19:38).
  - El 27 nov a las 16:29, el viejo creó y el manager actualizó al final → 1 `TargetError` y 1 evento descartado. **Mismo fallo de PRD, reproducido en DEV.**
- En PRD solo existe el manager: siempre queda el destino errado.
- **Otro hallazgo, no es la causa de PRD:** las ejecuciones de DEV de 18:19 y 19:38 fallan en `ExtraccionConsolidada` con `ModuleNotFoundError: emissions_extraction`. El job de DEV ya tiene el código modular (script de 125 bytes) sin `--extra-py-files`. PRD sigue con el monolito (30.615 bytes). Antes de llevar el código modular a QA/PRD, la IaC del job debe pasar `--extra-py-files` ([[modularizacion-extraccion]]).

## Riesgo siguiente: ARQ-62
- `conf_emisiones.py:26-35` (`main`) valida al importarse que el ambiente esté en `{"dev", "qa", "prod"}`. En PRD es `prd` y lanzaría `ValueError` antes de configurar nada.
- `_AMBIENTES_VALIDOS` de `lambda_function.py:21` no se usa: `resolver_contexto_aws` no se llama. Solo afecta a Emisiones.
- No se ha visto en PRD porque la lambda nunca se invocó. *Por confirmar* en el zip desplegado.

## Arreglo propuesto (pendiente de aprobación del usuario)
1. **IaC:** `EMISIONES` apunta a `configuration-general` en `local.configuradores`. **Confirmado por el usuario (2026-11-27): `configuration-emisiones` no debe existir; la configuradora de Emisiones es `configuration-general`.** Cambia `CONFIGURADORES_JSON` y la política del rol del scheduler.
2. **Código:** aceptar `prd` (no `prod`) en `conf_emisiones.py` y en `lambda_function.py`.
3. **Datos:** reprogramar PRG con `PENDIENTE`, expresión nueva y `scheduleName` acorde al periodo, después de desplegar 1 y 2.
- *Propuesta:* una prueba que valide que cada destino de `CONFIGURADORES_JSON` exista en la IaC.
- Brechas: **ARQ-68** (mapa hacia una lambda inexistente, sin control) y **ARQ-69** (DEV no homologado, con dos programadores), en [[auditoria-extraccion-2026-11]].

## Estado (2026-11-27)
- La consola de PRD (10:39 COT) confirma que solo existen `configuration-general` y las 6 configuradoras por malla; no hay `configuration-emisiones`.
- Respuesta al correo del cambio 9557121: `Tareas\Fixs\emisionesprod27\correo-respuesta.md` (versión corta, primera persona).
- Pendiente:
  - DevOps corrige la línea 11 de la IaC;
  - revisar en la consola de PRD si `conf_emisiones.py:35` dice `prod` (ARQ-62);
  - con la orden del usuario, preparar ese ajuste de código con su configuración;
  - reprogramar PRG en PRD;
  - correr el script en QA;
  - retirar G3 de DEV.

## Lecciones
- "En DEV funciona" no basta: comparar el inventario de recursos por ambiente antes de un paso a PRD. DEV tiene lambdas fuera de la IaC que corrigen fallas en silencio.
- Buscar primero lo que solo existe en PRD: el nombre del ambiente (`prd` y no `prod`) y los recursos que faltan.
- Los mapas de la IaC que apuntan a recursos por nombre necesitan un control que verifique que el recurso existe.
- La rama local `main` del repo de IaC estaba en el 26 oct: antes de buscar en VS Code, hacer `git pull` o usar `git grep` sobre `origin/*`.

## Inventario de PRD del 2026-12-16 (revisado el 2026-12-17)
Archivo: `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\validaciones\salidas\inventario_emisiones_prd_mR7EdA (1) 1.txt` (solo lectura, 22:40 UTC, sin advertencias ni errores).
- Step Function `niif-prd-emisiones`: huella igual a la IaC de `quality` `faa015d` (2026-12-16); sin ejecuciones recientes; logs OFF. Silver Generales con `--RUTA_CONFIG_SCD`, sin `--RUTA_CONFIG_SILVER`; la configuradora recibe solo `codigoMalla`.
- Scripts en un solo archivo, iguales por SHA-256 a `quality`: extracción `c94c381` (2026-12-10), validación `fbfeded`, remediación `864f311`, SCD `144171f`, Silver Generales y Satélites `935f83b`, Silver Vida `3d5f623`, certificación `c2246bc`. Ningún job tiene `--extra-py-files`: el código modular no está en PRD.
- `niif-prd-configuration-general` actualizada el 2026-12-15 (versión sin validar; no se sabe si ya acepta `prd` ni si lee `idEjecucion`).
- Con la Step Function de `feature/stepfunctions-emisiones-cedidas` (`723c46e` + `853ba96`) cada tarea lleva lo que exigen los scripts de PRD y los modulares (`revisar_args.py`). Sin validar: el destino del scheduler en PRD (IaC corregida en `faa015d`) y la versión de la configuradora.
