---
tipo: feature
estado: vigente
actualizado: 2026-12-29
---
# Vigilante de Oracle por capas

> Diseño aprobado el 2026-12-29 para todo job que lea Oracle. Se implementa en `feature/pcr-optimizacion` y se prueba en QA. No toca cifras. Roadmap en `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\vigilante\roadmap-vigilante-capas.md`; guía en `Tareas\Modularizacion\README.md` §8.7.

## Decisiones del usuario (2026-12-29)
- Ventana sin avance **por flujo** (Emisiones y Cedidas tardan distinto; la base Oracle es compartida y la carga varía). Mientras Oracle siga trabajando, se espera sin tope.
- Si la lectura está trabada: cancelar, cerrar conexiones, **verificar en Oracle que cerraron** (sin suponerlo), pausa de unos 2 min y relanzar. Nunca 18 sesiones donde iban 9.
- Intentos: el mismo `intentos_conexion_oracle` (3). Intento 2: ventana +20 %. Intento 3: ventana +50 %.
- Los reintentos son WARN, no INFO.
- Con el vigilante en `true`, si falta una clave se usa el valor por defecto y el log lo dice.
- El corte de 2 h de la DBA no se da por hecho ([[oracle-acsele-pcr]]): el vigilante lo detecta si pasa.
- Las cifras no se tocan: el fix ya se entregó ([[cifras-cedidas-202606]]).

## Hallazgos en el código (2026-12-29)
- La consulta del vigilante falla 3 veces y pasa a solo Spark, que nunca cancela (`activity_watchdog.py:8`, `:116-119`; `activity_watch.py:175-176`).
- Una sesión `ACTIVE` que no está en `Idle` cuenta como trabajo aunque no avance (`activity_watch.py:107`, `:183`).
- Las filas se suman entre sesiones y se comparan con el máximo: el fin de una partición hace parecer quietas a las demás. Comprobado en una prueba; no se ha visto en ninguna ejecución.
- `V$SQL.ROWS_PROCESSED` es el acumulado del cursor.
- El vigilante envuelve al reintento: el intento 2 hereda el contador (`extract_phase.py:100-102`; Emisiones `run_phases.py:63-70`).
- El reintento ya se activa con `cancelled job group` (`oracle_resilience.py:11-23`). Pausa fija de 30 s con aumento lineal (`settings.py:14`). `CONEXION_ORACLE_RECUPERADA` sale como INFO.
- IaC: los jobs de extracción tienen `timeout = 2880` y `max_retries = 0`; ninguna Step Function define `TimeoutSeconds`.
- La configuradora copia `control_extraccion` completo: las claves nuevas no requieren cambiarla.

## Señales de Oracle elegidas
- `V$SESSTAT`: `session logical reads`, `physical reads` y `bytes sent via SQL*Net to client`, sesión por sesión. Una lectura sana puede pasar más de 60 min sin mandar filas ([[inprod-emisiones-firewall-oracle-20261207]]), pero sus lecturas lógicas suben.
- No usar `V$SQL_MONITOR`: exige Tuning Pack.
- Permiso nuevo: `V_$SESSTAT` y `V_$STATNAME`. Solicitud en `vigilante\solicitud-dba-vigilante.md`.

## Cómo quedó implementado (2026-12-29)
- Código y pruebas en commit `9dd6a2c` de `feature/pcr-optimizacion` (3 repos, `niif_glue_common` idéntico). Docker: pcr-cedidas 840 pasan (96 %), pcr-emisiones 924 (99 %), cedidas Silver `tests/common` 134. Sin `xfail`.
- Desviaciones del diseño, decididas al implementar:
  - `SIN_SESION` no cancela: solo informa. Así se evita el falso positivo del 23-dic en PRD.
  - "No se ve" (sin consulta a Oracle) nunca cancela. Se cancela una sola vez por intento.
  - Sin permiso a `V$SESSTAT` cuenta como trabajo una sesión `ACTIVE` en CPU o esperando I/O.
  - Pausa en `control_extraccion.segundos_pausa_reintento_oracle` (120, fija), no dentro de `vigilante_actividad`.
  - La marca de sesión no cambia (`NIIF` + 12 hex): la verificación por marca ya evita duplicar sesiones.
- Orden del reintento: cancela → `ADVERTENCIA_REINTENTO_CONEXION_ORACLE` → pausa → verifica cierre (`before_retry` del `RetryExecutor`) → relanza.
- Valores: lo medido más un 30 %. Emisiones 59 (59/71/89), Cedidas 39 (39/47/59); 59 es el valor por defecto del código.
- F3: las 4 filas de `cnf-mallas` y los 4 JSON de cfg tienen las claves nuevas. `habilitado: true` en las 4 filas y en los 4 JSON de cfg (pedido del usuario, 2026-12-29: encendido para DEV y QA). La configuradora publica desde DynamoDB.
- F4: huellas del verificador (`niif_glue_common` `650c324d15bb830b`, `ceded_extraction` `56eb49cb0b692cb6`, `emissions_extraction` `c3024d671e8ad3e3`, filas EXTRACCION); `vigilante N` escribe `minutos_sin_avance`; `vigilante permiso` prueba `V$SESSTAT` solo como aviso.
- `niif_glue_common` igual en los 6 repos (`650c324d15bb830b`), también en `data-datalake-niif-rmd-ext-estandar-glue-job` y en la configuradora, aunque no usen el vigilante (pedido del usuario: librería común).
- Un solo script, `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\emisiones-cedidas.sh`, reemplaza a verificar, preparar y operar; detalle en [[comandos-verificar-reparar-pcr]].

## Estado
- F0 por enviar. F2 y F3 hechas. F4 hecha salvo `vigilante medir`. F5 a F7 pendientes; el seguimiento va en [[pendientes]].
