---
tipo: feature
estado: vigente
actualizado: 2026-12-30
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
- Las filas se suman entre sesiones y se comparan con el máximo: el fin de una partición hace parecer quietas a las demás. **Visto en DEV el 2026-12-29** (ver §Comprobado en DEV).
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
- F4: huellas del verificador (`niif_glue_common` `730acac771fe22d6` desde el 2026-12-30, antes `650c324d15bb830b`, `ceded_extraction` `56eb49cb0b692cb6`, `emissions_extraction` `c3024d671e8ad3e3`, filas EXTRACCION); `vigilante N` escribe `minutos_sin_avance`; `vigilante permiso` prueba `V$SESSTAT` solo como aviso.
- `niif_glue_common` igual en los 5 repos que la traen (`730acac771fe22d6` desde el 2026-12-30), también en `data-datalake-niif-rmd-ext-estandar-glue-job` y en la configuradora, aunque no usen el vigilante (pedido del usuario: librería común).
- Un solo script, `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\emisiones-cedidas.sh`, reemplaza a verificar, preparar y operar; detalle en [[comandos-verificar-reparar-pcr]].

## Comprobado en DEV (2026-12-29, ejecución `PRIMAS-CEDIDAS-202606-20261229222131`, código anterior)
- Regla para todo flujo nuevo: el avance se mide **sesión por sesión**; nunca sumar contadores de varias sesiones. Detalle y tabla en `Tareas\Modularizacion\README.md` §8.7 (Vigilante por capas).
- `03C_DETAIL` (`reinsuranceoperationdetail`, 134 min, 26 reportes): 4 `QUIETA` falsos, todos cuando terminó una partición (tareas activas 7→6, 6→5, 2→1, con la suma de filas bajando) y uno con la única sesión subiendo de 679 M a 703 M por debajo del máximo de 3.088 M. Hueco real menor a 5 min; 0 cancelaciones con ventana de 30.
- El código nuevo no cae: contadores por `SID`/`SERIAL#` (`activity_watch.py`, `TableWatch._oracle_moved`), avance si sube cualquiera (filas, lectura, lecturas lógicas o físicas), sesión nueva cuenta como avance y las tareas terminadas de Spark también (`TableWatch.observe`; subieron 221→222, 222→223, 226→227 en esos reportes).
- Capas: las 3 Step Functions desplegadas en DEV son iguales al repo; las 6 últimas fallas llegaron como `States.TaskFailed`, que no entra en ningún `Retry` (solo errores al lanzar el job) y va al `Catch`. Solo el job reintenta contra Oracle.
- Fases de esa ejecución hasta las 23:19: 01 1 min, 02 83, 03A 36, 03B 79, 03C 134, 04A y 04B 1.
- **Final (`logcedidas` del 2026-12-30):** `FAILED` en `04C_PROPERTY` (run `jr_70ad53c4235f9`, 40.197 s, 803.940 DPU-s), 10:31 hora de Bogotá; `06B` no llegó. El vigilante anterior canceló 3 veces la misma tabla (`reinsuranceoperationproperty`):
  - intento 1: `QUIETA`, revisión 450, minuto 459 (07:00); la etapa de lectura llevaba 26.710 s. **Falso** (132 `ACTIVIDAD_TABLA`, 2026-12-30): a las 06:24 cerró una parte (sesiones 9→8) y la suma de `filas_oracle` bajó de 27.620 M a 24.122 M; desde las 06:34 subió en cada reporte (20.754 M→21.949 M) pero quedó bajo el máximo y salió `QUIETA` hasta cancelar. `avance_lectura_oracle` también subió en cada reporte.
  - Intento 2, también falso: a las 07:35, con las mismas 9 sesiones, `filas_oracle` cayó de 31.232 M a 1.536 M y luego subió unos 350 M cada 5 min hasta las 10:28. `FILAS` sale de `V$SQL.ROWS_PROCESSED` por `SQL_ID` (`oracle_session_probe.py:29-30`): es del cursor, lo comparten las sesiones con el mismo `SQL_ID` (3 `SQL_ID` para 9 sesiones), acumula ejecuciones anteriores (arrancó en 30.252 M en el intento 2) y puede bajar sin que la sesión pare.
  - **Punto débil del código nuevo:** `_oracle_moved` guarda el máximo por sesión (`_highest`, `activity_watch.py:310-311,356-367`); si `FILAS` baja así, esa señal queda ciega hasta superar el máximo viejo. Sin `V_$SESSTAT` solo queda `AVANCE` (`V$SESSION_LONGOPS`). **Corregido (aprobado por el usuario, 2026-12-30):** `_oracle_moved` guarda la última lectura de cada sesión y compara contra ella; una bajada solo reinicia la base. `_highest` se borró. Pruebas en `tests/common/test_vigilante_contadores.py` (16; 6 fallan con la regla anterior). Librería igual en los 5 repos que la traen (Emisiones, Cedidas PCR, Silver de Cedidas, remediación y configuradora), huella `730acac771fe22d6` (35 archivos) en `emisiones-cedidas.sh`, `FECHA_HUELLAS` 2026-12-30. Límite aceptado: `FILAS` es del cursor, así que una sesión trabada que comparte `SQL_ID` con otra que avanza se ve en movimiento; la decisión es por tabla, así que no cambia el resultado.
  - intento 2: pausa de 30 s; `QUIETA` a los 207,8 min (10:28).
  - intento 3: pausa de 60 s; `SIN_SESION` al minuto, revisión 655, minuto 668,3: el contador no se reinició y canceló la lectura de la fase anterior (`leer_fase_anterior`, `EXT-DEP-001`, sin sesión de Oracle abierta todavía).
  - El código nuevo no repite el intento 3: `retrying` crea un `TableWatch` nuevo por intento (`activity_watchdog.py:87-93,104-105`) y solo `TRABADA` cancela; `SIN_SESION` y `SESION_NO_UBICADA` no (`activity_watch.py:328-354`). Pausa de 120 s y verificación de cierre antes de relanzar.
  - El `ConcurrentRunsExceededException` de `02` y `04C` lo cubrió el `Retry` de la Step Function.
- **Retomar Cedidas en DEV (2026-12-30):** el redrive de la hija (15:59 hora de Bogotá) falló en el mismo segundo sin lanzar job: el `Catch` `States.ALL` llevó a `FalloExtraccion` (`Fail`) y el redrive arranca desde ese estado. No sirve para fases capturadas por `Catch`. Se lanzaron a mano las fases que faltan, con los mismos argumentos de la Step Function (solo cambia `--FASE`): `04C_PROPERTY` run `jr_5645d2f529190`, código nuevo (huellas OK, 0 FALLAS en `dev verificar`; S3 con vigilante 39 y capa 4 en 90). Siguen `04D` a `07`, una por vez, y luego `reparar cedidas` desde `crawler-bronze` hasta `crawler-gold`.
- Emisiones queda con 59 (tabla más lenta más 30 %) hasta confirmarlo en QA (decisión del usuario, 2026-12-29).
- IaC (F5): no es tarea nuestra por ahora (usuario, 2026-12-29).
- Capa 4 encendida para QA (usuario, 2026-12-29): `minutos_sin_datos_oracle` Emisiones 120 (3 filas) y Cedidas 90, en `cnf-mallas` y cfg. `Socket read timed out` entra al reintento (`CONNECTION_LOSS_MARKERS`). Emisiones combina los casos con `execution_resilience`: un `0` en cualquiera deja sin límite. Validado con el código: `oracle.jdbc.ReadTimeout` 7200000 y 5400000 ms. Huellas `HUELLAS_CNF` nuevas: PCR Vida `ff38ece60da44a2d`, Generales `168db5f1f1b59097`, Satélites `9fea066fe8dbd95a`, Cedidas `e257dd712ec378c2`.

## Estado
- F0 por enviar. F2, F3 y F4 hechas. F5 fuera de nuestro alcance por ahora. F6 y F7 pendientes; el seguimiento va en [[pendientes]].
- `vigilante medir <cedidas|emisiones> [ID]` (2026-12-29): lee `VIGILANCIA_ACTIVIDAD_INICIADA`, `ACTIVIDAD_TABLA` y los eventos de reintento y cierre en `/aws-glue/jobs/output` por los runs de la ejecución (`--EJECUCION_ID`); da por tabla el mayor tiempo sin avance (`minutos_sin_avance_actual` con el código nuevo; con el anterior, cota desde los reportes) frente a la ventana; `VENTANA|OK` si es como máximo un tercio. Se aparta de la fase 1.2 (sesión de Glue que lee `V$SESSTAT`): usa los reportes del propio job. Probado en local con AWS simulado; falta en CloudShell.
