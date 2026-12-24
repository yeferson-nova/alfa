---
tipo: inprod
estado: vigente
actualizado: 2026-12-14
---
# Emisiones: el firewall corta en silencio la conexión a Oracle (2026-12-07)
> Causa comprobada de los jobs de Emisiones pegados: el FortiGate entre AWS y Acsel-e borra la conexión TCP a los 3600 s sin tráfico y no manda reset. Lo arregla mandar tráfico antes de 60 min; la sonda `TCP_KEEPIDLE` del driver lo logra en Glue 4.0 (probado 2026-12-14).

## Síntoma
- Jobs de extracción de Emisiones (QA y DEV) quedan esperando horas sin fallar. La consulta pesada (por ejemplo `INSURANCEOBJECTDCO`) tarda más de 60 min en Oracle antes de mandar la primera fila.

## Evidencia (prueba en sesión de Glue en DEV, 2026-12-07, 12:06 a 13:17 hora Colombia)
- Dos conexiones desde la misma máquina a `acssop` (puerto 5523): una **quieta** y otra **con latido** (`SELECT 1` cada 5 min). A los 70 min: quieta `CORTADA: Socket read timed out`; con latido `VIVA a los 70 min`.
- FortiGate `FG1K5D3I148013` (equipo de firewall: Gyvany y Weimar): la quieta con `Firewall Action = timeout` a los 60 min 7 s; la del latido con `accept` cada 5 min. El job real de esa mañana también salió `timeout`.
- El equipo de firewall confirmó **`session-ttl` 3600** en la regla. El corte es sin reset: ni el job ni Oracle se enteran; Oracle deja la sesión huérfana.
- Flow Logs: tras el corte salen paquetes hacia Oracle y no vuelve ninguno. En Oracle la sesión quieta seguía `INACTIVE` (114,9 min sin llamadas): el `SELECT 1` nunca llegó.

## Soluciones (cualquiera evita el corte)
| Quién | Qué | Estado |
|---|---|---|
| DBA | `SQLNET.EXPIRE_TIME` (5 o 10 min): Oracle manda la sonda | La DBA dijo que aplicó 10; **la prueba del 2026-12-09 no dejó resultado guardado**: sin validar |
| Firewall | Subir `session-ttl` de la regla | **Descartado (dato del usuario, 2026-12-14): el firewall dejó 3600** |
| Nosotros | `oracle.net.TCP_KEEPIDLE`/`TCP_KEEPINTERVAL`/`TCP_KEEPCOUNT` en el driver | **Probado en DEV con Glue 4.0 (2026-12-14): funciona.** Script: `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\validaciones\scripts\prueba-keepidle-dev.sh`. `keepAlive=true` solo no sirve: Linux manda la primera sonda a las 2 h |

- **Prueba `prueba-keepidle-dev.sh abrir 4.0` (2026-12-14 18:49 UTC):** Glue 4.0 trae Java 1.8.0_472 con `jdk.net.ExtendedSocketOptions.TCP_KEEPIDLE` y driver Oracle 21.6.0.0.0 (AWS documenta 21.7) con las 3 propiedades. No hace falta subir a Glue 5.0 para tenerlas. **`reabrir` (18:52 UTC):** temporizador del sistema por conexión: `SIN_KEEPALIVE` ninguno; `SOLO_KEEPALIVE` keepalive a 7196 s (2 h, lo que tiene hoy el job: no alcanza); `KEEPIDLE_300` keepalive a 297 s. **El driver aplica `TCP_KEEPIDLE` en Glue 4.0.** Destino real `10.61.57.244:5523` (la prueba del 7 dic salió a `.247`).
- **Resultado a los 70 min (`resultado`, 2026-12-14 hacia las 20:03 UTC):** `SIN_KEEPALIVE` y `SOLO_KEEPALIVE` `CORTADA: Socket read timed out`; `KEEPIDLE_300` `VIVA a los 70 min`. En los minutos 10, 30 y 62 el temporizador de `KEEPIDLE_300` siguió por debajo de 300 s (2, 47 y 0 s: la sonda se renueva); el de `SOLO_KEEPALIVE` bajaba hacia las 2 h (6598, 5398, 3478 s). Que `SIN_KEEPALIVE` se cortara indica que el `EXPIRE_TIME` de la DBA no protege esta conexión (hecho de esta prueba; no se consultó el valor en Oracle).
- **Objetivo del usuario (2026-12-14):** no cortar a los 60 min. El job manda la sonda y mantiene la sesión abierta mientras Oracle la mantenga; solo falla si la conexión se cae de verdad. Propuesta: `TCP_KEEPIDLE` 300 / `TCP_KEEPINTERVAL` 60 / `TCP_KEEPCOUNT` 5 (conexión muerta detectada en unos 10 min) y `minutos_sin_datos_oracle = 0` (sin límite; hoy el código exige mínimo 1, `oracle_resilience.py:61-73`). **Implementado (2026-12-14, rama `feature/pcr-emisiones-optimizacion`, commit `6171181`):** claves `segundos_inactividad_sonda_oracle` (300), `segundos_entre_sondas_oracle` (60), `sondas_sin_respuesta_oracle` (5) y `minutos_sin_datos_oracle` con 0 por defecto (no envía `ReadTimeout`). 737 pruebas en Docker, 99 %. Falta: `cnf-mallas`, la configuradora y la extracción completa en DEV. Guía para otros jobs: `Tareas\Modularizacion\README.md` §8.7.
- **Límite que la sonda no cubre (Víctor, 2026-12-14):** la DBA mata las sesiones de más de 2 h con un script, en todas las Oracle de Alfa. La sonda resuelve el corte del firewall a los 60 min, no este. Ninguna lectura debe pasar de 1,5 h: entregas parciales en [[pendientes]] §Oracle: sesiones de más de 2 horas; reunión en [[reunion-arquitectura-oracle-20261214]].
- `minutos_sin_datos_oracle` (`ReadTimeout`) no distingue Oracle lenta de conexión muerta: con la conexión ya protegida debe quedar por encima de la consulta más larga (propuesta 180), solo como red de seguridad.
- Ejecución `jr_86740d50973644e02fea215c903e1c63bd94861a21c26bb6dfd1b9846aa35c27` (2026-12-11, detenida a las 25 h 55 min): ver [[pendientes]] §Emisiones: conexión perdida con Oracle.

## Relacionadas
[[data-datalake-niif-pcr-emisiones-glue-job]] · [[modularizacion-extraccion]] · [[inprod-pcr-emisiones-202606]]
