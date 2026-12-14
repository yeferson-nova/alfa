---
tipo: inprod
estado: vigente
actualizado: 2026-12-14
---
# Emisiones: el firewall corta en silencio la conexión a Oracle (2026-12-07)
> Causa comprobada de los jobs de Emisiones pegados: el FortiGate entre AWS y Acsel-e borra la conexión TCP a los 3600 s sin tráfico y no manda reset. Lo arregla mandar tráfico antes de 60 min.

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
| Nosotros | `oracle.net.TCP_KEEPIDLE`/`TCP_KEEPINTERVAL`/`TCP_KEEPCOUNT` en el driver | Sin probar; prueba lista: `Tareas\Modularizacion\PCR\01-emisiones\validaciones\scripts\prueba-keepidle-dev.sh`. `keepAlive=true` solo no sirve: Linux manda la primera sonda a las 2 h. Depende de Java 8 (Glue 4.0) o Java 17 (Glue 5.0) |

- **Prueba `prueba-keepidle-dev.sh abrir 4.0` (2026-12-14 18:49 UTC):** Glue 4.0 trae Java 1.8.0_472 con `jdk.net.ExtendedSocketOptions.TCP_KEEPIDLE` y driver Oracle 21.6.0.0.0 (AWS documenta 21.7) con las 3 propiedades. No hace falta subir a Glue 5.0 para tenerlas. Falta ver el temporizador de la sonda (la primera versión del script no ubicó los sockets) y la prueba de 70 min.
- **Objetivo del usuario (2026-12-14):** no cortar a los 60 min. El job manda la sonda y mantiene la sesión abierta mientras Oracle la mantenga; solo falla si la conexión se cae de verdad. Propuesta: `TCP_KEEPIDLE` 300 / `TCP_KEEPINTERVAL` 60 / `TCP_KEEPCOUNT` 5 (conexión muerta detectada en unos 10 min) y `minutos_sin_datos_oracle = 0` (sin límite; hoy el código exige mínimo 1, `oracle_resilience.py:61-73`). Cambio de código, `cnf-mallas` y configuradora solo después de la prueba.
- `minutos_sin_datos_oracle` (`ReadTimeout`) no distingue Oracle lenta de conexión muerta: con la conexión ya protegida debe quedar por encima de la consulta más larga (propuesta 180), solo como red de seguridad.
- Ejecución `jr_86740d50973644e02fea215c903e1c63bd94861a21c26bb6dfd1b9846aa35c27` (2026-12-11, detenida a las 25 h 55 min): ver [[pendientes]] §Emisiones: conexión perdida con Oracle.

## Relacionadas
[[data-datalake-niif-pcr-emisiones-glue-job]] · [[modularizacion-extraccion]] · [[inprod-pcr-emisiones-202606]]
