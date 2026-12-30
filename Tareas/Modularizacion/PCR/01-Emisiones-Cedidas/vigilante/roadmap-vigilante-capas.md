# Vigilante de Oracle por capas: roadmap de implementación

> Diseño aprobado el 2026-12-29. Aplica a la extracción de Emisiones (`data-datalake-niif-pcr-emisiones-glue-job`) y de Primas Cedidas (`data-datalake-niif-pcr-cedidas-glue-job`), y al código común `niif_glue_common`, que tiene una copia idéntica en esos dos repos y en `data-datalake-niif-cedidas-glue-job`. Rama: `feature/pcr-optimizacion`. Se prueba en QA; DEV sigue con la ejecución de Cedidas en curso.

## 1. Objetivo

Que una lectura de Oracle trabada se detecte con evidencia, se cierre sin dejar sesiones vivas y se vuelva a lanzar, y que un job de Glue nunca quede abierto consumiendo DPU sin hacer nada. Mientras Oracle siga haciendo la tarea, se espera sin tope.

**Fuera de alcance: las cifras.** El fix de cifras ya está entregado y este cambio no lo toca. No se modifican consultas, filtros, columnas, universos, reglas de negocio, ni la validación, remediación, Silver o Gold. Solo cambian la vigilancia de las sesiones de Oracle, el reintento de una tabla y sus claves de configuración. Si un cambio de este roadmap llegara a requerir tocar algo de cifras, se detiene y se consulta.

## 2. Las capas

```
┌─────────────────────────────────────────────────────────────────────┐
│ CAPA 1 · Sonda TCP_KEEPIDLE (por el session-ttl 3600 del firewall)  │
│   Ya existe: 300 s / 60 s / 5 sondas.                               │
├─────────────────────────────────────────────────────────────────────┤
│ CAPA 2 · Vigilante: ¿Oracle sigue haciendo la tarea?                │
│   Contadores por sesión (V$SESSTAT, V$SESSION_LONGOPS) + Spark.     │
│   Si algo sube, sigue esperando. Si nada sube durante               │
│   minutos_sin_avance (por flujo), la lectura está trabada.          │
├─────────────────────────────────────────────────────────────────────┤
│ CAPA 3 · Reintento controlado (intentos_conexion_oracle, def. 3)    │
│   cancelar → pausa 120 s → verificar cierre en V$SESSION           │
│   (Oracle tiene que responder) → relanzar solo esa tabla            │
│   intento 2: ventana +20 %  ·  intento 3: ventana +50 %  ·  WARN    │
├─────────────────────────────────────────────────────────────────────┤
│ CAPA 4 · Timeout de lectura (minutos_sin_datos_oracle)              │
│   Respaldo si la cancelación no llega a Oracle.                     │
├─────────────────────────────────────────────────────────────────────┤
│ CAPA 5 · Tope de Glue por ejecución de fase                         │
│   Timeout en cada StartJobRun, desde lo medido (hoy 48 h por job).  │
└─────────────────────────────────────────────────────────────────────┘
```

**Señales de trabajo en Oracle, por sesión** (cada una se compara contra la revisión anterior de esa misma sesión, nunca contra la suma de todas):

| Contador | Qué prueba |
|---|---|
| `session logical reads` (`V$SESSTAT`) | Oracle lee bloques aunque todavía no mande filas |
| `physical reads` (`V$SESSTAT`) | Lee de disco |
| `bytes sent via SQL*Net to client` (`V$SESSTAT`) | Entrega datos |
| `SOFAR` (`V$SESSION_LONGOPS`) | Avance de la lectura completa de una tabla |
| `ROWS_PROCESSED` (`V$SQL`) | Filas que el cursor ya entregó |

Una sesión nueva (otro `SID`, `SERIAL#`) cuenta como avance. **Sin permiso a `V$SESSTAT`** (la fase 0 no bloquea), el vigilante usa la consulta sin contadores y deja `ADVERTENCIA_VIGILANCIA_SIN_CONTADORES_ORACLE`. En ese modo también cuenta como trabajo una sesión `ACTIVE` que está en CPU (`STATE` distinto de `WAITING`) o esperando I/O (`User I/O`, `System I/O`). Una sesión bloqueada (por ejemplo, `enq: TX - row lock contention`) no cuenta como trabajo.

**Estados:**

| Estado | Cuándo | Acción |
|---|---|---|
| `TRABAJANDO` | Subió algún contador de Oracle o llegaron filas a Spark | Nada |
| `ESPERANDO` | La sesión existe y no sube nada, todavía dentro de la ventana | Reporte |
| `TRABADA` | La sesión existe y no subió nada durante la ventana del intento | Cancela una sola vez por intento y sigue el reintento controlado |
| `SIN_SESION` | La sesión ya se vio y desapareció (por ejemplo, terminó su partición) | Solo informa; no cancela. Así se evita el falso positivo del 23-dic en PRD |
| `SESION_NO_UBICADA` | Nunca se encontró la sesión con su marca | WARN una vez; no cancela |
| `SIN_VIGILANCIA_ORACLE` | La consulta del vigilante falló `intentos_conexion_oracle` veces seguidas o no hay permiso a `V$SESSION` | WARN; solo mira Spark y no cancela. Si Oracle no entrega datos, corta la capa 4 |

**Reintento controlado:**

```
 TRABADA
   ├─ 1. ADVERTENCIA_TABLA_CANCELADA_POR_VIGILANTE (intento, ventana, SID,SERIAL#)
   ├─ 2. ADVERTENCIA_REINTENTO_CONEXION_ORACLE (motivo: cancelación del vigilante)
   ├─ 3. Pausa fija: control_extraccion.segundos_pausa_reintento_oracle
   ├─ 4. Verificar cierre: V$SESSION por la marca de la tabla,
   │     cada segundos_entre_revisiones
   │     ├─ 0 sesiones ─► ADVERTENCIA_CIERRE_SESIONES_ORACLE_VERIFICADO ─► sigue
   │     ├─ siguen vivas al pasar minutos_espera_cierre:
   │     │    ERROR_SESIONES_ORACLE_SIN_CERRAR (SID,SERIAL#); no relanza
   │     ├─ Oracle no responde la consulta: ERROR_ORACLE_SIN_RESPUESTA; no relanza
   │     └─ sin consulta a Oracle: ADVERTENCIA_CIERRE_SESIONES_ORACLE_SIN_VERIFICAR
   └─ 5. Relanza solo esa tabla con un vigilante nuevo y la ventana del intento;
         si termina bien: ADVERTENCIA_CONEXION_ORACLE_RECUPERADA (WARN)
```

El primer intento de cada tabla también verifica que no queden sesiones con su marca de un job anterior. Si la consulta falla en ese momento, no bloquea.

La marca de sesión no cambia: `NIIF` + 12 caracteres de un SHA-256 de la ejecución y la tabla (`session_tag`). Como es la misma en todos los intentos, la verificación de cierre por marca ya impide que el reintento sume sesiones encima de las que siguen vivas.

## 3. Configuración por flujo

En `control_extraccion` de cada fila `EXTRACCION` de `cnf-mallas` (PCR Vida, Generales, Satélites y Primas Cedidas):

| Clave | Uso | Por defecto |
|---|---|---|
| `vigilante_actividad.habilitado` | Prende o apaga | `true` |
| `vigilante_actividad.minutos_sin_avance` | Ventana base sin ninguna señal de trabajo | `59` en el código; en las filas, Emisiones `59` y Cedidas `39` |
| `vigilante_actividad.porcentajes_extra_por_intento` | Aumento de la ventana por intento (redondeo hacia arriba) | `[0, 20, 50]` |
| `segundos_pausa_reintento_oracle` (en `control_extraccion`, junto a `intentos_conexion_oracle`) | Pausa fija antes de relanzar | `120` |
| `vigilante_actividad.minutos_espera_cierre` | Espera máxima a que Oracle cierre las sesiones | `10` |
| `vigilante_actividad.segundos_entre_revisiones` | Cada cuánto revisa | `60` |
| `intentos_conexion_oracle` | Intentos totales por tabla; también, fallas seguidas de la consulta del vigilante antes de pasar a `NO_SE_VE` | `3` |
| `minutos_sin_datos_oracle` | Timeout de lectura (capa 4); debe ser mayor que la ventana del último intento | Sale de la medición |

Ventanas por intento: Emisiones 59, 71 y 89 minutos; Cedidas 39, 47 y 59 minutos. En Emisiones manda el caso más paciente: la mayor ventana, los mayores porcentajes, la mayor espera de cierre y la mayor pausa (`activity_settings.execution_watch`, `oracle_resilience.execution_resilience`).

`revisiones_sin_avance` se reemplaza por `minutos_sin_avance`; si llega, queda sin efecto y el arranque emite `ADVERTENCIA_VIGILANTE_CLAVES_SIN_EFECTO`. Si el vigilante está en `true` y falta una clave, se usa el valor por defecto y el arranque emite `ADVERTENCIA_VIGILANTE_CON_VALORES_POR_DEFECTO` (WARN), con las claves que faltaron y el valor usado. `VIGILANCIA_ACTIVIDAD_INICIADA` deja todos los valores efectivos.

La configuradora no cambia: en Cedidas publica `config` completo y en Emisiones copia `controlExtraccion` completo a `control_extraccion` (`niif_configuration/domain/emissions.py`, `build_extraction_config`).

## 4. Fases

### Fase 0. Solicitudes (sin código)

| # | Qué | Quién | Entregable |
|---|---|---|---|
| 0.1 | `SELECT` sobre `SYS.V_$SESSTAT` y `SYS.V_$STATNAME` para los usuarios de DEV, QA y PRD | Andrés → DBA | `solicitud-dba-vigilante.md` |
| 0.2 | Preguntas: ¿`SQLNET.EXPIRE_TIME` está activo? ¿Cómo y con qué criterio se cierran las sesiones de más de 2 h? | Andrés → DBA | El mismo documento |
| 0.3 | Tope de Glue por fase (capa 5): avisar a DevOps que viene el cambio | Yeferson → Carolina | Fase 5 |

### Fase 1. Medición en Oracle (primero Oracle, antes del código)

No toca el job en ejecución: usa una sesión de Glue aparte, desde el `.sh` de operación.

| # | Qué | Dónde | Resultado esperado |
|---|---|---|---|
| 1.1 | Ampliar `vigilante permiso` del `.sh` para validar `V_$SESSTAT` y `V_$STATNAME` | CloudShell (sesión de Glue) | `CONSULTA_VIGILANTE\|OK` con los contadores nuevos |
| 1.2 | `vigilante medir`: cada 60 s, leer los contadores de las sesiones `NIIF%` del job y guardarlos en un archivo | CloudShell, en DEV durante las fases largas de Cedidas (`04C_PROPERTY`, `06A`, `06B`) | El mayor hueco sin avance de cada contador, por tabla |
| 1.3 | Prueba de cierre: abrir en la sesión de Glue una lectura marcada, cancelarla y medir cuánto tarda en desaparecer de `V$SESSION` | CloudShell (sesión de Glue), DEV | Minutos hasta el cierre, con y sin `oracle.jdbc.ReadTimeout` |
| 1.4 | Confirmar que Spark expone las filas recibidas por etapa mientras la tarea corre | La misma sesión de Glue | Sí o no; si no, la señal de Spark queda en tareas activas |
| 1.5 | Emisiones: sin ejecución en DEV, la ventana inicial sale del dato conocido (lectura de más de 60 min antes de la primera fila) y se mide en QA con 1.2 | CloudShell, QA | Valor medido para la fila de Emisiones |

**Regla para los valores (decisión del 2026-12-29):** la fase 0 no bloquea. `minutos_sin_avance` = el valor medido en ejecuciones pasadas más un 30 % (Emisiones 59, Cedidas 39). La medición con contadores (1.2) sirve después para afinar. `minutos_sin_datos_oracle` (capa 4): Emisiones 120 y Cedidas 90, por encima de la ventana del tercer intento (decisión del usuario, 2026-12-29: encendida para probar en QA).

### Fase 2. Código y pruebas (local)

**Código común (`niif_glue_common`, copia idéntica en los 3 repos):**

| Archivo | Cambio |
|---|---|
| `domain/activity_watch.py` | Estados de la sección 2; avance por sesión (`SID`, `SERIAL#`); ventana en minutos con extra por intento; claves nuevas con su origen (configurada o por defecto); marca `NIIF` + ejecución + tabla |
| `adapters/outbound/oracle_session_probe.py` | Consulta con `V$SESSTAT` (los 3 contadores), `SID`, `SERIAL#`, `SQL_EXEC_START`, `LAST_CALL_ET`; método para contar sesiones abiertas por marca o por ejecución |
| `application/activity_watchdog.py` | Vigilante nuevo por intento; verificación de cierre; comprobación de que Oracle responde; las fallas de la consulta usan `intentos_conexion_oracle` en vez del 3 fijo |
| `application/activity_events.py` | `VIGILANCIA_ACTIVIDAD_INICIADA` con los valores efectivos; `ADVERTENCIA_VIGILANTE_CON_VALORES_POR_DEFECTO`; `ERROR_SESIONES_ORACLE_SIN_CERRAR` |
| `adapters/outbound/spark_jobs.py` | Filas recibidas por etapa (si 1.4 lo confirma) |

**Extracción de Primas Cedidas (`src/ceded_extraction`):**

| Archivo | Cambio |
|---|---|
| `application/extract_phase.py` (`_table`) | El vigilante pasa adentro del reintento: uno nuevo por intento, con la ventana de ese intento. Antes de cada reintento: cancelar, verificar cierre, pausa y comprobar Oracle |
| `application/oracle_retry.py` y `config/settings.py` | La pausa sale de `control_extraccion.segundos_pausa_reintento_oracle`, fija (antes 30 s con aumento lineal) |
| `domain/oracle_resilience.py` | `CONEXION_ORACLE_RECUPERADA` pasa a `ADVERTENCIA_CONEXION_ORACLE_RECUPERADA` (WARN); `minutos_sin_datos_oracle` debe ser mayor que la ventana del último intento |
| `domain/contract.py` | Claves nuevas |

**Extracción de Emisiones (`src/emissions_extraction`):** los mismos cambios en `application/run_phases.py` (`_run_table`), `application/oracle_retry.py`, `config/settings.py` y `domain/oracle_resilience.py`. Las sesiones nuevas se piden al mismo `pool.hold` que ya limita `max_sesiones_oracle`.

**Pruebas:** `tests/common/test_vigilante_escenarios.py` quedó sin `xfail`. Las 2 pruebas que esperaban cancelar por `SIN_SESION` o por Oracle sin respuesta se invirtieron (ahora no cancelan). Además se sumaron:
- reintento con vigilante nuevo y ventana +20 % y +50 %;
- verificación de cierre: sesiones que cierran y sesiones que no cierran (no relanza);
- pausa configurable;
- Oracle que no responde antes de relanzar;
- avance por sesión con varias particiones;
- arranque de más de 60 min sin filas, con lecturas lógicas que suben (no cancela);
- valores por defecto con WARN;
- recuperación en WARN.

La cobertura no baja del 90 % (`tox.ini`), y el código no lleva comentarios.

**Control antes de cada commit:** el diff solo puede tener los archivos de las tablas de esta fase (vigilante, reintento, sonda, contrato de claves y pruebas). Si aparece un archivo de consultas, universos, reglas o capas posteriores, no se hace el commit.

### Fase 3. Configuración (mismo cambio que el código)

| Repo | Archivos |
|---|---|
| `db-datalake-niif-upload-dynamo` | `changes/cedidas/niif-{env}-cnf-mallas_MALLAPRIMAS_CEDIDAS_EXTRACCION.json` y los 3 `changes/emisiones/niif-{env}-cnf-mallas_MALLA<CASO>_EXTRACCION.json` |
| `cfg-datalake-niif-config-s3` | `src/primas-cedidas/config_extraccion_primas_cedidas.json` y los 3 `config_extraccion_<caso>.json` de Emisiones |

Valores de la fase 1. Después se recalculan las huellas de `emisiones-cedidas.sh`.

### Fase 4. Scripts de operación

`emisiones-cedidas.sh` (un solo script para los 3 ambientes):

- `verificar`: huellas de los jobs y de las filas de `cnf-mallas`;
  - `vigilante permiso` con los permisos nuevos;
  - `vigilante medir`;
  - el resumen de `logcedidas` y `logemisiones` cuenta los eventos nuevos y los WARN de reintento.

### Fase 5. IaC (DevOps)

- La Step Function de cada flujo pasa `Timeout` (minutos) en el `StartJobRun` de cada fase, calculado desde los tiempos medidos. Hoy los jobs tienen `timeout = 2880` y ninguna Step Function define `TimeoutSeconds`.
- Se mantiene `max_retries = 0` en Glue y el `Retry` de la Step Function solo para `Glue.ConcurrentRunsExceededException`: el único que reintenta contra Oracle es el job. Así no se suman reintentos de varias capas.

### Fase 6. Prueba en QA

| # | Qué | Cómo se comprueba |
|---|---|---|
| 6.1 | Despliegue del código y carga de `cnf-mallas` (`DOMAIN=cedidas` y `DOMAIN=emisiones`) | `qa verificar`: huellas iguales a lo entregado |
| 6.2 | Permisos | `qa vigilante permiso` |
| 6.3 | Ejecución de Cedidas y de Emisiones por el flujo normal | `VIGILANCIA_ACTIVIDAD_INICIADA` con los valores de la fila, sin `ADVERTENCIA_VIGILANTE_CON_VALORES_POR_DEFECTO`; ninguna cancelación en tablas que avanzan |
| 6.4 | Prueba de falla real: la DBA cierra la sesión de una tabla mediana durante la ejecución (coordinado por Andrés) | `ADVERTENCIA_TABLA_CANCELADA_POR_VIGILANTE` o `ADVERTENCIA_REINTENTO_CONEXION_ORACLE`, cierre verificado, pausa, relanzamiento y `ADVERTENCIA_CONEXION_ORACLE_RECUPERADA`; nunca más sesiones que `max_sesiones_oracle` + 1 |
| 6.5 | Medición de Emisiones (1.5) | Ventana confirmada o ajustada en la fila |
| 6.6 | Las cifras siguen iguales (solo comprobación, sin cambios) | Gold de Cedidas igual a la cifra esperada del fix ya entregado; un reintento sobrescribe la tabla completa, así que no duplica ni pierde filas |

DEV y QA leen la misma base Oracle (ACSSOP): la prueba 6.4 se hace cuando no haya otra ejecución nuestra en curso.

### Fase 7. PRD

Llega con todo validado en QA: código, filas de `cnf-mallas`, `.sh` con huellas y permisos de la DBA para el usuario de PRD. En la sesión de paso a PRD solo se ejecuta lo entregado.

## 5. Orden y dependencias

```
F0 solicitudes ──► F1 medición (requiere permiso 0.1) ──► F3 valores
       │                                                    │
       └──► F2 código y pruebas (no espera a F1) ───────────┤
                                                            ▼
                                   F4 scripts ──► F6 QA ──► F7 PRD
F5 IaC (Carolina) ─────────────────────────────┘
```

El código (F2) avanza mientras llega el permiso; los valores definitivos (F3) esperan la medición. Si el permiso no llega antes de que terminen las fases largas de Cedidas en DEV, la medición 1.2 se hace en la primera ejecución de QA.

## 6. Estado (2026-12-29)

| Fase | Estado | Detalle |
|---|---|---|
| F0 | Por enviar | `solicitud-dba-vigilante.md`; no bloquea |
| F1 | Sin hacer | Los valores salen de lo medido más un 30 %; `vigilante medir` queda para afinar |
| F2 | Hecha | Código y pruebas en los 3 repos. Docker: pcr-cedidas 840 pasan (cobertura 96 %), pcr-emisiones 924 (99 %), cedidas Silver `tests/common` 134 |
| F3 | Hecha | Las 4 filas de `cnf-mallas` y los 4 JSON de S3: `minutos_sin_avance`, `porcentajes_extra_por_intento`, `minutos_espera_cierre` y `segundos_pausa_reintento_oracle`; sin `revisiones_sin_avance`. Vigilante encendido (`habilitado: true`) en los 8 archivos, para probarlo en DEV y QA |
| F4 | Hecha | Un solo script, `emisiones-cedidas.sh`, reemplaza a los tres anteriores (verificar, preparar y operar). `vigilante medir <cedidas|emisiones> [ID]` (solo lectura, los 3 ambientes, ejecución terminada o en curso) lee los eventos del propio job: no abre sesión de Glue ni consulta Oracle. `logcedidas` y `logemisiones` cierran con ese resumen. Huellas nuevas; `vigilante N` con `minutos_sin_avance`; `vigilante permiso` con `V$SESSTAT` y `V$STATNAME` (solo aviso). Probado en local con AWS simulado |
| F5 | Fuera de nuestro alcance por ahora | IaC; en DEV se comprobó que el `Retry` de las Step Functions no relanza un job fallido (`States.TaskFailed`) |
| F6 | Pendiente | Prueba en QA |
| F7 | Pendiente | PRD |

Huellas nuevas: `niif_glue_common` `650c324d15bb830b` en todos los jobs y en la configuradora (la librería común quedó igual en los 6 repos que la copian), `ceded_extraction` `56eb49cb0b692cb6` y `emissions_extraction` `c3024d671e8ad3e3`.
