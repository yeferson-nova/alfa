---
tipo: referencia
estado: vigente
actualizado: 2026-12-28
---
# Oracle Acsel-e para las mallas PCR

> Todo lo que sabemos de la Oracle de origen (Acsel-e, esquema `ACSELE_ALFA`) que comparten las mallas PCR (Emisiones, Primas Cedidas, Reaseguros, Primas PCR): conexión, reglas de uso, tamaños e índices de las 93 tablas consultadas, cómo se comporta con las consultas del job y qué está pendiente con el DBA. Documento humano completo: `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\optimizaciones-oracle.md`.

## Conexión y reglas de uso
- **Base:** Acsel-e, esquema `ACSELE_ALFA`, servicio `ACSSOP`. Glue Connection `datalake-{env}-acsele-sop-connection` (en la IaC del job: `${prefix}-${env}-acsele-sop-connection`). Credenciales por Secrets Manager (`SECRET_ID` de la conexión; en DEV el secreto `/datalake/dev/acsele-sop` y el usuario de servicio `DATALAKE_ACSELE_SOP`, leído el 2026-12-22; QA sin validar; en PRD la DBA otorgó el 2026-12-23 `SELECT` sobre `V_$SESSION`, `V_$SQL` y `V_$SESSION_LONGOPS` a `DATALAKE_ACSELE_PRD`, sin validar que sea el usuario del secreto). **DEV y QA leen la misma Oracle** ([[inprod-pcr-emisiones-202606]]).
- **Solo lectura.** El usuario de servicio no puede crear tablas, índices ni vistas. Nada de DDL ni cambios en la Oracle: los índices y estadísticas se **recomiendan** al DBA por medio del líder técnico, que los lleva al arquitecto y a la célula dueña; AWR/ASH se piden por el mismo canal ([[reunion-extraccion-victor]], [[proceso-pcr]]).
- **Una sola conexión de servicio** para todas las mallas PCR. Tope de sesiones a la vez fijado por nosotros: `max_sesiones_oracle` = 9 (una tabla partida en 4 usa 4).
- **El job quita todas las indicaciones `/*+ ... */`** antes de enviar la SQL (`strip_oracle_hints` en `read_plan.py`; el job original igual, línea 550 de la referencia). Oracle nunca recibe `parallel(n)`; `oracle_parallel` no tiene efecto. Si Oracle usa paralelo, sale del grado de la tabla (`DBA_TABLES.DEGREE`) o de la base (*por confirmar*).
- **La base cambia sola entre corridas:** tablas vivas (ej. `STPS_RELATIONAGREEMENTPOLICY` +6 filas entre el 26 y el 27 nov) y recargas (*hipótesis*: DEV 4.006.114 operaciones el 19-21 nov contra 3.928.778 el 22). Una diferencia de 0,01 % o menos entre corridas es tabla viva, no error.
- **Velocidad variable:** la misma consulta tarda de 2 a 4 veces más según el día y la franja (`POLICYDCO`: 4,2 / 11,8 / 2,5 min el 24, 27 y 28 nov; `OAVDEUDORES`: 37,4 / 24,2 / 37,2 el 28, 29 y 30 nov). Las mejoras se miden contra tablas sin cambio de la **misma corrida**, nunca entre días.
- **La DBA mata las sesiones de más de 2 horas** (Víctor, 2026-12-14; aplica a todas las Oracle de Alfa, también `ALFAPRD`). Un script clasifica las no prioritarias como "parasitarias" y las baja, más aún cuando arrancan los batch después de las 7 p. m. Glue no se entera y queda colgado. Regla: **ninguna lectura pasa de 1,5 h**; a esa hora se guarda lo recibido y se retoma ([[reunion-arquitectura-oracle-20261214]]). Criterio exacto y forma de matar: *por confirmar* ([[preguntas-abiertas]]).
- **Fuente de PRD: el Data Guard de producción** (contingencia, réplica de Acsel-e), no Golden Gate (se apaga) ni la base principal. Soporte también se basa en Data Guard. Sus índices y particiones pueden diferir: todo lo medido en DEV se revalida con el DDL de PRD y de soporte ([[reunion-arquitectura-oracle-20261214]]).
- **Mismos datos en los 3 ambientes (confirmado por el usuario, 2026-12-28):** las bases Oracle de DEV, QA y PRD tienen hoy la misma data. La conexión de PRD sigue siendo otra (`datalake-prd-acsele-prd-connection`). Una diferencia de cifras entre ambientes no se atribuye a la fuente; no aplica a lotes extraídos antes de esa fecha sin comprobarlo.
- **Particiones:** sabemos cuáles tablas están particionadas (tabla de tamaños), pero no la columna ni el tipo. `ALL_PART_TABLES` con dueño `ACSELE_ALFA` no devolvió filas (2026-12-14, `validaciones\salidas\sql.xlsx`): dueño distinto o sin permiso, *por confirmar*. Las consultas filtran el mes solo en `CONTEXTOPERATION`; las demás tablas particionadas se cruzan por llave, así que probablemente no descartan particiones (*hipótesis* hasta ver `Pstart`/`Pstop` en los planes).
- **DDL de soporte recibido (2026-12-15):** `Docs\05-arquitectura\ddl-db\DDL_ACSELE_ALFA.sql` (2,8 MB). **Es del esquema `ACSELE_ALFA_BI`, no de `ACSELE_ALFA`:** 15 tablas BI, 81 vistas, 1 vista materializada, 7 paquetes, 15 funciones y 1.359 sinónimos hacia `ACSELE_ALFA` (por ejemplo `CONTEXTOPERATION`). **No trae particiones ni índices de las tablas fuente**: para eso falta el DDL de `ACSELE_ALFA` (tablas e índices), además del de PRD. Útil: `FN_VALORES_TRIBUTARIOS(p_simbolo, p_operacion, p_idpoliza)` (`:35876`) calcula el IVA de comisión como `SUM(UAADETAIL.VALUE)` de `OPENITEM` ⋈ `OPENITEMREFERENCE` (`POLICYID`) ⋈ `UAADETAIL` ⋈ `PROPERTY` con `SIMBOLO = 'IvaComision'`, por operación y póliza; la usan `V_PRODUCCION_SATELITE` y `V_PRODUC_CONTROLSATELITES` (`IVA_COMIS_AGE`). Existe el sinónimo `TOAD_PLAN_TABLE` hacia `ACSELE_ALFA`: `EXPLAIN PLAN` podría usarlo (*sin validar*).
- **DDL de `ACSELE_ALFA` recibido (2026-12-17, análisis sin cambios):** `Docs\05-arquitectura\ddl-db\DDL_ACSELE_ALFA 1.sql` (base que leen DEV y QA: los nombres `SYS_C…` coinciden con lo medido en DEV) y `ddl-db\ddl-prd\DDL_ACSELE_ALFA.sql` (PRD), más `DDL_ACSELE_ALFA_BI.sql` de PRD. Viene **sin atributos físicos** (0 `TABLESPACE`): no sirve para saber `DEGREE`; consultarlo nosotros en `ALL_TABLES.DEGREE`.
  - **Las 6 tablas particionadas que usamos son `HASH` de 128 particiones, iguales en las dos bases:** `CONTEXTOPERATION` (`ID`), `THIRDPARTYMOVEMENTPOLICY` (`PK`), `OPENITEM` (`OPENITEMID`), `OPENITEMREFERENCE` (`OPENITEMREFERENCEID`), `PRERISKUNITS` (`PK`), `STPS_RELATIONAGREEMENTPOLICY` (`RSA_POLICYID`). **Ninguna es por fecha:** el filtro del mes (`TIME_STAMP`) nunca descarta particiones; usa los índices `IX_CONTEXTOPERATION_1` / `IX_TIMESTAMP_STATUS`. La idea de "ir por partición del mes" (reunión del 2026-12-14) no aplica.
  - **Índices iguales en las dos bases** para las 95 tablas que usan Emisiones y Cedidas. Solo cambia la forma (en PRD la `PRIMARY KEY` va dentro del `CREATE TABLE`) y PRD tiene de más `IDX_PRETHIRDPARTY_NOMBPREDETERMINADOINPUT` (no la usamos). Lo medido en DEV sirve para PRD en estructura (no en carga).
  - `RISKUNITDCO.DCOID` **sí tiene índice** (`IX_RISKUNITDCO_DCOID`): sale de la solicitud al DBA. Los demás índices pedidos siguen faltando también en PRD.
  - **Cedidas (18 tablas, ninguna particionada):** cada fase filtra por una columna con índice en posición 1 en las dos bases (`IX_RO_CXT01`, `ROGI_IX01`, `ROC_IX1`, `FK_ROD_ROC`, `IDX_ROPP_ID_NAME`, `IX_TPTR_TPT`, `IXD_PRETHIRDPARTY`, `FK_COD_COR`, `IX_COBERTURA_PK`, llaves de `PK`). Su tiempo no viene de índices faltantes; `REINSURANCEOPERATIONCOMPONENT.CONTRACTID` no lo necesita la extracción de Cedidas.
- **Zona horaria:** `TIME_STAMP` es `DATE` y las SQL filtran con fechas en texto: Oracle no convierte zona. Regla para todos los jobs en `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\README.md` §Filtro de fechas ([[reunion-traspaso-emisiones-manuel-20261215]]).
- **Hints:** Víctor propone indicar el índice con hints, pero el job los quita todos (punto de abajo). Usarlos exige cambiar `strip_oracle_hints`, con una lista de hints permitidos por configuración (*propuesta*).

## Qué hace lentas las consultas
- **El contexto de negocio se recalcula en cada consulta.** 116 de las 129 consultas de Emisiones leen `CONTEXTOPERATION` y casi todas repiten el cruce `CONTEXTOPERATION` + `POLICYDCO` + `AGREGATEDPOLICY` + `PREPRODUCT` + `PREPOLICY` + `EVENTDCO` + `RISKUNITDCO`, filtrado por periodo (`TIME_STAMP` del mes), `STATUS = 2` y productos del caso. Resultado siempre igual: ~3,9 M operaciones del periodo. Por eso una tabla de 45 filas tarda 14 min.
- El script original del negocio (`Docs\05-arquitectura\Reuniones\Extraccion\M1_EMISIONES.sql`) lo calcula **una vez** en `acsele_alfa_bi.em_1` (índice en `ctx_id`). El job no puede: usuario de solo lectura. Opciones: tabla/vista materializada del contexto refrescada por un proceso con permisos (decisión del DBA), o el contexto leído una vez en Spark ([[modularizacion-extraccion]]: probado en 31 tablas, mismas filas).
- **Tablas pequeñas con SQL cara:** `STTS_ROLE` 8 filas y 10 `SELECT` anidados; `PREAGREEMENT` 154 filas en ~18 min; `STPS_AGREEMENTSTATICDAT` 45 filas en ~10-14 min. El costo es el contexto, no el volumen: **no se parten** (cada partición repite la SQL entera).
- **Reescrituras sin cambio de cifras** (detalle en `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\analisis-sql-pivote.md`; van a `cnf-mallas`, [[cambios-cnf-mallas]]):
  - `OAVDEUDORES`: su `EXISTS` es la consulta completa de `INSURANCEOBJECTDCO` (pivote idéntico): = filas de `OAVDEUDORES` con `PK` en los `DCOID` ya extraídos. Propuesta `filtro_spark` (plan `plan-sombra-oav.json`).
  - `INSURANCEOBJECTDCO`: lee la tabla dos veces (autocruce con `MIN`); equivale a `MIN(...) OVER (PARTITION BY OPERATIONPK, AGREGATEDPARENTID)` porque `PK_IOD` es único y las columnas son `NOT NULL`.
  - `URVDEUDORES`: `DISTINCT` redundante (`PK` único, el `EXISTS` no duplica).

## Lectura partida: qué funcionó (medido 27-30 nov)
| Tabla | Columna | Rango (min..max) | Efecto con 4 partes |
|---|---|---|---|
| `PREPOLICY` (núcleo) | `PK` | 64595937022..64758441334 | Mejora |
| `INSURANCEOBJECTDCO` | `OPERATIONPK` | 1058383073..1062367824 | Mejora (15,9-19,5 contra 46,6 min) |
| `THIRDPARTYMOVEMENTPOLICY` | `OPERATIONPK` | 1058383073..1062367824 | Mejora (48,4 → 9,5-17,9 min) |
| `URVDEUDORES` | `PK` | 64597840901..64758387847 | Mejora (11,9-13,1 contra 18,1 min) |
| Generales `STPO_POLICYPARTICIPATIONDCO` | `DCOID` | 47371898044..65268227147 | Mejora |
| `EVENTDCO` (núcleo) | `OPERATIONPK` | 1058381071..1062368945 | Neutra (7,9 contra 8,3): no partir |
| `OAVDEUDORES` | `PK` | 64597840905..64758387851 | Sin efecto claro: no partir; va a `filtro_spark` |
| PCR Vida `STPO_POLICYPARTICIPATIONDCO`, `PRETHIRDPARTY` | `OPERATIONPK` / `PK` | 0..70.000 M (config vieja) | Todo cae en una parte: ocupa 4 sesiones para nada. No partir |
| `STPO_INSOBJPARTICIPATION`, `STPO_POLICYPARTICIPATION` | — | llave dispareja (76 % y 50 % en una parte) | Candidatas a `hashexpression` (*hipótesis*) |

Los límites salen de los footers del Bronce (`analizar-rangos-llave.py`); no filtran filas y se desbalancean con el crecimiento: recalcular periódicamente (*propuesta*). Resultado de conjunto: Emisiones de 5:21 a 2:09 ([[tiempos-pcr-emisiones]]).

## Índices que faltan o no lideran (columnas de cruce de Emisiones)
| Tabla | Columna | Índice hoy | Casos |
|---|---|---|---|
| `STPO_POLICYPARTICIPATION` | `ROL_ID`, `THIRDPARTYID` | ninguno | Vida, Generales, Satélites |
| `STPO_INSOBJPARTICIPATION` | `THIRDPARTYID` | solo pos. 2-3 | Vida, Generales, Satélites |
| `STAG_AGREEMENTVERSION` | `DCOID` | solo pos. 2 y 4 | Vida, Generales, Satélites. **No pedir (2026-12-01):** 1.173 filas, se lee completa en milisegundos |
| `PREPRODUCT` | `COMPANIAVALUE` / `COMPANIAINPUT` | pos. 2 / ninguno | Vida y Satélites / Generales. **No pedir (2026-12-01):** 21 filas |
| `STPO_RUPARTICIPATION` | `ROL_ID`, `THIRDPARTYID` | ninguno | Generales |
| `THIRDPARTYROLE` | `IDDCOROLE` | ninguno | Satélites |
| `RISKUNITDCO` | `FINISHDATE` | solo pos. 2 | Vida |
| `RISKUNITDCO` | `DCOID` | **sí tiene** `IX_RISKUNITDCO_DCOID` (DDL 2026-12-17): no pedir | Vida (cruce con `URVDEUDORES.PK`) |
| `REINSURANCEOPERATIONCOMPONENT` | `CONTRACTID` | ninguno | Reaseguro (*por confirmar* qué malla) |
| `RI_REINSURANCEGROUP` | `REKIND_ID` | ninguno | Reaseguro |
| `TDCALIFICACIONRIESGO` | `CODIGOREASEGURADORINPUT` | ninguno | Reaseguro |

Otras observaciones: `PREPOLICY.PK` **no tiene índice único** (las consultas usan `DISTINCT` y ahí sí hace falta); `COBERTURA.PK` tampoco (`IX_COBERTURA_PK` no único). `URVDEUDORES.PK`, `OAVDEUDORES.PK` y todos los `PK` de las tablas `OA*`/`UR*`/`PO*` de producto sí son únicos. `PK_IOD` = (`AGREGATEDOBJECTID`, `OPERATIONPK`) único. Estadísticas de las tablas grandes al día (22-23 nov): no es problema de estadísticas.

## Pendiente con el DBA
Las 7 solicitudes de `optimizaciones-oracle.md` §6 (corregido el 2026-12-17: sin particiones ni `DCOID`, que ya respondió el DDL; se agregó el corte de 2 h). Antes eran: planes reales (SQL Monitor / `DBMS_XPLAN.DISPLAY_CURSOR`) de las tablas lentas; columna de partición de `CONTEXTOPERATION`, `THIRDPARTYMOVEMENTPOLICY`, `OPENITEMREFERENCE`, `STPS_RELATIONAGREEMENTPOLICY` (y `OPENITEM`, `PRERISKUNITS`, también particionadas); índice en `RISKUNITDCO.DCOID`; `DBA_TABLES.DEGREE`; carga de DEV y límites del gestor de recursos; tabla del contexto tipo `em_1`; conteo del superconjunto de `OAVDEUDORES`. Seguimiento en [[pendientes]] y [[preguntas-abiertas]].

## Cuánto del tiempo es Oracle (medido 2026-11-28, `jr_1c20f583…`)
- `medir_lectura` (`extract_table.py` de la rama `feature/pcr-emisiones-tiempos`) separa **lectura** (persistir y contar: consulta en Oracle + traer los datos a Glue) de **escritura** (S3). Solo se ejecutó con ella el 27 y el 28 nov; la salida guardada es la del 28 (referencia en `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\validaciones\salidas\ejecuion-salida.txt`, sección 2d).
- **25 tablas más lentas: 288,4 de 331,0 min-tabla en Oracle = 87 %.** 20 de 25 pasan más del 93 % en Oracle. Ejemplos: `OAVDEUDORES` 37,1/37,4; `PREAGREEMENT` (154 filas) 24,3/24,4; `STPS_AGREEMENTSTATICDAT` (45 filas) 13,9/13,9.
- Satélites `OPENITEMREFERENCE` 54 %, `PROPERTY` y `UAADETAIL` 56 %, PCR Vida `PRETHIRDPARTY` 61 %: el resto *por confirmar* (espera de sesiones o recursos del job).
- Los min-tabla suman más que el job (lectura en paralelo). El 87 % es de esa ejecución, no promedio: la Oracle de DEV varía de 2 a 4 veces entre días.
- Tabla de tiempos por ejecución (24 nov 5:21 línea base → 30 nov 2:09 final, meta 1:30): [[tiempos-pcr-emisiones]] y `optimizaciones-oracle.md`.

## Alcance de las mejoras en Oracle (2026-12-01)
| Mejora | ¿Sirve a todo Acsel-e? |
|---|---|
| Particiones, grado de paralelo, carga de la base | Sí: son de la tabla o de la base |
| Índices | Sirven a quien cruce por esas columnas; se identificaron solo con las consultas de Emisiones (más 3 de reaseguro) |
| Tabla de contexto del periodo | Solo si se define genérica: periodo y estado, **sin productos**; cada malla filtra los suyos |
- Mallas sobre Acsel-e: Emisiones, Primas Cedidas, Reaseguros, Primas PCR. Las de `ALFAPRD` (Rentas, Endosos, ARL, Auxilios, ARP, RVI) leen otra Oracle, no analizada.
- En Cedidas no se ha medido si sus consultas repiten el contexto (*hipótesis* hasta su línea base).
- Riesgo que pesa el DBA: Acsel-e es transaccional; cada índice hace más lenta la escritura del negocio. Se piden con planes reales.

## Quién hace qué
- **Solo el DBA** (por medio de Víctor): tabla de contexto, índices, particiones, paralelo. El usuario de servicio es de solo lectura y la regla del proyecto es no tocar Oracle.
- **Nosotros, sin tocar Oracle:** reescribir `OAVDEUDORES` (`filtro_spark`), `INSURANCEOBJECTDCO` (ventana `MIN OVER`) y `URVDEUDORES` (sin `DISTINCT`); lectura partida y concurrencia ([[cambios-cnf-mallas]]). Cruzar en Spark solo conviene si la consulta liviana no trae cientos de millones de filas.

## Solicitud al DBA, versión para enviar (2026-12-01)
1. **Contexto del periodo una vez:** tabla o vista materializada como `em_1`, refrescada por un proceso con permisos antes de cada extracción; genérica (periodo y estado). A definir dueño y refresco.
2. **Índices:** `STPO_POLICYPARTICIPATION` (`ROL_ID`, `THIRDPARTYID`), `STPO_INSOBJPARTICIPATION.THIRDPARTYID`, `STPO_RUPARTICIPATION` (`ROL_ID`, `THIRDPARTYID`), `THIRDPARTYROLE.IDDCOROLE`, `RISKUNITDCO.FINISHDATE` y los 3 de reaseguro. **Sin** `STAG_AGREEMENTVERSION` ni `PREPRODUCT` (tablas pequeñas). Validar con planes reales.
3. ~~Particiones~~: respondido con el DDL (HASH de 128, ninguna por fecha). No se pide.
4. **Paralelo y carga:** si conviene paralelo de tabla o de sesión (el `DEGREE` lo consultamos nosotros en `ALL_TABLES`); otros procesos y límites en la misma franja.
5. **Planes reales** de `OAVDEUDORES`, `INSURANCEOBJECTDCO`, `URVDEUDORES`, `STPO_POLICYPARTICIPATIONDCO`, `THIRDPARTYMOVEMENTPOLICY`, `PREAGREEMENT` (202606).
- `optimizaciones-oracle.md` §4 corregido el 2026-12-17: sin `STAG_AGREEMENTVERSION`, `PREPRODUCT` ni `RISKUNITDCO.DCOID`.

## `em_1` del script original (`M1_EMISIONES.sql:70-112`)
- Primera tabla de trabajo, en `acsele_alfa_bi`, con índice en `ctx_id`; columnas `ctx_id`, `ctx_time_stamp`, `ctx_status`, `ctx_universo`. Fechas desde `acsele_alfa_bi.cfg_pcr_periodo`. Las demás se cruzan con ella en cadena (`em_2` = `POLICYDCO` × `em_1`, `em_3`, `em_vd_*`, `em_gn_*`, `em_st_*`).
- Dos universos: **`MES`** (estado 2 y fecha en el periodo) y **`VIGENTE`** (operaciones anteriores con estado 2, unidad de riesgo vigente al fin del periodo y acuerdo de pago no mensual).
- **Por validar:** el job solo extrae `MES` en `CONTEXTOPERATION`; no se sabe si quitar `VIGENTE` fue a propósito ([[preguntas-abiertas]]).

## Cómo se obtuvieron los datos
- Consultas de solo lectura sobre `ALL_TAB_COLUMNS`, `ALL_IND_COLUMNS`, `ALL_INDEXES` y `ALL_TABLES` (el usuario de servicio las ve). Resultado y SQL en `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\validaciones\salidas\oracle\consulta1-llaves-indices.xlsx` (hoja `SQL`) y `consulta2-tamanos.xlsx`. Para tablas nuevas, reusar esas SQL agregando filas al `WITH`.
- La columna "Uso" de abajo se calculó con las configuraciones de Emisiones del repo del job (`tests\fixtures\config\`): **E** = la extrae, **C** = solo la cruza en una SQL; **N** núcleo, **V** PCR Vida, **G** Generales, **S** Satélites.
- 15 de las 93 tablas no aparecen en Emisiones (vacío en "Uso"): las de reaseguro (`REINSURANCEOPERATION*`, `RI_*`, `REASEGURADOR`, `TDCALIFICACIONRIESGO`), `EXT_RISKRESERVEALFA`, `PARTICIPACION`, `FINANCIALPLANDCO`, `PERSONAJURIDICA` y `STCA_DOCTYPE` (esta última entra a Generales con la versión `RRC_IVA_V3` de `cnf-mallas`). En qué malla PCR se usan las demás: *por confirmar* (probablemente Primas Cedidas y Reaseguros, [[proceso-pcr]]).

## Tamaños (estadísticas del 22-23 nov 2026, ordenadas por filas)
| Tabla | Filas | Particionada | Columnas | Estadísticas | Uso |
|---|---|---|---|---|---|
| `THIRDPARTYMOVEMENTPOLICY` | 7.547,3 M | **sí** | 19 | 23-11 | E:VGS |
| `REINSURANCEOPERATIONPROPERTY` | 6.195,1 M | no | 4 | 23-11 |  |
| `OPENITEM` | 2.043,3 M | **sí** | 20 | 22-11 | E:S |
| `OPENITEMREFERENCE` | 2.043,3 M | **sí** | 23 | 23-11 | E:S |
| `EVENTDCO` | 1.925,9 M | no | 8 | 22-11 | E:N C:VGS |
| `COVERAGEDCO` | 1.245,3 M | no | 14 | 22-11 | E:S |
| `COBERTURA` | 1.245,2 M | no | 81 | 22-11 | E:S |
| `EXT_RISKRESERVEALFA` | 932,9 M | no | 97 | 22-11 |  |
| `REINSURANCEOPERATIONDETAIL` | 818,8 M | no | 9 | 23-11 |  |
| `PARTICIPACION` | 678,2 M | no | 6 | 23-11 |  |
| `STPO_POLICYPARTICIPATIONDCO` | 663,9 M | no | 15 | 23-11 | E:VGS |
| `REINSURANCEOPERATIONCOMPONENT` | 643,4 M | no | 9 | 23-11 |  |
| `REINSURANCEOPERATIONGROUPINFO` | 441,6 M | no | 8 | 23-11 |  |
| `INSURANCEOBJECTDCO` | 420,6 M | no | 15 | 22-11 | E:VGS |
| `STPO_INSOBJPARTICIPATIONDCO` | 420,2 M | no | 13 | 23-11 | E:VGS |
| `REINSURANCEOPERATION` | 416,7 M | no | 16 | 23-11 |  |
| `OAVDEUDORES` | 406,1 M | no | 51 | 22-11 | E:V |
| `CONTEXTOPERATION` | 331,3 M | **sí** | 18 | 22-11 | E:N C:VGS |
| `PREPOLICY` | 330,7 M | no | 66 | 23-11 | E:N C:VGS |
| `POLICYDCO` | 330,7 M | no | 15 | 23-11 | E:N C:VGS |
| `FINANCIALPLANDCO` | 330,6 M | no | 9 | 22-11 |  |
| `RISKUNITDCO` | 330,5 M | no | 14 | 23-11 | E:N C:VGS |
| `PRERISKUNITS` | 330,5 M | **sí** | 6 | 23-11 | E:G |
| `POVDEUDORES` | 317,0 M | no | 27 | 23-11 | E:G |
| `URVDEUDORES` | 316,6 M | no | 43 | 23-11 | E:VGS |
| `STPO_POLICYPARTICIPATION` | 37,7 M | no | 8 | 23-11 | E:VGS |
| `UAADETAIL` | 20,6 M | no | 5 | 23-11 | E:S |
| `AGREGATEDINSURANCEOBJECT` | 19,6 M | no | 5 | 22-11 | E:VGS |
| `STPO_INSOBJPARTICIPATION` | 19,3 M | no | 8 | 23-11 | E:VGS |
| `AGREGATEDPOLICY` | 19,0 M | no | 9 | 22-11 | E:N C:VGS |
| `STPS_RELATIONAGREEMENTPOLICY` | 18,6 M | **sí** | 2 | 23-11 | E:VGS |
| `AGREGATEDRISKUNIT` | 18,5 M | no | 6 | 22-11 | E:VG |
| `URINCTERRDEUDORES` | 12,4 M | no | 51 | 23-11 | E:G |
| `OAINCTERRDEUDORES` | 12,4 M | no | 41 | 22-11 | E:G |
| `DIRECCION` | 9,0 M | no | 78 | 22-11 | E:GS |
| `STTE_THIRDPARTYADDRESSBOOK` | 9,0 M | no | 7 | 23-11 | E:GS |
| `THIRDPARTYROLE` | 7,9 M | no | 5 | 23-11 | E:S |
| `PRETHIRDPARTY` | 7,3 M | no | 27 | 23-11 | E:VGS |
| `STTE_THIRDPARTY` | 7,3 M | no | 6 | 23-11 | E:GS |
| `PERSONANATURAL` | 7,3 M | no | 49 | 23-11 | E:S |
| `ASEGURADOVIDA` | 7,2 M | no | 29 | 22-11 | E:S |
| `PROPERTY` | 2,8 M | no | 50 | 23-11 | E:S |
| `PARTICIPACIONINTERMEDIARIOS` | 2,7 M | no | 7 | 23-11 | E:S |
| `CANCELARPYS` | 965.020 | no | 13 | 22-11 | E:S |
| `POPRACTISEGURO` | 877.849 | no | 27 | 23-11 | E:S |
| `URPRACTISEGURO` | 875.310 | no | 41 | 23-11 | E:S |
| `OAPRACTISEGURO` | 729.413 | no | 111 | 22-11 | E:S |
| `OASALVAFACTURA` | 287.705 | no | 113 | 22-11 | E:S |
| `URSALVAFACTURA` | 286.480 | no | 41 | 23-11 | E:S |
| `OAFUTUROPROTEGIDO` | 215.507 | no | 127 | 22-11 | E:S |
| `ANULAR` | 183.702 | no | 20 | 22-11 | E:GS |
| `OAEXEQUIASTRADICIONAL` | 66.948 | no | 139 | 22-11 | E:S |
| `UREXEQUIASTRADICIONAL` | 47.641 | no | 23 | 23-11 | E:S |
| `OAVIDAAP` | 40.174 | no | 113 | 22-11 | E:S |
| `POVIDAAP` | 38.969 | no | 19 | 23-11 | E:S |
| `STPO_RUPARTICIPATIONDCO` | 34.241 | no | 13 | 23-11 | E:G |
| `OAMIHOGARSEGURO` | 24.947 | no | 67 | 22-11 | E:G |
| `OAPRACTISEGUROPLUS` | 13.795 | no | 111 | 22-11 | E:S |
| `POMIHOGARSEGURO` | 10.658 | no | 27 | 23-11 | E:G |
| `URMIHOGARSEGURO` | 10.307 | no | 59 | 23-11 | E:G |
| `OAPETLOVER` | 7.939 | no | 139 | 22-11 | E:S |
| `URPETLOVER` | 7.681 | no | 33 | 23-11 | E:S |
| `POPETLOVER` | 7.679 | no | 27 | 23-11 | E:S |
| `STPO_RUPARTICIPATION` | 6.969 | no | 8 | 23-11 | E:G |
| `URPROTECCIONFINANCIERA` | 6.467 | no | 47 | 23-11 | E:G |
| `POPROTECCIONFINANCIERA` | 6.467 | no | 23 | 23-11 | E:G |
| `POMASCOTAS` | 3.605 | no | 21 | 23-11 | E:G |
| `URMASCOTAS` | 3.544 | no | 11 | 23-11 | E:G |
| `OAMASCOTAS` | 3.538 | no | 17 | 22-11 | E:G |
| `RI_PARTICIPATION` | 2.517 | no | 12 | 23-11 |  |
| `CANCELARVIDAAP` | 2.429 | no | 11 | 22-11 | E:S |
| `URPROTECCIONVIDA` | 2.111 | no | 65 | 23-11 | E:S |
| `POPROTECCIONVIDA` | 2.111 | no | 23 | 23-11 | E:S |
| `POPROTECCIONSALUD` | 1.412 | no | 23 | 23-11 | E:S |
| `URPROTECCIONSALUD` | 1.393 | no | 29 | 23-11 | E:S |
| `PREAGREEMENT` | 1.313 | no | 23 | 23-11 | E:VGS |
| `STAG_AGREEMENTVERSION` | 1.173 | no | 11 | 23-11 | E:VGS |
| `EVENTTYPE` | 910 | no | 31 | 22-11 | E:VGS |
| `STCA_DOCTYPE` | 905 | no | 4 | 23-11 |  |
| `PERSONAJURIDICA` | 790 | no | 29 | 23-11 |  |
| `CANCELARHOGAR` | 521 | no | 13 | 22-11 | E:G |
| `STPS_AGREEMENTSTATICDAT` | 387 | no | 5 | 23-11 | E:VGS |
| `RI_REINSURANCECONTRACT` | 149 | no | 25 | 23-11 |  |
| `REASEGURADOR` | 50 | no | 21 | 23-11 |  |
| `RI_REINSURANCEGROUP` | 45 | no | 6 | 23-11 |  |
| `TDCALIFICACIONRIESGO` | 37 | no | 17 | 23-11 |  |
| `PREPRODUCT` | 21 | no | 42 | 23-11 | E:VGS |
| `PRODUCT` | 21 | no | 14 | 23-11 | E:N C:VGS |
| `STTS_ROLE` | 21 | no | 2 | 23-11 | E:VGS |
| `STRI_REINSURANCEKIND` | 17 | no | 3 | 23-11 | E:S |
| `PODECENAL` | 2 | no | 29 | 23-11 | E:G |
| `POACCPERSONALES` | 1 | no | 25 | 23-11 | E:S |
| `URDECENAL` | 0 | no | 19 | 23-11 | E:G |

## Índices de las columnas de llave y cruce
`pos=n` = posición de la columna en el índice (solo la posición 1 sirve para buscar por esa columna sola); **único** = índice único; *nulos* = la columna admite `NULL`.

| Tabla | Columna | Tipo | Índices |
|---|---|---|---|
| `AGREGATEDINSURANCEOBJECT` | `AGREGATEDINSURANCEOBJECTID` | NUMBER | PK_AIO pos=1 **único** |
| `AGREGATEDPOLICY` | `AGREGATEDPOLICYID` | NUMBER | IDX_POLI_OPENI_OPERA pos=1; IX_AGREGATEDPOLICY pos=1; IX_AGREGATEDPOLICY_2 pos=1; PK_APO pos=1 **único** |
| 〃 | `PRODUCTID` | NUMBER | IX_AGREGATEDPOLICY_1 pos=1; IDX_POLI_OPENI_OPERA pos=2; IX_AGREGATEDPOLICY pos=2 |
| `AGREGATEDRISKUNIT` | `AGREGATEDPOLICYID` | NUMBER | IX_AGREGATEDRISKUNIT pos=1 |
| 〃 | `AGREGATEDRISKUNITID` | NUMBER | PK_ARU pos=1 **único** |
| 〃 | `OPERATIONPK` | NUMBER, *nulos* | FK_ARU_COR pos=1 |
| `ANULAR` | `PK` | NUMBER | SYS_C0033403 pos=1 **único** |
| `ASEGURADOVIDA` | `PK` | NUMBER | SYS_C0034082 pos=1 **único** |
| `CANCELARHOGAR` | `PK` | NUMBER | SYS_C0038440 pos=1 **único** |
| `CANCELARPYS` | `PK` | NUMBER | SYS_C0036723 pos=1 **único** |
| `CANCELARVIDAAP` | `PK` | NUMBER | SYS_C0036817 pos=1 **único** |
| `COBERTURA` | `PK` | NUMBER | IX_COBERTURA_PK pos=1 |
| `CONTEXTOPERATION` | `ID` | NUMBER | IX_CTXOPER_IDST pos=1; IX_CTXOPER_ID_ENDDATE pos=1; PK_COR pos=1 **único**; IDX_CXT_ITEM_ID_STATUS pos=2; IDX_CXT_STATUS_ID pos=2; IX_CTXOPER_IMIDST_ED pos=2 |
| 〃 | `TIME_STAMP` | DATE | IX_CONTEXTOPERATION_1 pos=1; IX_TIMESTAMP_STATUS pos=1; IX_ITEM_STS_TIMESTAMP pos=3 |
| `COVERAGEDCO` | `DCOID` | NUMBER | IX_COVERAGEDCO_DCOID pos=1; IX_COVDCO_OPK_DCOID pos=2; IX_COVDCO_OPK_DCOID_AGPPID pos=2 |
| 〃 | `OPERATIONPK` | NUMBER | FK_COD_COR pos=1; IX_COVDCO_OPK_DCOID pos=1; IX_COVDCO_OPK_DCOID_AGPPID pos=1; IX_COD_COR_PARENT pos=2; PK_COD pos=2 **único** |
| `DIRECCION` | `PK` | NUMBER | SYS_C0033244 pos=1 **único** |
| `EVENTDCO` | `EVENTTYPEID` | NUMBER | IDX_EVEN_IDDCO pos=1; PK_EVENTDCO pos=1 **único**; UNI_EVENTDCO pos=1 **único**; IX_OPK_EVTID pos=2 |
| 〃 | `IDDCOEVENT` | NUMBER | IDX_IDDCOEVENT pos=1; IDX_EVEN_IDDCO pos=2; IDX_OPERATION_IDDCOE pos=2; PK_EVENTDCO pos=3 **único**; UNI_EVENTDCO pos=4 **único** |
| 〃 | `OPERATIONPK` | NUMBER | IDX_OPERATION_IDDCOE pos=1; IX_OPK_EVTID pos=1; IX_EVENTDCO pos=2; PK_EVENTDCO pos=2 **único**; UNI_EVENTDCO pos=2 **único** |
| `EVENTTYPE` | `EVENTTYPEID` | NUMBER | PK_ETT pos=1 **único** |
| `EXT_RISKRESERVEALFA` | `COURTMONTH` | NUMBER | IXD_REASEG pos=1; IDX_RRC_CY_CM_CC_I pos=2 |
| 〃 | `COURTYEAR` | NUMBER | IDX_RRC_CY_CM_CC_I pos=1; IXD_REASEG pos=2 |
| `FINANCIALPLANDCO` | `AGREGATEDPARENTID` | NUMBER | IX_INSURAN_AGREGATEDPA pos=1; IX_PARENT_OPK pos=2 |
| 〃 | `OPERATIONPK` | NUMBER | IX_PARENT_OPK pos=1; PK_FPD pos=2 **único** |
| `INSURANCEOBJECTDCO` | `AGREGATEDOBJECTID` | NUMBER | IX_INSURANCEOBJECTDCO pos=1; PK_IOD pos=1 **único**; IDX_OPERATION_AGRE_PLAIN pos=2 |
| 〃 | `AGREGATEDPARENTID` | NUMBER | IX_INSURANCEOBJECTDCO_PARENT pos=1 |
| 〃 | `DCOID` | NUMBER | IX_INSURANCEOBJECTDCO_2 pos=1 |
| 〃 | `OPERATIONPK` | NUMBER | FK_IOD_COR pos=1; IDX_OPERATION_AGRE_PLAIN pos=1; PK_IOD pos=2 **único** |
| `OAEXEQUIASTRADICIONAL` | `PK` | NUMBER | SYS_C00252020 pos=1 **único** |
| `OAFUTUROPROTEGIDO` | `PK` | NUMBER | SYS_C0036792 pos=1 **único** |
| `OAINCTERRDEUDORES` | `PK` | NUMBER | SYS_C0034469 pos=1 **único** |
| `OAMASCOTAS` | `PK` | NUMBER | SYS_C0039451 pos=1 **único** |
| `OAMIHOGARSEGURO` | `PK` | NUMBER | SYS_C0038451 pos=1 **único** |
| `OAPETLOVER` | `PK` | NUMBER | SYS_C00213124 pos=1 **único** |
| `OAPRACTISEGURO` | `PK` | NUMBER | SYS_C0036700 pos=1 **único** |
| `OAPRACTISEGUROPLUS` | `PK` | NUMBER | SYS_C0036703 pos=1 **único** |
| `OASALVAFACTURA` | `PK` | NUMBER | SYS_C0036971 pos=1 **único** |
| `OAVDEUDORES` | `PK` | NUMBER | SYS_C0033747 pos=1 **único** |
| `OAVIDAAP` | `PK` | NUMBER | SYS_C0036828 pos=1 **único** |
| `OPENITEM` | `DTY_ID` | NUMBER | IDX_DTY_STATUS_OPENDATE pos=1; IDX_OI_DTY_OPENITEM_OPPK pos=1; IX_OPENITEM_01 pos=1; IX_OPENITEM_2 pos=1; IDX_OI_ROL_DTY_DUE_OP pos=2; IX_OPENITEM_02 pos=2; IDX_OI_OPPK_STATUS_DTY_DUE pos=3; IX_OPENITEM_3 pos=6 |
| 〃 | `OPENITEMID` | NUMBER | IX_OPENITEM_3 pos=1; PK_OPM pos=1 **único**; IDX_OI_DTY_OPENITEM_OPPK pos=2; IX_OPENITEM_02 pos=6; IX_OPENITEM_01 pos=8 |
| 〃 | `OPERATIONPK` | NUMBER, *nulos* | FK_OPM_COR pos=1; IDX_OI_OPPK_STATUS_DTY_DUE pos=1; IX_OPENITEM_3 pos=2; IDX_OI_DTY_OPENITEM_OPPK pos=3; IDX_OI_ROL_DTY_DUE_OP pos=4; IX_OPENITEM_01 pos=7 |
| `OPENITEMREFERENCE` | `OPENITEMID` | NUMBER | INDX_COMPONENT pos=1; IX_OPENITEMREFERENCE_02 pos=1 |
| 〃 | `POLICYID` | NUMBER, *nulos* | FK_OPR_APO pos=1 |
| `PARTICIPACION` | `PK` | NUMBER | PK_PARTICIPACION pos=1 **único** |
| `PARTICIPACIONINTERMEDIARIOS` | `PK` | NUMBER | SYS_C0034488 pos=1 **único** |
| `PERSONAJURIDICA` | `PK` | NUMBER | SYS_C0034226 pos=1 **único** |
| `PERSONANATURAL` | `STATIC` | NUMBER, *nulos* | IXD_PERSONANATURAL pos=1 |
| `POACCPERSONALES` | `PK` | NUMBER | SYS_C0034492 pos=1 **único** |
| `PODECENAL` | `STATIC` | NUMBER, *nulos* | IXD_PODECENAL pos=1 |
| `POLICYDCO` | `AGREGATEDOBJECTID` | NUMBER | IDX_AGRE_STA_DCOID pos=1; IDX_POLICYDCO_IDSTOP pos=1; PK_POD pos=1 **único** |
| 〃 | `OPERATIONPK` | NUMBER | IX_PODCO_OPK_DCOID pos=1; PK_POD pos=2 **único**; IDX_POLICYDCO_IDSTOP pos=3 |
| `POMASCOTAS` | `STATIC` | NUMBER, *nulos* | IXD_POMASCOTAS pos=1 |
| `POMIHOGARSEGURO` | `PK` | NUMBER | SYS_C0038437 pos=1 **único** |
| `POPETLOVER` | `PK` | NUMBER | SYS_C00213116 pos=1 **único** |
| `POPRACTISEGURO` | `STATIC` | NUMBER, *nulos* | IXD_POPRACTISEGURO pos=1 |
| `POPROTECCIONFINANCIERA` | `PK` | NUMBER | SYS_C00236917 pos=1 **único** |
| `POPROTECCIONSALUD` | `PK` | NUMBER | SYS_C00236935 pos=1 **único** |
| `POPROTECCIONVIDA` | `PK` | NUMBER | SYS_C00261791 pos=1 **único** |
| `POVDEUDORES` | `STATIC` | NUMBER, *nulos* | IXD_POVDEUDORES pos=1 |
| `POVIDAAP` | `PK` | NUMBER | SYS_C0036814 pos=1 **único** |
| `PREAGREEMENT` | `PK` | NUMBER | SYS_C0033177 pos=1 **único** |
| `PREPOLICY` | `PK` | NUMBER | IDX_PK_FECHA pos=1; IX_PREPOL_PK pos=1 |
| `PREPRODUCT` | `COMPANIAINPUT` | VARCHAR2, *nulos* | **ninguno** |
| 〃 | `COMPANIAVALUE` | VARCHAR2, *nulos* | IDX_PREPRODUCT_STATIC_COMPANIAVALUE pos=2 |
| 〃 | `PK` | NUMBER | SYS_C0033069 pos=1 **único** |
| 〃 | `STATIC` | NUMBER, *nulos* | IDX_PREPRODUCT_STATIC_COMPANIAVALUE pos=1; IXD_PREPRODUCT pos=1 |
| `PRERISKUNITS` | `PK` | NUMBER | SYS_C0080032 pos=1 **único** |
| `PRETHIRDPARTY` | `PK` | NUMBER | IX_PRETH_PKST pos=1; PK_PRETHIRDPARTY pos=1 **único**; IX_PRETHIRDPARTY_02 pos=3 |
| 〃 | `STATIC` | NUMBER, *nulos* | IXD_PRETHIRDPARTY pos=1; IX_PRETH_PKST pos=2 |
| `PRODUCT` | `DESCRIPTION` | VARCHAR2 | IX_PRODUCT_DESC pos=1 |
| 〃 | `PRODUCTID` | NUMBER | PK_PRO pos=1 **único** |
| `PROPERTY` | `PROPERTYID` | NUMBER | PK_PRT pos=1 **único**; PROPERTY_INDEX_1 pos=1 **único**; IDX_ETIQUE_PROPERTY pos=2; IDX_PRO_SIMPRO pos=2; IX_PROPERTY_01 pos=3 |
| `REASEGURADOR` | `PK` | NUMBER | SYS_C0034191 pos=1 **único** |
| `REINSURANCEOPERATION` | `AGREGATEDPOLICYID` | NUMBER | IX_REINSURANCEOPERATION_1 pos=1 |
| 〃 | `COR_ID` | NUMBER, *nulos* | IX_RO_CXT01 pos=1 |
| `REINSURANCEOPERATIONCOMPONENT` | `CONTRACTID` | NUMBER | **ninguno** |
| 〃 | `REINSURANCEGROUPINFOID` | NUMBER, *nulos* | ROC_IX1 pos=1 |
| `REINSURANCEOPERATIONDETAIL` | `REINOPERCOMPONENTID` | NUMBER, *nulos* | FK_ROD_ROC pos=1 |
| `REINSURANCEOPERATIONGROUPINFO` | `OPERATIONID` | NUMBER, *nulos* | ROGI_IX01 pos=1 |
| 〃 | `REINSURANCEGROUPINFOID` | NUMBER | PK_ROI pos=1 **único** |
| `REINSURANCEOPERATIONPROPERTY` | `ROD_ID` | NUMBER | IDX_ROPP_ID_NAME pos=1 |
| `RI_PARTICIPATION` | `PARTICIPATIONID` | NUMBER | PK_PAR pos=1 **único** |
| `RI_REINSURANCECONTRACT` | `RCID` | NUMBER | PK_RIC pos=1 **único**; IX_REINCONTRACT_SEARCH01 pos=2 |
| `RI_REINSURANCEGROUP` | `REINSURANCEGROUPID` | NUMBER | PK_RIG pos=1 **único** |
| 〃 | `REKIND_ID` | NUMBER, *nulos* | **ninguno** |
| `RISKUNITDCO` | `AGREGATEDPARENTID` | NUMBER | IDX_RUDCO_AGRPAR_OPPK_INIDATE pos=1; RUDCO_IX01 pos=1 |
| 〃 | `FINISHDATE` | DATE, *nulos* | IDX_RUDCO_02 pos=2 |
| 〃 | `INITIALDATE` | DATE | IDX_RUDCO_02 pos=1; IDX_RUDCO_AGRPAR_OPPK_INIDATE pos=3 |
| 〃 | `OPERATIONPK` | NUMBER | FK_RUD_COR pos=1; IX_OPERAT_AGREGA pos=1; IDX_RUDCO_AGRPAR_OPPK_INIDATE pos=2; PK_RUD pos=2 **único**; RUDCO_IX01 pos=2 |
| `STAG_AGREEMENTVERSION` | `AST_FECFIN` | DATE, *nulos* | IDX_AGRV_AST_FECHAINI_FECHAFIN_DCOID pos=3 |
| 〃 | `AST_FECINI` | DATE, *nulos* | IDX_AGRV_AST_FECHAINI_FECHAFIN_DCOID pos=2 |
| 〃 | `AST_ID` | NUMBER | FK_STPS_AST pos=1; IDX_AGRV_AST_FECHAINI_FECHAFIN_DCOID pos=1; IDX_AST_DCODID pos=1 |
| 〃 | `DCOID` | NUMBER, *nulos* | IDX_AST_DCODID pos=2; IDX_AGRV_AST_FECHAINI_FECHAFIN_DCOID pos=4 |
| `STCA_DOCTYPE` | `DTY_DESCRIPTION` | VARCHAR2 | AK_DTY pos=1 **único** |
| 〃 | `DTY_ID` | NUMBER | IX_STCA_DOCTYPE pos=1; PK_DTY pos=1 **único** |
| `STPO_INSOBJPARTICIPATION` | `AGREGATEDOBJECTID` | NUMBER | IX_IPA_AGRL pos=1; IX_IPA_OID_PID pos=1; PK_IPA pos=1 **único** |
| 〃 | `AGREGATEDPARENTID` | NUMBER | IDX_AGREGAT_DESCRIP pos=1; IX_IPA_PID pos=1; IX_IPA_OID_PID pos=2 |
| 〃 | `ROL_ID` | NUMBER, *nulos* | IDX_ROL_THIRDPA pos=1; IX_IPA_AGRL pos=2 |
| 〃 | `THIRDPARTYID` | NUMBER, *nulos* | IDX_ROL_THIRDPA pos=2; IDX_AGREGAT_DESCRIP pos=3 |
| `STPO_INSOBJPARTICIPATIONDCO` | `AGREGATEDOBJECTID` | NUMBER | IDX_AGR_TIMES_STATUS pos=1; PK_IPADCO pos=1 **único** |
| 〃 | `OPERATIONPK` | NUMBER | IX_IPADCO_OPKST pos=1; PK_IPADCO pos=2 **único** |
| `STPO_POLICYPARTICIPATION` | `AGREGATEDOBJECTID` | NUMBER | IX_PPA_OID_PID pos=1; PK_PPA pos=1 **único** |
| 〃 | `AGREGATEDPARENTID` | NUMBER | IX_PPA_PID pos=1; IX_PPA_OID_PID pos=2 |
| 〃 | `ROL_ID` | NUMBER, *nulos* | **ninguno** |
| 〃 | `THIRDPARTYID` | NUMBER, *nulos* | **ninguno** |
| `STPO_POLICYPARTICIPATIONDCO` | `AGREGATEDOBJECTID` | NUMBER | IDX_PO_AGR_TIMES_STATUS pos=1; IX_PPADCO_AOI pos=1; PK_PPADCO pos=1 **único** |
| 〃 | `DCOID` | NUMBER, *nulos* | IX_PPADCO_DCO pos=1 |
| 〃 | `OPERATIONPK` | NUMBER | IX_PPADCO_OPK pos=1; PK_PPADCO pos=2 **único** |
| `STPO_RUPARTICIPATION` | `AGREGATEDOBJECTID` | NUMBER | IX_RPA_OID_PID pos=1; PK_RPA pos=1 **único** |
| 〃 | `AGREGATEDPARENTID` | NUMBER | IX_RPA_PID pos=1; IX_RPA_OID_PID pos=2 |
| 〃 | `ROL_ID` | NUMBER, *nulos* | **ninguno** |
| 〃 | `THIRDPARTYID` | NUMBER, *nulos* | **ninguno** |
| `STPO_RUPARTICIPATIONDCO` | `AGREGATEDOBJECTID` | NUMBER | IDX_RU_AGR_TIMES_STATUS pos=1; PK_RPADCO pos=1 **único** |
| 〃 | `OPERATIONPK` | NUMBER | IX_RPADCO_OPK pos=1; PK_RPADCO pos=2 **único** |
| `STPS_AGREEMENTSTATICDAT` | `AST_ID` | NUMBER | IDX_AST_NUMEROACU pos=1; PK_AST pos=1 **único** |
| `STPS_RELATIONAGREEMENTPOLICY` | `RSA_AST_ID` | NUMBER | PK_RSA pos=1 **único**; IDX_RAP_POLICY_AST pos=2 |
| 〃 | `RSA_POLICYID` | NUMBER | FK_RSA_POLICYID pos=1; IDX_RAP_POLICY_AST pos=1; PK_RSA pos=2 **único** |
| `STRI_REINSURANCEKIND` | `REKIND_ID` | NUMBER | PK_STRI_REINSURANCEKIND pos=1 **único** |
| `STTE_THIRDPARTY` | `IDDCO` | NUMBER | IX_TPT_IDDCO pos=1 |
| 〃 | `TPT_ID` | NUMBER | PK_TPT pos=1 **único** |
| `STTE_THIRDPARTYADDRESSBOOK` | `IDDCO` | NUMBER | IX_TAB_IDDCO pos=1 |
| 〃 | `TPT_ID` | NUMBER | FK_TAB_TPT pos=1 |
| `STTS_ROLE` | `ROL_DESCRIPTION` | VARCHAR2 | AK_ROL pos=1 **único** |
| 〃 | `ROL_ID` | NUMBER | PK_ROL pos=1 **único** |
| `TDCALIFICACIONRIESGO` | `CODIGOREASEGURADORINPUT` | VARCHAR2, *nulos* | **ninguno** |
| `THIRDPARTYMOVEMENTPOLICY` | `OPERATIONPK` | NUMBER | IX_THIRDPARTYMOVEMENTPOLICY_2 pos=1; IX_TMP_OPK_PK pos=1; IX_THIRDPARTYMOVEMENTPOLICY_1 pos=2 |
| `THIRDPARTYROLE` | `IDDCOROLE` | NUMBER | **ninguno** |
| 〃 | `THIRDPARTYID` | NUMBER | IX_TPTR_TPT pos=1; PK_TPR pos=1 **único** |
| `UAADETAIL` | `OPENITEMID` | NUMBER | IX_UAADETAIL pos=1 |
| 〃 | `PROPERTY` | VARCHAR2 | IDX_PROPERTY pos=1 |
| `URDECENAL` | `PK` | NUMBER | SYS_C0039547 pos=1 **único** |
| `UREXEQUIASTRADICIONAL` | `PK` | NUMBER | SYS_C00252015 pos=1 **único** |
| `URINCTERRDEUDORES` | `PK` | NUMBER | SYS_C0034467 pos=1 **único** |
| `URMASCOTAS` | `PK` | NUMBER | SYS_C0039446 pos=1 **único** |
| `URMIHOGARSEGURO` | `PK` | NUMBER | SYS_C0038446 pos=1 **único** |
| `URPETLOVER` | `PK` | NUMBER | SYS_C00213119 pos=1 **único** |
| `URPRACTISEGURO` | `PK` | NUMBER | SYS_C0036720 pos=1 **único** |
| `URPROTECCIONFINANCIERA` | `PK` | NUMBER | SYS_C00236922 pos=1 **único** |
| `URPROTECCIONSALUD` | `PK` | NUMBER | SYS_C00236938 pos=1 **único** |
| `URPROTECCIONVIDA` | `PK` | NUMBER | SYS_C00261794 pos=1 **único** |
| `URSALVAFACTURA` | `PK` | NUMBER | SYS_C0036966 pos=1 **único** |
| `URVDEUDORES` | `PK` | NUMBER | SYS_C0033619 pos=1 **único** |
