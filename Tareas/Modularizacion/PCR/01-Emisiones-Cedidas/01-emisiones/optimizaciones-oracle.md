# Optimizaciones en Oracle para la extracción de Emisiones

> Qué conviene optimizar en Oracle (Acsele, esquema `ACSELE_ALFA`) para bajar el tiempo de la extracción de Emisiones (PCR Vida, Generales y Satélites). Cada punto trae su evidencia. Lo que no se pudo comprobar desde AWS está marcado como **por confirmar** y va en la lista de solicitudes al DBA del final.

Fecha: 30 nov 2026. Periodo analizado: 202606. Ambiente: DEV. Actualizado el 17 dic 2026 con el DDL de `ACSELE_ALFA` de soporte y de producción (secciones 2, 4, 5 y 6).

**Regla nueva de la base (reunión de arquitectura del 14 dic 2026):** un script de la DBA mata las sesiones de Oracle de más de 2 horas, y Glue no se entera del corte. Ninguna consulta de la extracción puede pasar de 1,5 horas. El diseño para cumplirlo está en `diseno-entregas-parciales.md`.

## Por qué el foco es Oracle

- El job de extracción (`niif-<amb>-extraccion-estandar-emisiones`) lanza 129 consultas por ejecución, una por tabla.
- En la ejecución del 28 nov, con medición de lectura y escritura, las 102 tablas medidas sumaron **459 min esperando a Oracle y 7,7 min escribiendo en S3**. Casi todo el tiempo es Oracle resolviendo las consultas.
- El clúster de Glue pasa la mayor parte del tiempo esperando. Ya se paralelizó todo lo posible del lado de AWS: casos en paralelo, tablas en paralelo y lectura partida por rangos.

### Comparativo de tiempos de las ejecuciones

Todas en DEV, periodo 202606, mismo clúster (G.2X x 10). Las horas van en formato h:mm.

| Fecha | Versión del job | Cómo corre | Minutos | Horas | DPU-h | Contra la línea base | Cifras |
|---|---|---|---|---|---|---|---|
| 18 nov | Anterior a la de QA (por confirmar) | En serie | 427 | 7:07 | 142,3 | +33 % | Falló |
| 19 nov | Original (QA) | En serie | 282 | 4:42 | 94,0 | −12 % | — |
| 20 nov | Original (QA) | En serie | 308 | 5:08 | 102,8 | −4 % | — |
| **24 nov** | **Original (QA)** | **En serie (línea base)** | **321** | **5:21** | **107,1** | — | — |
| 26 nov | Modular, sin cambios de tiempo | En serie | 311 | 5:11 | 103,7 | −3 % | — |
| 27 nov | Modular | Casos y fases en paralelo | 199,8 | 3:20 | 66,6 | −38 % | Iguales (1) |
| **28 nov** | **Modular** | **Paralelo + 7 tablas partidas en 4** | **115,6** | **1:56** | **38,5** | **−64 %** | **Iguales** |
| 29 nov | Modular | Paralelo + 3 tablas partidas en 4 | 140,4 | 2:20 | 46,8 | −56 % | Iguales |
| **30 nov (final)** | **Modular** | **Paralelo + 5 tablas partidas en 4** | **128,8** | **2:09** | **42,9** | **−60 %** | **Iguales** |
| Meta | — | — | 90 | 1:30 | — | −72 % | — |

En qué minuto (y hora) terminó cada caso, contado desde el arranque del job. Hasta el 24 nov los casos corrían uno detrás de otro; desde el 27 nov corren a la vez.

| Caso | 24 nov | 27 nov | 28 nov | 29 nov | 30 nov (final) |
|---|---|---|---|---|---|
| Núcleo común | 30 (0:30) | 49,5 (0:50) | 43,5 (0:44) | 17,5 (0:18) | 21,4 (0:21) |
| Generales | 186 (3:06) | 86,2 (1:26) | 71,4 (1:11) | 57,9 (0:58) | 61,8 (1:02) |
| Satélites | 321 (5:21) | 92,4 (1:32) | 103,0 (1:43) | 71,7 (1:12) | 79,2 (1:19) |
| **PCR Vida (marca el total)** | 119,5 (1:59) | 199,2 (3:19) | **115,0 (1:55)** | 139,7 (2:20) | **128,0 (2:08)** |
| **Total** | **321 (5:21)** | **199,8 (3:20)** | **115,6 (1:56)** | **140,4 (2:20)** | **128,8 (2:09)** |

Lo que muestra el comparativo:
- **El mejor tiempo es 1:56**, el 28 nov: 64 % menos que la línea base y 64 % menos de DPU-h.
- **La ejecución final (30 nov) tardó 2:09**, 60 % menos que la línea base y 60 % menos de DPU-h, con las mismas tablas y filas en los 3 casos. Usa la configuración que queda: 5 tablas partidas en 4.
- **Desde el 27 nov el total lo marca PCR Vida.** Generales y Satélites terminan antes y desde el 29 nov quedan por debajo de la meta (1:02 y 1:19 el 30 nov).
- **Para llegar a 1:30 hay que bajar el tiempo de las consultas de PCR Vida en Oracle** (puntos 1 a 3).

(1) En PCR Vida, `STPS_RELATIONAGREEMENTPOLICY` trajo 6 filas más, porque la tabla crece sola en Oracle entre ejecuciones; el resto, igual.

Con el mismo código, la línea base del 19 al 24 nov varió entre 282 y 321 min. La velocidad de Oracle en DEV cambia entre días (punto 5). En las ejecuciones del 27 al 30 nov, la comparación tabla por tabla contra la ejecución anterior dio las mismas tablas y filas.

**Condiciones del lado del job** (comprobadas en su código):
- **Solo lectura:** el usuario de servicio solo puede leer; el job no crea tablas ni índices.
- **Sin indicaciones:** antes de enviar cada consulta, el job borra todas las indicaciones `/*+ ... */`. El job original hace lo mismo, así que Oracle nunca recibe `parallel(3)` ni ninguna otra.
- **Sesiones:** como máximo 9 sesiones a la vez. Una tabla partida en 4 usa 4 de ellas.

## 1. Las tablas que marcan el tiempo

Minutos que tardó cada tabla en las ejecuciones del 24, 28, 29 y 30 nov (de 2026-11). Filas en Oracle según las estadísticas del 22 y 23 nov.

| Tabla | Caso | Filas en Oracle | Filas que se extraen | 24 / 28 / 29 / 30 nov (min) | Qué la hace lenta |
|---|---|---|---|---|---|
| `OAVDEUDORES` | PCR Vida | 406 M | 3,7 M | 21 / 37,4 / 24,2 / 37,2 | Su consulta repite completa la de `INSURANCEOBJECTDCO` (punto 3.1) |
| `INSURANCEOBJECTDCO` | PCR Vida | 421 M | 3,7 M | 22 / 15,9 / 46,6 / 19,5 | Lee la tabla dos veces: un autocruce con `MIN` (punto 3.2) |
| `URVDEUDORES` | PCR Vida | 317 M | 3,7 M | 13,3 / 11,9 / 18,1 / 13,1 | Contexto completo en un `EXISTS`, más un `DISTINCT` que no hace falta (punto 3.3) |
| `STPO_POLICYPARTICIPATIONDCO` | PCR Vida | 664 M | 7,3 M | 14 / 17,2 / 20,8 / 20,1 | Contexto completo en un `EXISTS` |
| `THIRDPARTYMOVEMENTPOLICY` | PCR Vida | 7.547 M (particionada) | 36,7 M | 18 / 9,5 / 17,9 / 13,8 | Volumen; mejora al leerla partida |
| `PREAGREEMENT` | Satélites | 1.313 | 154 | 19 / 24,4 / 17,9 / 17,8 | Tabla mínima: el costo es el contexto que se recalcula |
| `STPS_AGREEMENTSTATICDAT` | Generales | 387 | 45 | — / 13,9 / 14,4 / 9,7 | Igual |
| `OPENITEMREFERENCE` | Satélites | 2.043 M (particionada) | 83 mil | — / 32,3 / 15,3 / 17,4 | Contexto más una tabla enorme |
| `PROPERTY` y `UAADETAIL` | Satélites | 2,8 M y 20,6 M | 212 mil | — / 23,4 y 23,4 / 10,8 y 10,6 / 11,0 y 10,8 | Contexto completo en cada una |
| `STTS_ROLE` | PCR Vida | 21 | 8 | 6 / 5,5 / 8,6 / menos de 5,8 | La SQL tiene 10 `SELECT` anidados para 8 filas |

**La misma consulta tarda entre 2 y 4 veces más según el día y la hora.** Por ejemplo, `POLICYDCO` tardó 4,2 min el 24 nov, 11,8 el 27 y 2,5 el 28. Eso apunta a carga en la base de DEV o a otros procesos compartiendo recursos (**por confirmar**, punto 5).

## 2. Causa principal: el contexto de negocio se recalcula en cada consulta

- **El contexto se repite en casi todas las consultas.** 116 de las 129 leen `CONTEXTOPERATION`, y casi todas traen dentro el mismo cruce de 6 a 8 tablas grandes: `CONTEXTOPERATION` (331 M), `POLICYDCO` (331 M), `AGREGATEDPOLICY` (19 M), `PREPRODUCT`, `PREPOLICY` (331 M), `EVENTDCO` (1.926 M) y `RISKUNITDCO` (331 M). Lo filtran por periodo, estado 2 y productos del caso.
- **Oracle lo resuelve completo en cada consulta**, aunque el resultado es siempre el mismo: unos 3,9 M de operaciones del periodo. Por eso una tabla de 45 filas tarda 14 minutos.
- **El script original del negocio no lo hace así.** `Docs\05-arquitectura\Reuniones\Extraccion\M1_EMISIONES.sql` calcula ese contexto **una sola vez** en una tabla (`acsele_alfa_bi.em_1`, con índice en `ctx_id`) y las demás tablas se cruzan con ella. El job no puede hacerlo porque su usuario es de solo lectura.

**Opciones del lado de Oracle (a decidir con el DBA):**
1. **Una tabla o vista materializada del contexto del periodo** (como `em_1`), refrescada antes de cada extracción por un proceso con permisos. Las SQL de las tablas se cruzarían con ella en vez de recalcular el contexto.
2. ~~Aprovechar la partición de `CONTEXTOPERATION`.~~ **Descartada con el DDL.** La tabla está particionada por `HASH ("ID")` en 128 particiones, igual en soporte y en producción. Una partición por hash reparte las filas sin orden de fecha, así que el filtro del mes (`TIME_STAMP`) no descarta ninguna partición. El índice que sirve al filtro del mes es `IX_TIMESTAMP_STATUS` (`TIME_STAMP`, `STATUS`), que también es global y particionado por hash: Oracle lo busca en sus 128 partes.

Del lado de AWS ya existe una alternativa que no depende de Oracle: leer el contexto una vez por caso y filtrar en Spark. Está probada en modo comparación en 31 tablas, todas con las mismas filas. Las opciones de Oracle siguen sirviendo para las tablas grandes de PCR Vida, que hoy no entran en esa alternativa.

## 3. Consultas que se pueden reescribir sin cambiar las cifras

Detalle y demostración en `analisis-sql-pivote.md`, sección "Tablas con SQL propia de PCR Vida". Las SQL viven en la configuración de cada malla (DynamoDB `cnf-mallas`), y cada cambio se prueba en DEV comparando filas antes de activarlo.

### 3.1 `OAVDEUDORES` repite la consulta de `INSURANCEOBJECTDCO`

- Su `EXISTS` es carácter por carácter la consulta completa de `INSURANCEOBJECTDCO` (el mismo contexto y el mismo `GROUP BY MIN`), más `I.DCOID = T.PK`.
- El resultado son las filas de `OAVDEUDORES` cuyo `PK` está en los `DCOID` que ya trajo `INSURANCEOBJECTDCO` en la fase anterior. Oracle hace dos veces el mismo trabajo en cada ejecución.
- **Propuesta:** leer `OAVDEUDORES` con una consulta más liviana y cruzarla en Spark con los `DCOID` ya extraídos. Ya está lista para probarla en modo comparación.

### 3.2 `INSURANCEOBJECTDCO` lee su tabla dos veces

- Primero calcula el mínimo `AGREGATEDOBJECTID` por (`OPERATIONPK`, `AGREGATEDPARENTID`) y después vuelve a la tabla para traer esa fila.
- `PK_IOD` es único sobre (`AGREGATEDOBJECTID`, `OPERATIONPK`) y las tres columnas son `NOT NULL`. Por eso se puede escribir con `MIN(...) OVER (PARTITION BY OPERATIONPK, AGREGATEDPARENTID)` y una sola lectura, con el mismo resultado.
- La ganancia la dirá el plan de ejecución (**por confirmar**).

### 3.3 `URVDEUDORES` tiene un `DISTINCT` que no puede quitar filas

- La consulta es `SELECT DISTINCT U.*`, pero `URVDEUDORES.PK` tiene índice único (`SYS_C0033619`) y el `EXISTS` no duplica filas.
- Quitar el `DISTINCT` no cambia el resultado y le ahorra a Oracle ordenar 3,7 M filas de 43 columnas.

## 4. Índices

Columnas de cruce de las consultas de Emisiones **sin índice**, o que solo aparecen en un índice desde la segunda posición en adelante. Fuente: `validaciones/salidas/oracle/consulta1-llaves-indices.xlsx`, revisada el 17 dic con el DDL de producción: **los índices de las 95 tablas que usa la extracción son los mismos en soporte y en producción** (producción tiene uno de más, `IDX_PRETHIRDPARTY_NOMBPREDETERMINADOINPUT`, que no cambia esta lista). La última columna se sacó buscando el nombre de la tabla y de la columna en las consultas de cada caso.

| Tabla | Columna | Índice hoy | Casos que la usan |
|---|---|---|---|
| `STPO_POLICYPARTICIPATION` | `ROL_ID` | ninguno | PCR Vida, Generales, Satélites |
| `STPO_POLICYPARTICIPATION` | `THIRDPARTYID` | ninguno | PCR Vida, Generales, Satélites |
| `STPO_INSOBJPARTICIPATION` | `THIRDPARTYID` | solo en 2.ª y 3.ª posición | PCR Vida, Generales, Satélites |
| `STPO_RUPARTICIPATION` | `ROL_ID`, `THIRDPARTYID` | ninguno | Generales |
| `THIRDPARTYROLE` | `IDDCOROLE` | ninguno | Satélites |
| `RISKUNITDCO` | `FINISHDATE` | solo en 2.ª posición | PCR Vida |

Revisadas y que **no se piden**:
- `RISKUNITDCO.DCOID` **sí tiene índice** (`IX_RISKUNITDCO_DCOID`, en soporte y en producción). Sale de la lista.
- `STAG_AGREEMENTVERSION.DCOID` (solo en 2.ª y 4.ª posición): la tabla tiene 1.173 filas y Oracle la lee completa en milisegundos.
- `PREPRODUCT.COMPANIAVALUE` y `COMPANIAINPUT`: la tabla tiene 21 filas.

Más observaciones de los índices:
- `PREPOLICY.PK` no tiene índice único (`IX_PREPOL_PK` e `IDX_PK_FECHA` no son únicos). Las consultas de `PREPOLICY` usan `DISTINCT`, y ahí sí puede hacer falta.
- Las estadísticas de las tablas grandes se actualizaron el 22 y el 23 nov. No parece un problema de estadísticas viejas.

Si un índice nuevo conviene o no lo decide el DBA con los planes de ejecución. Las tablas son de la aplicación Acsele y un índice afecta también sus escrituras.

## 5. Paralelismo y carga de la base

- **Grado de paralelo:** el job no envía indicaciones de paralelo. Si Oracle usa paralelo, viene del grado de cada tabla o de la configuración de la base (**por confirmar**). El DDL que se recibió no trae atributos físicos (ni tablespace ni grado), así que el grado se consulta con el usuario de servicio en `ALL_TABLES.DEGREE`, sin pedirlo a la DBA.
- **Particiones:** las 6 tablas particionadas que lee la extracción (`CONTEXTOPERATION`, `THIRDPARTYMOVEMENTPOLICY`, `OPENITEM`, `OPENITEMREFERENCE`, `PRERISKUNITS` y `STPS_RELATIONAGREEMENTPOLICY`) son por `HASH` de su llave, en 128 particiones, iguales en soporte y en producción. Ninguna es por fecha: el periodo no descarta particiones, y partir la lectura por partición de Oracle no sirve (los nombres los genera Oracle y no tienen relación con el mes).
- **Lectura partida:** partir en 4 tablas como `THIRDPARTYMOVEMENTPOLICY`, `INSURANCEOBJECTDCO`, `URVDEUDORES` o `PREPOLICY` bajó su tiempo. En `OAVDEUDORES` no hay conclusión: partida tardó 37,4 min (28 nov) y sin partir 24,2 (29 nov) y 37,2 (30 nov). La diferencia es la variación de Oracle, no la partición; la mejora para esta tabla es la del punto 3.1.
- **Variación de 2 a 4 veces** entre ejecuciones de la misma consulta (punto 1). Hay que saber si en DEV hay otros procesos pesados, límites del gestor de recursos o un tope de sesiones para el usuario de servicio.

## 6. Solicitudes al DBA

1. **Planes reales** (SQL Monitor o `DBMS_XPLAN.DISPLAY_CURSOR`) de `OAVDEUDORES`, `INSURANCEOBJECTDCO`, `URVDEUDORES`, `STPO_POLICYPARTICIPATIONDCO`, `THIRDPARTYMOVEMENTPOLICY` y `PREAGREEMENT` (Satélites), periodo 202606. Las de PCR Vida, sin partir y con el rango de una partición. Las consultas se entregan con los valores del periodo.
2. **Índices:** evaluar los candidatos del punto 4 con los planes del punto 1.
3. **Paralelo:** si conviene paralelo a nivel de tabla o de sesión para el usuario de servicio. El grado actual de cada tabla lo consultamos nosotros (punto 5).
4. **Carga de la base de DEV:** otros procesos en la misma franja, límites del gestor de recursos o de sesiones. Explica la variación de 2 a 4 veces.
5. **Contexto del periodo en una tabla:** ¿es viable una tabla o vista materializada del contexto (como `em_1` del script original), refrescada por un proceso con permisos antes de la extracción? ¿Quién sería su dueño?
6. **Superconjunto de `OAVDEUDORES`:** conteo y tiempo de la consulta liviana propuesta en el punto 3.1, para el periodo 202606.
7. **Corte de sesiones a las 2 horas:** desde cuándo se cuentan las 2 horas, qué error recibe el cliente y si aplica igual en DEV, en soporte y en el Data Guard de producción. Las preguntas completas están en `diseno-entregas-parciales.md`, sección 6.

Ya respondido con el DDL (no se pide): la columna y el tipo de partición de las tablas particionadas (punto 5) y el índice de `RISKUNITDCO.DCOID` (punto 4).

## Fuentes

- Consultas que envía el job: configuración de extracción de cada caso (`config_extraccion_<caso>.json`, campo `consulta_sql`), armadas con el código del job (`src/emissions_extraction/domain/sql_compiler.py` y `read_plan.py` del repo `data-datalake-niif-pcr-emisiones-glue-job`).
- Índices, tamaños y estadísticas: `validaciones/salidas/oracle/consulta1-llaves-indices.xlsx` y `consulta2-tamanos.xlsx`.
- Particiones e índices de soporte y de producción: DDL de `ACSELE_ALFA` en `Docs\05-arquitectura\ddl-db\` (`DDL_ACSELE_ALFA 1.sql`, soporte) y `Docs\05-arquitectura\ddl-db\ddl-prd\DDL_ACSELE_ALFA.sql` (producción).
- Tiempos y filas: salidas de las ejecuciones en `validaciones/salidas/` y registro en `tiempos/`.
- Análisis detallado de las consultas: `analisis-sql-pivote.md`.
