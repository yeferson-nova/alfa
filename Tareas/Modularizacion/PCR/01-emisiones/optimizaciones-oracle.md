# Optimizaciones en Oracle para la extracción de Emisiones

> Qué conviene optimizar en Oracle (Acsele, esquema `ACSELE_ALFA`) para bajar el tiempo de la extracción de Emisiones (PCR Vida, Generales y Satélites). Cada punto trae su evidencia. Lo que no se pudo comprobar desde AWS está marcado como **por confirmar** y va en la lista de solicitudes al DBA del final.

Fecha: 30 nov 2026. Periodo analizado: 202606. Ambiente: DEV.

## Por qué el foco es Oracle

- El job de extracción (`niif-<amb>-extraccion-estandar-emisiones`) lanza 129 consultas por corrida, una por tabla.
- En la corrida del 28 nov, con medición de lectura y escritura, las 102 tablas medidas sumaron **459 min esperando a Oracle y 7,7 min escribiendo en S3**. Casi todo el tiempo es Oracle resolviendo las consultas.
- El clúster de Glue pasa la mayor parte del tiempo esperando. Ya se paralelizó todo lo posible del lado de AWS: casos en paralelo, tablas en paralelo y lectura partida por rangos.

| Corrida | Minutos | Cambio |
|---|---|---|
| 24 nov, job original | 321 | Línea base, en serie |
| 27 nov | 199,8 | Casos y fases en paralelo |
| 28 nov | 115,6 | Más lectura partida en 7 tablas |
| 29 nov | 140,4 | Lectura partida en 3 tablas (comprobación) |

La meta es 90 min. Las cifras extraídas fueron iguales en todas las corridas.

**Condiciones del lado del job** (comprobadas en su código):
- **Solo lectura:** el usuario de servicio solo puede leer; el job no crea tablas ni índices.
- **Sin indicaciones:** antes de enviar cada consulta, el job borra todas las indicaciones `/*+ ... */`. El job original hace lo mismo, así que Oracle nunca recibe `parallel(3)` ni ninguna otra.
- **Sesiones:** como máximo 9 sesiones a la vez. Una tabla partida en 4 usa 4 de ellas.

## 1. Las tablas que marcan el tiempo

Minutos que tardó cada tabla en las corridas del 24, 28 y 29 nov (de 2026-11). Filas en Oracle según las estadísticas del 22 y 23 nov.

| Tabla | Caso | Filas en Oracle | Filas que se extraen | 24 / 28 / 29 nov (min) | Qué la hace lenta |
|---|---|---|---|---|---|
| `OAVDEUDORES` | PCR Vida | 406 M | 3,7 M | 21 / 37,4 / 24,2 | Su consulta repite completa la de `INSURANCEOBJECTDCO` (punto 3.1) |
| `INSURANCEOBJECTDCO` | PCR Vida | 421 M | 3,7 M | 22 / 15,9 / 46,6 | Lee la tabla dos veces: un autocruce con `MIN` (punto 3.2) |
| `URVDEUDORES` | PCR Vida | 317 M | 3,7 M | 13,3 / 11,9 / 18,1 | Contexto completo en un `EXISTS`, más un `DISTINCT` que no hace falta (punto 3.3) |
| `STPO_POLICYPARTICIPATIONDCO` | PCR Vida | 664 M | 7,3 M | 14 / 17,2 / 20,8 | Contexto completo en un `EXISTS` |
| `THIRDPARTYMOVEMENTPOLICY` | PCR Vida | 7.547 M (particionada) | 36,7 M | 18 / 9,5 / 17,9 | Volumen; mejora al leerla partida |
| `PREAGREEMENT` | Satélites | 1.313 | 154 | 19 / 24,4 / 17,9 | Tabla mínima: el costo es el contexto que se recalcula |
| `STPS_AGREEMENTSTATICDAT` | Generales | 387 | 45 | — / 13,9 / 14,4 | Igual |
| `OPENITEMREFERENCE` | Satélites | 2.043 M (particionada) | 83 mil | — / 32,3 / 15,3 | Contexto más una tabla enorme |
| `PROPERTY` y `UAADETAIL` | Satélites | 2,8 M y 20,6 M | 212 mil | — / 23,4 y 23,4 / 10,8 y 10,6 | Contexto completo en cada una |
| `STTS_ROLE` | PCR Vida | 21 | 8 | 6 / 5,5 / 8,6 | La SQL tiene 10 `SELECT` anidados para 8 filas |

**La misma consulta tarda entre 2 y 4 veces más según el día y la hora.** Por ejemplo, `POLICYDCO` tardó 4,2 min el 24 nov, 11,8 el 27 y 2,5 el 28. Eso apunta a carga en la base de DEV o a otros procesos compartiendo recursos (**por confirmar**, punto 5).

## 2. Causa principal: el contexto de negocio se recalcula en cada consulta

- **El contexto se repite en casi todas las consultas.** 116 de las 129 leen `CONTEXTOPERATION`, y casi todas traen dentro el mismo cruce de 6 a 8 tablas grandes: `CONTEXTOPERATION` (331 M), `POLICYDCO` (331 M), `AGREGATEDPOLICY` (19 M), `PREPRODUCT`, `PREPOLICY` (331 M), `EVENTDCO` (1.926 M) y `RISKUNITDCO` (331 M). Lo filtran por periodo, estado 2 y productos del caso.
- **Oracle lo resuelve completo en cada consulta**, aunque el resultado es siempre el mismo: unos 3,9 M de operaciones del periodo. Por eso una tabla de 45 filas tarda 14 minutos.
- **El script original del negocio no lo hace así.** `Docs\05-arquitectura\Reuniones\Extraccion\M1_EMISIONES.sql` calcula ese contexto **una sola vez** en una tabla (`acsele_alfa_bi.em_1`, con índice en `ctx_id`) y las demás tablas se cruzan con ella. El job no puede hacerlo porque su usuario es de solo lectura.

**Opciones del lado de Oracle (a decidir con el DBA):**
1. **Una tabla o vista materializada del contexto del periodo** (como `em_1`), refrescada antes de cada extracción por un proceso con permisos. Las SQL de las tablas se cruzarían con ella en vez de recalcular el contexto.
2. **Aprovechar la partición de `CONTEXTOPERATION`.** La tabla está particionada, pero no sabemos por qué columna (**por confirmar**). Si es por `TIME_STAMP`, el filtro del mes debería descartar las demás particiones. Si es por otra columna, cada consulta recorre más datos de los necesarios.

Del lado de AWS ya existe una alternativa que no depende de Oracle: leer el contexto una vez por caso y filtrar en Spark. Está probada en modo comparación en 31 tablas, todas con las mismas filas. Las opciones de Oracle siguen sirviendo para las tablas grandes de PCR Vida, que hoy no entran en esa alternativa.

## 3. Consultas que se pueden reescribir sin cambiar las cifras

Detalle y demostración en `analisis-sql-pivote.md`, sección "Tablas con SQL propia de PCR Vida". Las SQL viven en la configuración de cada malla (DynamoDB `cnf-mallas`), y cada cambio se prueba en DEV comparando filas antes de activarlo.

### 3.1 `OAVDEUDORES` repite la consulta de `INSURANCEOBJECTDCO`

- Su `EXISTS` es carácter por carácter la consulta completa de `INSURANCEOBJECTDCO` (el mismo contexto y el mismo `GROUP BY MIN`), más `I.DCOID = T.PK`.
- El resultado son las filas de `OAVDEUDORES` cuyo `PK` está en los `DCOID` que ya trajo `INSURANCEOBJECTDCO` en la fase anterior. Oracle hace dos veces el mismo trabajo en cada corrida.
- **Propuesta:** leer `OAVDEUDORES` con una consulta más liviana y cruzarla en Spark con los `DCOID` ya extraídos. Ya está lista para probarla en modo comparación.

### 3.2 `INSURANCEOBJECTDCO` lee su tabla dos veces

- Primero calcula el mínimo `AGREGATEDOBJECTID` por (`OPERATIONPK`, `AGREGATEDPARENTID`) y después vuelve a la tabla para traer esa fila.
- `PK_IOD` es único sobre (`AGREGATEDOBJECTID`, `OPERATIONPK`) y las tres columnas son `NOT NULL`. Por eso se puede escribir con `MIN(...) OVER (PARTITION BY OPERATIONPK, AGREGATEDPARENTID)` y una sola lectura, con el mismo resultado.
- La ganancia la dirá el plan de ejecución (**por confirmar**).

### 3.3 `URVDEUDORES` tiene un `DISTINCT` que no puede quitar filas

- La consulta es `SELECT DISTINCT U.*`, pero `URVDEUDORES.PK` tiene índice único (`SYS_C0033619`) y el `EXISTS` no duplica filas.
- Quitar el `DISTINCT` no cambia el resultado y le ahorra a Oracle ordenar 3,7 M filas de 43 columnas.

## 4. Índices

Columnas de cruce de las consultas de Emisiones **sin índice**, o que solo aparecen en un índice desde la segunda posición en adelante. Fuente: `validaciones/salidas/consulta1-llaves-indices.xlsx`. La última columna se sacó buscando el nombre de la tabla y de la columna en las consultas de cada caso.

| Tabla | Columna | Índice hoy | Casos que la usan |
|---|---|---|---|
| `STPO_POLICYPARTICIPATION` | `ROL_ID` | ninguno | PCR Vida, Generales, Satélites |
| `STPO_POLICYPARTICIPATION` | `THIRDPARTYID` | ninguno | PCR Vida, Generales, Satélites |
| `STPO_INSOBJPARTICIPATION` | `THIRDPARTYID` | solo en 2.ª y 3.ª posición | PCR Vida, Generales, Satélites |
| `STAG_AGREEMENTVERSION` | `DCOID` | solo en 2.ª y 4.ª posición | PCR Vida, Generales, Satélites |
| `PREPRODUCT` | `COMPANIAVALUE` | solo en 2.ª posición (después de `STATIC`) | PCR Vida, Satélites |
| `PREPRODUCT` | `COMPANIAINPUT` | ninguno | Generales |
| `STPO_RUPARTICIPATION` | `ROL_ID`, `THIRDPARTYID` | ninguno | Generales |
| `THIRDPARTYROLE` | `IDDCOROLE` | ninguno | Satélites |
| `RISKUNITDCO` | `FINISHDATE` | solo en 2.ª posición | PCR Vida |
| `RISKUNITDCO` | `DCOID` | **por confirmar** (no se incluyó en la consulta de índices) | PCR Vida: con ella se cruza `URVDEUDORES.PK` |

Más observaciones de los índices:
- `PREPOLICY.PK` no tiene índice único (`IX_PREPOL_PK` e `IDX_PK_FECHA` no son únicos). Las consultas de `PREPOLICY` usan `DISTINCT`, y ahí sí puede hacer falta.
- Las estadísticas de las tablas grandes se actualizaron el 22 y el 23 nov. No parece un problema de estadísticas viejas.

Si un índice nuevo conviene o no lo decide el DBA con los planes de ejecución. Las tablas son de la aplicación Acsele y un índice afecta también sus escrituras.

## 5. Paralelismo y carga de la base

- **Grado de paralelo:** el job no envía indicaciones de paralelo. Si Oracle usa paralelo, viene del grado de cada tabla (`DBA_TABLES.DEGREE`) o de la configuración de la base (**por confirmar**).
- **Lectura partida:** partir en 4 tablas como `THIRDPARTYMOVEMENTPOLICY`, `INSURANCEOBJECTDCO`, `URVDEUDORES` o `PREPOLICY` bajó su tiempo. En `OAVDEUDORES` lo subió (37,4 min partida contra 24,2 sin partir), probablemente porque cada partición recalcula toda la consulta (**por confirmar** con su plan).
- **Variación de 2 a 4 veces** entre corridas de la misma consulta (punto 1). Hay que saber si en DEV hay otros procesos pesados, límites del gestor de recursos o un tope de sesiones para el usuario de servicio.

## 6. Solicitudes al DBA

1. **Planes reales** (SQL Monitor o `DBMS_XPLAN.DISPLAY_CURSOR`) de `OAVDEUDORES`, `INSURANCEOBJECTDCO`, `URVDEUDORES`, `STPO_POLICYPARTICIPATIONDCO`, `THIRDPARTYMOVEMENTPOLICY` y `PREAGREEMENT` (Satélites), periodo 202606. Las de PCR Vida, sin partir y con el rango de una partición. Las consultas se entregan con los valores del periodo.
2. **Partición de `CONTEXTOPERATION`, `THIRDPARTYMOVEMENTPOLICY`, `OPENITEMREFERENCE` y `STPS_RELATIONAGREEMENTPOLICY`:** ¿por qué columna están particionadas y si el filtro de cada consulta descarta particiones?
3. **Índices:** ¿existe índice en `RISKUNITDCO.DCOID`? Evaluar los candidatos del punto 4 con los planes del punto 1.
4. **Grado de paralelo** de las tablas del punto 1 (`DBA_TABLES.DEGREE`) y si conviene paralelo a nivel de tabla o de sesión para el usuario de servicio.
5. **Carga de la base de DEV:** otros procesos en la misma franja, límites del gestor de recursos o de sesiones. Explica la variación de 2 a 4 veces.
6. **Contexto del periodo en una tabla:** ¿es viable una tabla o vista materializada del contexto (como `em_1` del script original), refrescada por un proceso con permisos antes de la extracción? ¿Quién sería su dueño?
7. **Superconjunto de `OAVDEUDORES`:** conteo y tiempo de la consulta liviana propuesta en el punto 3.1, para el periodo 202606.

## Fuentes

- Consultas que envía el job: configuración de extracción de cada caso (`config_extraccion_<caso>.json`, campo `consulta_sql`), armadas con el código del job (`src/emissions_extraction/domain/sql_compiler.py` y `read_plan.py` del repo `data-datalake-niif-pcr-emisiones-glue-job`).
- Índices, tamaños y estadísticas: `validaciones/salidas/consulta1-llaves-indices.xlsx` y `consulta2-tamanos.xlsx`.
- Tiempos y filas: salidas de las corridas en `validaciones/salidas/` y registro en `tiempos/`.
- Análisis detallado de las consultas: `analisis-sql-pivote.md`.
