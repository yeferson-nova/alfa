# Análisis de las SQL de extracción de Emisiones frente al pivote `CONTEXTOPERATION`

Fecha: 26 nov 2026. Fuente: las 129 consultas que arma el job (núcleo común y ramas de PCR Vida, Generales y Satélites) con la configuración de DEV del periodo 202606. Se cruzaron con:
- los tiempos y las filas de la corrida del 24 nov (lote `20261124060016`);
- el tamaño de cada tabla en Oracle (`consulta2-tamanos.xlsx`) y sus índices (`consulta1-llaves-indices.xlsx`).

Detalle tabla por tabla: `validaciones/salidas/analisis-sql-pivote-20261126.csv`. Script: `validaciones/scripts/analizar-sql-pivote.py`.

## Qué se encontró

**1. Casi todas las consultas vuelven a filtrar el pivote.**
- 116 de las 129 consultas leen `CONTEXTOPERATION`; 10 de ellas, 2 o 3 veces.
- Las 115 tablas distintas que se extraen suman 372 minutos de lectura y escritura en la corrida del 24 nov.

**2. El filtro es el mismo "contexto de negocio" repetido.**
- Es un join de 6 a 8 tablas grandes: `CONTEXTOPERATION` (331 M filas), `POLICYDCO` (331 M), `AGREGATEDPOLICY`, `PREPRODUCT`, `EVENTDCO` (1.926 M), `RISKUNITDCO` (331 M), y a veces `PRODUCT` y `PREPOLICY`, con periodo, estado 2 y productos del caso.
- Por caso hay solo dos variantes de ese contexto:

| Caso | Variante principal | Variante con `PREPOLICY` |
|---|---|---|
| Satélites | 38 consultas | 6 |
| Generales | 32 consultas | 6 |
| PCR Vida | — | 7 |

- Oracle resuelve ese join completo en cada consulta, aunque devuelve siempre el mismo conjunto: unos 3,9 millones de operaciones del periodo.

**3. El tiempo no depende del tamaño de la tabla, sino del contexto que se recalcula.**

| Tamaño de la tabla en Oracle | Tablas de rama | Tiempo hoy | Filas que salen |
|---|---|---|---|
| hasta 100 mil filas | 46 | 56 min | 7.186 |
| 100 mil a 1 millón | 9 | 10 min | 49.369 |
| 1 a 10 millones | 14 | 56 min | 1,2 M |
| 10 a 100 millones | 17 | 66 min | 31,8 M |
| más de 100 millones | 22 | 152 min | 84,7 M |

Ejemplos de tablas pequeñas que tardan mucho:

| Tabla | Filas en Oracle | Tiempo | Filas que salen |
|---|---|---|---|
| `PREAGREEMENT` | 1.313 | 19 min | 154 |
| `STPS_AGREEMENTSTATICDAT` | 387 | 9 min | 45 |
| `STTS_ROLE` | 21 | 6 min | 8 |

**4. Cómo se une cada tabla al contexto** (tablas de rama que usan el pivote):
- **45 tablas** se unen directo por una llave del contexto: `OPERATIONPK`, `PK` = `RISK_DCOID` / `POLICY_DCOID` / `IDDCOEVENT`, `STATIC` = `PRODUCTID` / `POLICY_ID`, `AGREGATEDPARENTID` = `AGREGATEDPOLICYID`.
- **45 tablas** se unen a través de otra tabla que también se extrae: participaciones `P`/`D`, objetos asegurados `I`, relación de convenios `R`/`X`.
- **El resto** usa SQL propia (`WITH`, `GROUP BY MIN`) o no usa el pivote: `PRETHIRDPARTY`, `INSURANCEOBJECTDCO`, `OAVDEUDORES`, `URVDEUDORES`, `OPENITEMREFERENCE`, `UAADETAIL`, `PROPERTY` y tablas de catálogo.

## Propuesta (pendiente de aprobación)
Todo por configuración y tabla por tabla. Por defecto, cada tabla sigue con su SQL de hoy, así que nada cambia hasta que se active en la configuración.

1. **Contexto una vez por caso.** Una consulta a Oracle por variante, cuyo resultado (unos 3,9 M filas) queda en memoria de Spark para todo el caso. Usa el clúster que hoy está ocioso.
2. **Tablas pequeñas: tabla completa y filtro en Spark.** Es para las tablas de hasta un tamaño configurable (medido en Oracle, no por la etiqueta `tipo_tabla`): 55 tablas que hoy suman 66 min. Se leen enteras, con solo sus filtros propios (`STATUS=1`, `AMMOUNT<>0`…), y se filtran en Spark con el mismo cruce de la SQL. Leer 1.313 filas toma segundos.
3. **Tablas medianas y grandes: rangos de llave y filtro exacto en Spark.** Se leen por tramos de la llave indexada (`OPERATIONPK`, `PK`…), calculados desde el contexto, y se filtran exacto en Spark. Es la opción D ya acordada. Antes hay que medir qué tan densos son los IDs del periodo, con los datos de Bronce en DEV, sin tocar Oracle.
4. **Las tablas con SQL propia** se dejan como están en esta fase.

**Cómo se prueba que las cifras no cambian:**
- Para cada tabla que cambie de estrategia, una prueba de equivalencia en DEV: se leen ambas formas del mismo periodo y se comparan filas, columnas y un hash del contenido.
- La tabla pasa a la estrategia nueva solo si coincide.

**Estimado:** las tablas pequeñas pasan de 66 min a pocos minutos. El resto depende de la densidad de las llaves (*hipótesis*, por medir).

**Recomendaciones para Oracle** (se entregan al final; el job no depende de ellas):
- índices en las llaves de unión que no tienen índice (9 llaves sin índice y 6 que solo están como 2.ª a 4.ª columna);
- poda por partición en `CONTEXTOPERATION`.

## Tablas con SQL propia de PCR Vida (29 nov 2026)

Son las que marcan el tiempo total desde que los casos corren en paralelo. La sección anterior las dejó para después.

**Fuentes, todas revisadas una por una:**
- la configuración de extracción de PCR Vida de DEV (`config_extraccion_pcr_vida.json`): `consulta_sql`, `where`, `dependencias_lectura`, `fase` y `estrategia_lectura` de cada tabla;
- el código del job en `data-datalake-niif-pcr-emisiones-glue-job` (`src/emissions_extraction/`): `domain/sql_compiler.py`, `domain/read_plan.py`, `domain/spark_filter.py`, `application/extract_table.py` y `adapters/outbound/spark_operations.py`;
- índices, columnas nulables y tamaños de Oracle (`validaciones/salidas/consulta1-llaves-indices.xlsx` y `consulta2-tamanos.xlsx`);
- tiempos y filas de las corridas del 24, 27 y 28 nov.

Lo que no se puede comprobar desde aquí está marcado como *por confirmar* y va en las preguntas para el DBA del final.

### Cómo envía el job cada SQL (verificado en el código)

| Comportamiento | Dónde se ve en el código |
|---|---|
| Con `estrategia_lectura` = `SQL_CONFIGURADA`, se envía el `consulta_sql` tal cual. El `where` y las `dependencias_lectura` de esa tabla no se usan para armar la SQL. | `compile_sql` en `sql_compiler.py` |
| **Antes de enviar, el job borra todas las indicaciones `/*+ ... */`**, incluida `/*+ parallel(3) */`. El job original hace lo mismo. Oracle nunca recibe esas indicaciones. | `build_read_plan` llama a `strip_oracle_hints` (`read_plan.py`); en el job original, la función `strip_oracle_hints` |
| Con `lectura_paralela`, la SQL va como subconsulta `(SQL) Q` y Spark le agrega el rango de cada partición por fuera. | `build_read_plan` (`dbtable`, `partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`) |
| El filtro en Spark (`filtro_spark`) lee con su `consulta_lectura` y hace un *semi join* contra una tabla extraída en una fase anterior del mismo caso, o del núcleo. Si esa tabla no quedó `COMPLETE`, vuelve a la SQL original. | `_spark_filtered` y `_extracted` (`extract_table.py`); `semi_join` (`spark_operations.py`); `validate_spark_filters` (`spark_filter.py`) |
| La `consulta_lectura` del filtro solo recibe estos marcadores: `{SCHEMA}`, `{START}`, `{END}`, `{START_DATE}`, `{END_DATE}`, `{PERIODO_NEGOCIO}`, `{LOTE_CARGUE_ID}` y `{ID_EJECUCION}`. | `render_sql` (`sql_compiler.py`) |

### 1. `OAVDEUDORES`: repite la consulta completa de `INSURANCEOBJECTDCO`

**Lo que se verificó:**
- El `EXISTS` de `oavdeudores` contiene la misma consulta de `insuranceobjectdco`:
  - el pivote es idéntico, carácter por carácter (936 caracteres);
  - el agregado `M` (`GROUP BY` con `MIN(AGREGATEDOBJECTID)`) es idéntico salvo el alias (`X` en lugar de `I`);
  - las condiciones del cruce y `STATUS = 1` son las mismas.
  
  La única diferencia es que agrega `I.DCOID = T.PK`.
- Por lo tanto, **`oavdeudores` = las filas de `OAVDEUDORES` cuyo `PK` está en los `DCOID` que ya extrajo `insuranceobjectdco`**. Esa tabla se extrae en la fase 5 y `oavdeudores` en la fase 6. La misma configuración lo declara así: `dependencias_lectura` con origen `insuranceobjectdco`, `DCOID` → `PK`.
- Oracle resuelve dos veces la misma consulta en cada corrida, y los tiempos lo confirman:

  | Corrida | `insuranceobjectdco` | `oavdeudores` |
  |---|---|---|
  | 24 nov | 22 min | 21 min |
  | 27 nov | 48,6 min | 38,4 min |
  | 28 nov (las dos con 4 particiones) | 15,9 min | 37,4 min |

  Las dos tablas devuelven 3.703.183 filas (28 nov).

**Propuesta: activar el filtro en Spark.** Usa código que ya está en el job, sin cambios. El bloque en la tabla `oavdeudores` sería:

```json
"filtro_spark": {
  "modo": "SOMBRA",
  "consulta_lectura": "SELECT T.<las 23 columnas de hoy> FROM {SCHEMA}.OAVDEUDORES T WHERE EXISTS (SELECT 1 FROM {SCHEMA}.INSURANCEOBJECTDCO I JOIN {SCHEMA}.CONTEXTOPERATION C ON C.ID = I.OPERATIONPK WHERE I.DCOID = T.PK AND I.STATUS = 1 AND C.STATUS IN (2) AND C.TIME_STAMP >= TO_DATE('{START}','YYYY-MM-DD HH24:MI:SS') AND C.TIME_STAMP < TO_DATE('{END}','YYYY-MM-DD HH24:MI:SS'))",
  "cruces": [{"origen": "acsele_alfa/insuranceobjectdco", "mapeo": [{"origen": "DCOID", "destino": "PK"}]}]
}
```

**Por qué da exactamente las mismas filas:**
- Toda fila del resultado de hoy cumple las condiciones de la `consulta_lectura`:
  - el pivote exige una operación con `STATUS = 2` dentro del mes;
  - la consulta de hoy exige `I.STATUS = 1`.
  
  Así que la lectura trae un superconjunto.
- El *semi join* contra los `DCOID` de `insuranceobjectdco` deja solo las filas que cumplen `I.DCOID = T.PK` con las mismas `I` de hoy. Es decir, exactamente el resultado original.

**Por confirmar antes de activarlo:**
- cuántas filas trae el superconjunto: todos los productos del mes con `STATUS = 1`, no solo el 48897;
- cuánto tarda Oracle en resolverlo.

Esto se mide con el modo `SOMBRA`, que compara fila por fila por huella y no cambia la salida. El script de pruebas ya acepta este bloque en un plan (`validaciones/scripts/filtro-spark-oav.json` y `plan-sombra-oav.json`). Antes de escribir, valida la configuración de prueba con el código del propio job.

**Límite conocido:** el `(2)` del estado queda fijo en el bloque. La configuradora no renderiza marcadores dentro de `filtro_spark`, y el job no tiene marcador para el estado.

### 2. `INSURANCEOBJECTDCO`: lee la tabla grande dos veces

**Lo que se verificó:**
- La SQL lee `INSURANCEOBJECTDCO` (421 M filas) dos veces:
  - `M`: el mínimo `AGREGATEDOBJECTID` por (`OPERATIONPK`, `AGREGATEDPARENTID`) de las filas que cruzan con el pivote;
  - `T`: vuelve a la tabla para traer esa fila y filtra `STATUS = 1`.
- Datos de Oracle que permiten reescribirla sin cambiar el resultado:
  - `PK_IOD` es único sobre (`AGREGATEDOBJECTID`, `OPERATIONPK`);
  - `OPERATIONPK`, `AGREGATEDPARENTID` y `AGREGATEDOBJECTID` son `NOT NULL`;
  - el cruce con el pivote depende solo de `OPERATIONPK` y `AGREGATEDPARENTID`, que son las mismas columnas del `GROUP BY`. Por eso un grupo cruza completo o no cruza.

**Reescritura equivalente** (una sola lectura de la tabla):

```sql
SELECT <las 12 columnas de hoy>
FROM (SELECT I.*, MIN(I.AGREGATEDOBJECTID) OVER (PARTITION BY I.OPERATIONPK, I.AGREGATEDPARENTID) MIN_OBJ
      FROM {SCHEMA}.INSURANCEOBJECTDCO I
      WHERE EXISTS (SELECT 1 FROM (<pivote de hoy>) U
                    WHERE U.OPERATIONPK = I.OPERATIONPK AND U.RISK_ID = I.AGREGATEDPARENTID)) Z
WHERE Z.AGREGATEDOBJECTID = Z.MIN_OBJ AND Z.STATUS = 1
```

**Ganancia:** *por confirmar* con el plan de Oracle. Se ahorra volver por llave a 3,7 M filas, pero Oracle igual tiene que recorrer cada grupo completo.

**Inconsistencia de la configuración:** el `where` de esta tabla, que hoy no se usa, toma el mínimo solo entre filas con `STATUS = 1`. Eso no es lo mismo que la SQL. Si alguien cambiara la estrategia a `DEPENDENCIA` o `DIRECTA`, las cifras cambiarían.

### 3. `URVDEUDORES`: `DISTINCT` que no puede quitar filas

**Lo que se verificó:**
- La SQL es `SELECT DISTINCT U.*`.
- `URVDEUDORES.PK` tiene índice único (`SYS_C0033619`), así que no hay dos filas iguales.
- El `EXISTS` no multiplica filas.
- Por lo tanto el `DISTINCT` no quita ninguna fila, y **quitarlo no cambia el resultado**. Se ahorra ordenar 3,7 M filas de 43 columnas; cuánto tiempo es está *por confirmar*.

**Lo que no se puede hacer con el filtro en Spark de hoy:**
- La condición necesita la cadena `RISKUNITDCO` → `CONTEXTOPERATION` → `POLICYDCO` (producto 48897) → `PREPOLICY` → `STPS_RELATIONAGREEMENTPOLICY`, más `PREPRODUCT` con compañía 50.0. El filtro solo hace *semi joins* sueltos contra la tabla destino.
- El `riskunitdco` del núcleo no sirve como origen: trae 7 productos más las descripciones, es decir, más filas que las que pide esta SQL.

**Por confirmar:** si `RISKUNITDCO.DCOID` tiene índice. Es la columna por la que esta SQL se cruza con `URVDEUDORES.PK` y no está en la consulta de índices.

### 4. `THIRDPARTYMOVEMENTPOLICY`, la que sí mejoró al partirla

- Pasó de 48,4 a 9,5 min con 4 particiones por `OPERATIONPK`. El 24 nov, sin partir, tardaba 18 min.
- Es la tabla más grande de Oracle: 7.547 M filas, particionada.
- Tiene índice con `OPERATIONPK` en primera posición.
- Corridas del 28 y 29 nov, con y sin partición en la misma noche: la partición también ayuda a `insuranceobjectdco` (15,9 min partida contra 46,6 sin partir) y a `urvdeudores` (11,9 contra 18,1), En `oavdeudores` no hay efecto claro: 37,4 partida (28 nov) y sin partir 24,2 (29 nov) y 37,2 (30 nov). La Oracle de DEV varía hasta 2 veces entre corridas (`thirdpartymovementpolicy`, partida en las dos, tardó 9,5 y 17,9), así que estas cifras orientan pero no son exactas.
- Corrida final del 30 nov (5 tablas partidas, sin partir `oavdeudores`): 128,8 min, mismas tablas y filas. `oavdeudores` fue la tabla más lenta (37,2 min): la mejora para ella es el filtro en Spark del punto 1, no la partición.

### Preguntas para el DBA

1. Plan real (SQL Monitor o `DBMS_XPLAN.DISPLAY_CURSOR`) de `insuranceobjectdco`, `oavdeudores`, `urvdeudores` y `thirdpartymovementpolicy`, sin rango y con el rango de una partición.
2. ¿Existe índice en `RISKUNITDCO.DCOID`?
3. Grado de paralelo de las tablas (`DBA_TABLES.DEGREE`). El job no envía indicaciones de paralelo.
4. ¿Por qué columna están particionadas `THIRDPARTYMOVEMENTPOLICY` y `CONTEXTOPERATION`?
5. Conteo y tiempo de la `consulta_lectura` propuesta para `oavdeudores`, para el periodo 202606.

### Orden propuesto

| # | Cambio | Riesgo para las cifras | Qué hace falta |
|---|---|---|---|
| 1 | `oavdeudores` con filtro en Spark | Ninguno: la sombra compara antes de activar | Corrida en `SOMBRA` (plan de prueba `plan-sombra-oav.json`, listo); luego `ACTIVO` en `cnf-mallas` |
| 2 | `urvdeudores` sin `DISTINCT` | Ninguno: demostrado por el índice único | Cambio del `consulta_sql` en `cnf-mallas` y una corrida que compare filas |
| 3 | `insuranceobjectdco` con `MIN` analítico | Ninguno si se cumplen los datos de índices y nulos de arriba; igual se prueba | Plan del DBA para saber si gana; prueba de equivalencia en DEV |

**Configuración confirmada (29 nov):** la huella SHA-256 del `consulta_sql` de las 4 tablas es igual en la configuración analizada y en la que usó la corrida de DEV del 29 nov 01:29 UTC: `insuranceobjectdco` `4b069115d3d9`, `oavdeudores` `1878be44478b`, `urvdeudores` `7ed094158996` y `thirdpartymovementpolicy` `46411a0108c9`.
