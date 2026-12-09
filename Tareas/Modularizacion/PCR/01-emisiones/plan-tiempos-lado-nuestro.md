# Plan de tiempos de Emisiones: lo que cambiamos nosotros

Fecha: 2026-12-09. Alcance: solo lo que el equipo puede cambiar. Eso es:
- las SQL que viven en la configuración del job;
- el código del job (`data-datalake-niif-pcr-emisiones-glue-job`);
- la lambda configuradora;
- el registro `cnf-mallas`.

Lo que depende de Oracle o de infraestructura (índices, particiones de tablas, tablas de contexto en la base, réplicas) queda fuera de este plan.

## Punto de partida
- Ejecución final en DEV: **128,8 min (2:09 h)**, cifras iguales en los 3 casos. Antes eran 5:21 h. Meta: 1,5 h.
- **El camino crítico es PCR Vida:** termina en el minuto 128.
- **Entre el 87 y el 98 % del tiempo es lectura de Oracle**, es decir, las SQL del job.
- **Causa principal:** 116 de las 129 SQL recalculan el mismo contexto del periodo, cada una por su cuenta.
- **Las 2:09 h se lograron con configuración inyectada por el script de prueba.** La malla programada sigue como el original hasta cumplir los pasos 3 y 4.

## Plan, por impacto en el camino crítico

| # | Qué | Dónde se cambia | Impacto esperado | Estado |
|---|---|---|---|---|
| 1 | **Reescribir 3 SQL de PCR Vida, sin cambiar cifras.** `oavdeudores` repite el pivote de `insuranceobjectdco`; `insuranceobjectdco` lee su tabla dos veces (se reemplaza por un `MIN` analítico); `urvdeudores` lleva un `DISTINCT` que sobra (su `PK` es único) | `consulta_sql` de cada tabla | Directo sobre el camino crítico: `oavdeudores` 37,2 min e `insuranceobjectdco` 19,5 min | Análisis hecho en `analisis-sql-pivote.md`; falta implementarlo |
| 2 | **Contexto en Spark para PCR Vida.** Leer el contexto una vez y cruzar en Spark sus tablas grandes, empezando por `oavdeudores` (superconjunto + cruce exacto por `DCOID` → `PK`) | `contextos_spark` y `filtro_spark` | Saca de Oracle el contexto repetido en el camino crítico | Código listo; falta el diseño para tablas grandes y la prueba en `SOMBRA` |
| 3 | **Configuradora con todo el catálogo:** `contextos_spark` en la raíz del JSON, marcadores de las SQL de `contextos_spark` y `filtro_spark`, y las claves de `control_extraccion` | Código de la configuradora | Sin este paso, nada de lo demás llega a la malla programada | Pendiente |
| 4 | **Cargar la configuración ganadora en `cnf-mallas`:** casos y núcleo en paralelo, `CASCADA_POR_FASE`, `max_concurrencia_jdbc` 3, `max_sesiones_oracle` 9 y las 5 tablas partidas | `cnf-mallas` | La malla programada pasa de ~5 h a ~2:09 h | Pendiente |
| 5 | **`filtro_spark` de `SOMBRA` a `ACTIVO`** en Generales (17 tablas) y Satélites (26) | Configuración | Libera sesiones de Oracle para PCR Vida | Equivalencia ya probada en `SOMBRA` (31 tablas con las mismas filas) |
| 6 | **Rangos de lectura partida.** Recalcular los límites y probar `hashexpression` en las tablas con llave dispareja: `stpo_insobjparticipation`, `stpo_policyparticipation` y `stpo_policyparticipationdco` (este último hoy ocupa 4 sesiones sin ganar nada) | `lectura_paralela` | Menos sesiones desperdiciadas en PCR Vida | Hipótesis; se prueba en DEV |
| 7 | **Reintento ante conexión perdida.** Llevar `minutos_sin_datos_oracle` e `intentos_conexion_oracle` a `cnf-mallas` | Código (hecho) y `cnf-mallas` | No baja el tiempo: evita que el job se quede pegado | Código con 370 pruebas, sin commit; el valor sale de la prueba de `SQLNET.EXPIRE_TIME` |

**Se empieza por el punto 1:** son 3 SQL, viven en la configuración y atacan la tabla más lenta del camino crítico.

## Cómo se valida cada punto
- **Cifras iguales:** misma cantidad de filas por tabla y caso, y diferencia exacta igual a 0 contra la ejecución de referencia. En `SOMBRA`, el job compara solo, fila a fila.
- **Tiempo:** se compara contra tablas sin cambios de la misma ejecución, porque Oracle varía de 2 a 4 veces entre días. Se cambia una sola cosa por ejecución de tiempo.
- **Registro:** cada ejecución va a `tiempos\registro-tiempos.csv` y su salida a `validaciones\salidas\`.

## Cuándo un punto queda cerrado
Se aplica la regla de `Tareas\Modularizacion\README.md`, sección 8.6. Un punto se cierra cuando cumple las tres condiciones:
1. está **activo**, no en `SOMBRA`;
2. está **cargado en la malla**, en `cnf-mallas` y en la configuradora, sin inyecciones manuales;
3. una ejecución de la malla, lanzada por la programación, da **las mismas cifras y menos tiempo**.
