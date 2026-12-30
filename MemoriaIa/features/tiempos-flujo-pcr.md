---
tipo: feature
estado: vigente
actualizado: 2026-12-29
---
# Tiempos del flujo completo de PCR por malla

> Tiempo de punta a punta (extracción → Bronce → validación → remediación → Silver → Gold) de cada malla PCR en DEV, por paso, para comparar entre mallas y versiones. Emisiones (19-dic) completa; Cedidas (19-20 dic) en curso. Agregar aquí cada malla nueva (Reaseguros, Primas PCR).

## Cómo se registra
- Fuente: `emisiones-cedidas.sh dev estado` (CloudShell) y los eventos `niif17-log/1` de `/aws-glue/jobs/output`. Horas en Bogotá.
- Tiempo "sin esperas": se descuenta lo manual (revisión del freno del 20 %, relanzamientos). Si los casos corren en paralelo, cuenta el más lento.
- El detalle por tabla de la extracción de Emisiones sigue en [[tiempos-pcr-emisiones]]; la línea base de Cedidas en `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\02-primas-cedidas\README.md` (línea base) y [[optimizacion-pcr-cedidas]].

## Resumen por malla (DEV, periodo 202606, tope de 9 conexiones)
| Malla | Ejecución | Extracción | Hasta Silver | Hasta Gold (sin esperas) | Estado |
|---|---|---|---|---|---|
| Emisiones | `EMISIONES-202606-20261219T225836Z` (19-dic 12:58) | 2 h 51 min | 3 h 19 min | **3 h 27 min** | Gold cargado tras revisar el freno |
| Emisiones QA | `EMISIONES-202606-20261221T160016Z` (21-dic 11:00) | 3 h 29 min (123 de 123, fin 14:29:49) | 3 h 55 min (14:55:11) | no llegó: Gold Satélites `FAILED` por `ESQUEMA_INCOMPATIBLE` (15:03), PCR Vida y Generales `STOPPED` | malla `FAILED` a las 4 h 03 min; ver §Emisiones en QA |
| Emisiones QA, 2.ª | `EMISIONES-202606-20261221T213221Z` (21-dic 16:32:23), con los 3 Gold vacíos (primera carga) | 3 h 16 min (123 de 123, fin ~19:48) | 3 h 43 min (20:15:48) | **3 h 58 min** (fin 20:30:25), Gold `SUCCEEDED` en los 3 casos | malla `SUCCEEDED`; ver §Segunda ejecución en QA |
| Primas Cedidas QA | `PRIMAS-CEDIDAS-202606-20261222015641` (21-dic 20:56:41) | **~26 h 01 min** (20:59 a ~23:01 del 22-dic; `07_CATALOGOS` 2 min 01 s) | — | Gold SCD `SUCCEEDED` 23-dic 12:49 (19 min 37 s) por la copia `cedidasTemporal` | malla `FAILED` en validación por permiso (23:10); completada con la copia temporal `cedidasTemporal` (ejecución `6e7586f9-5961-4ec4-b17a-155d7ca303d8`, 23-dic 11:50); notificación/certificación sin validar |
| Primas Cedidas | `PRIMAS-CEDIDAS-202606-20261220034612` (19-dic 22:46) | **21 h 32 min** (fin 20-dic 20:18, `fecha_extraccion_fin`) | — | — | Gold cargado el 21-dic; la remediación original falló por Bronce compartido y se completó paso a paso |

Cedidas el 21-dic (pasos manuales, no comparables como tiempo de malla): crawler de Bronce 3 min (11:39-11:42), remediación 4 min 15 s (12:07-12:12), Silver 23 min 28 s (12:15-12:39), crawler de Silver ~1 min 30 s (12:44-12:45), Gold SCD 19 min 29 s (12:45-13:05), crawler de Gold ~1 min (13:45-13:46). Después de la extracción, el resto suma ~53 min de proceso. Detalle en [[pendientes]] §Estado del flujo Emisiones + Cedidas.

## Emisiones, por paso (19-dic)
| Tramo | Tiempo |
|---|---|
| Extracción, 123 de 123 tablas | 2 h 51 min (12:58:40 a ~15:49) |
| Crawler de Bronce | ~7 min (hasta 15:57:00) |
| Validación técnica (3 casos en paralelo) | 1 min 58 s (Satélites, el más lento) |
| Remediación (3 casos en paralelo) | 9 min 29 s (PCR Vida, el más lento) |
| Silver | Satélites 10 min 31 s, Generales 5 min 02 s, PCR Vida 4 min 22 s |
| Hasta Silver | 3 h 19 min (12:58:38 a 16:17:20) |
| Crawler de Silver | 4 min 49 s |
| Gold SCD (3 en paralelo) | 3 min 55 s (PCR Vida) |
| **Hasta Gold** | **3 h 27 min** (sin el crawler de Gold, no medido) |

- La extracción es el 83 % del total. Tablas más lentas: `oavdeudores` 45 min 14 s, `insuranceobjectdco` 31 min 55 s, `thirdpartymovementpolicy` 25 min 18 s, `direccion` 23 min 57 s (14 min 38 s de vigentes), `preagreement` 20 min 05 s, `prepolicy` 16 min 16 s (11 min 17 s de vigentes).
- Vigentes de meses anteriores: PCR Vida 1.517, Generales 377 (317 en Silver, las 60 de PYMES salen), Satélites 185.259; 3 h 30 min sumadas en 110 tablas, en paralelo.
- Gold: PCR Vida 3.704.665 activos; Generales 204.006 nuevos y 203.999 apagados; Satélites 206.954 nuevos y 206.418 apagados; cuadre contra Silver bien. El primer intento frenó por el 20 % (cambio de `NUMEROPOLIZAINPUT` en la fuente, causa sin validar) y la espera de la revisión llevó el reloj a 4 h 02 min.

## Emisiones en QA (21-dic)
`qa estado` 15:04 (hora de Bogotá), contra DEV 19-dic:

| Tramo | QA | DEV |
|---|---|---|
| Extracción, 123 tablas | **3 h 29 min** (11:00:20 a 14:29:49) | 2 h 51 min |
| Crawler de Bronce | ~4 min 30 s (hasta 14:34:20) | ~7 min |
| Validación técnica (el más lento) | 2 min 06 s (Satélites) | 1 min 58 s |
| Remediación (el más lento) | 10 min 05 s (PCR Vida) | 9 min 29 s |
| Silver | Satélites 10 min 23 s, Generales 4 min 58 s, PCR Vida 4 min 15 s | 10 min 31 s, 5 min 02 s, 4 min 22 s |
| Hasta Silver | **3 h 55 min** (hasta 14:55:11) | 3 h 19 min |
| Crawler de Silver | ~6 min 28 s (hasta 15:01:39) | 4 min 49 s |
| Gold SCD | Satélites `FAILED` a 1 min 52 s; PCR Vida y Generales `STOPPED` | 3 min 55 s |

- La diferencia de 36 min está en la extracción; los pasos siguientes tardan igual que en DEV. Tabla que más pesa: `pcr_vida/insuranceobjectdco` 1 h 36 min frente a 31 min 55 s. `thirdpartymovementpolicy` 25 min 19 s, igual a DEV.
- Gold Satélites: `ESQUEMA_INCOMPATIBLE` (`FECHAEMISION` y `FECHA_INCIAL_POL` string en Gold y timestamp en Silver; `UNIDAD_RIESGO` decimal(19,0) en Gold y string en Silver; `NRO_OPERACION_POL` string en Gold y decimal(19,0) en Silver; `IVA_COMIS_AGE` y `RETEICA_AGENTE` decimal(38,8) en Gold y decimal(38,10) en Silver). Causa sin validar; antecedente en DEV en [[pendientes]] (Gold del 19-dic, Satélites con tipos distintos).

### Avance de la extracción en QA
Fuente: `qa estado` 12:23 (`salida pegada en el chat; el archivo se sobrescribió y no se guardó`). 9 conexiones; tope del job 23-dic 11:00. Vigentes iguales a DEV (PCR Vida 1.517, Generales 377, Satélites 185.259), 33 tablas con vigentes, 1 h 38 min sumadas.

| Tabla | QA (total / vigentes) | DEV 19-dic |
|---|---|---|
| `emisiones_comun/prepolicy` | 18 min 52 s / 12 min 18 s | 16 min 16 s / 11 min 17 s |
| `generales/stps_agreementstaticdat` | 17 min 10 s / 1 min 11 s | sin dato |
| `pcr_vida/urvdeudores` | 16 min 27 s / 49 s | sin dato |
| `emisiones_comun/riskunitdco` | 13 min 33 s / 7 min 48 s | sin dato |
| `pcr_vida/insuranceobjectdco` | en curso, 57,8 min leyendo | 31 min 55 s (caso sin registrar) |

- En curso a las 12:23: `satelites/prethirdparty` 34,4 min, `generales/stpo_policyparticipationdco` 25,8 min.

Curva de QA (`PASO_FIN` de `extraer_tabla` en Logs Insights, flujo `eventos/EMISIONES/<job>/<run>`; ojo: la línea `SOURCE ... START=-1h` del editor recorta el rango, usar `-12h` o rango fijo):

| Minutos desde 11:00 | Terminan | Acumulado |
|---|---|---|
| 0-10 | 4 | 4 |
| 10-20 | 7 | 11 |
| 20-30 | 8 | 19 |
| 30-40 | 8 | 27 |
| 40-50 | 9 | 36 |
| 50-60 | 2 | 38 |
| 60-80 | 0 (9 conexiones en tablas grandes) | 38 |
| 80-90 | 2 | 40 |
| 90-100 | 9 (hasta 12:38) | 49 |

`qa estado` 12:42: 49 de 123; en curso solo `pcr_vida/insuranceobjectdco` (77,8 min) y `satelites/stte_thirdparty` (1,1 min). Nuevas lentas: `satelites/prethirdparty` 36 min 54 s (29 min 08 s vigentes), `generales/stpo_policyparticipationdco` 33 min 19 s (17.665.426 filas), `satelites/personanatural` 14 min 47 s. Vigentes en 42 tablas, 1 h 51 min sumadas.

`qa estado` 14:02: 101 de 123; en curso `pcr_vida/preagreement`, `satelites/popractiseguro`, `satelites/poaccpersonales` (3 tablas con 9 conexiones). Contra DEV 19-dic: `pcr_vida/insuranceobjectdco` **1 h 36 min** (vigentes 2 min 32 s, 3.704.700 filas) frente a 31 min 55 s; `oavdeudores` 33 min 47 s frente a 45 min 14 s; `satelites/direccion` 21 min 10 s (14 min 53 s vigentes) frente a 23 min 57 s (14 min 38 s); `prepolicy` 18 min 52 s frente a 16 min 16 s. Vigentes en 90 tablas, 3 h 30 min sumadas (DEV: 110 tablas, 3 h 30 min).

Por caso a las 12:38: Generales 21, Satélites 16, núcleo común 7, PCR Vida 5. Curva de DEV 19-dic: sin dato (pedir la misma consulta en DEV, 2026-12-19 12:55 a 16:00 hora de Bogotá).

### Segunda ejecución en QA (21-dic, desde 16:32)
`EMISIONES-202606-20261221T213221Z`, inicio 16:32:23 (hora de Bogotá); tope del job 23-dic 16:32. Mismas vigentes (PCR Vida 1.517, Generales 377, Satélites 185.259).

| Lectura | Tablas | Primera ejecución a la misma altura |
|---|---|---|
| 16:51 (18 min 43 s) | 11 de 123 | 11 a los 20 min |
| 17:58 (1 h 26 min) | 51 de 123 | ~40 (80-90 min) |

Resultado (`qa estado` 20:53): malla `SUCCEEDED`, 16:32:23 a 20:30:25.

| Tramo | QA 2.ª (21-dic 16:32 a 20:30) | QA 1.ª (21-dic 11:00 a 15:03) | DEV (19-dic 12:58 a 16:25) |
|---|---|---|---|
| Extracción, 123 tablas | **3 h 16 min** | 3 h 29 min | 2 h 51 min |
| Crawler de Bronce | ~7 min (19:48 a 19:55) | ~4 min 30 s | ~7 min |
| Validación técnica (el más lento) | 1 min 49 s (Satélites) | 2 min 06 s | 1 min 58 s |
| Remediación (el más lento) | 9 min 20 s (PCR Vida) | 10 min 05 s | 9 min 29 s |
| Silver | Satélites 10 min 35 s, Generales 4 min 59 s, PCR Vida 4 min 14 s | 10:23 / 4:58 / 4:15 | 10:31 / 5:02 / 4:22 |
| Hasta Silver | 3 h 43 min (20:15:48) | 3 h 55 min | 3 h 19 min |
| Crawler de Silver | ~4 min 46 s | ~6 min 28 s | 4 min 49 s |
| Gold SCD, primera carga | Satélites 1 min 56 s, Generales 1 min 44 s, PCR Vida 2 min 50 s | falló | 3 min 55 s |
| Crawler de Gold | ~7 min (20:23 a 20:30) | — | sin dato |
| **Malla** | **3 h 58 min** | `FAILED` a 4 h 03 min | 3 h 27 min |

- Contra DEV, la diferencia (31 min) sigue en la extracción; del Bronce al Gold, QA y DEV tardan casi igual. Tablas más lentas: `pcr_vida/insuranceobjectdco` 44 min 54 s, `oavdeudores` 42 min 18 s (1.ª 33 min 47 s, DEV 45 min 14 s), `pcr_vida/thirdpartymovementpolicy` 29 min 46 s (1.ª y DEV ~25 min), `satelites/openitemreference` 23 min 31 s. Vigentes en 109 tablas, 3 h 44 min sumadas.

- En curso a las 16:51: `pcr_vida/urvdeudores` 8 min, `generales/stps_agreementstaticdat`, `generales/insuranceobjectdco`, `satelites/insuranceobjectdco`, `emisiones_comun/policydco` (~1 min).
- 17:58, contra la primera ejecución: `pcr_vida/insuranceobjectdco` **44 min 54 s** (vigentes 2 min 29 s, 3.704.700 filas) frente a 1 h 36 min (DEV 31 min 55 s); `generales/stpo_policyparticipationdco` 7 min 25 s frente a 33 min 19 s; `satelites/prethirdparty` 15 min 00 s frente a 36 min 54 s; `urvdeudores` 18 min 57 s frente a 16 min 27 s; `prepolicy` 19 min 39 s frente a 18 min 52 s; `stps_agreementstaticdat` 21 min 44 s frente a 17 min 10 s. En curso: `oavdeudores` 12,7 min (1.ª 33 min 47 s), `satelites/stte_thirdparty`, `generales/stts_role`, `generales/prethirdparty` (4 tablas con 9 conexiones). Vigentes en 43 tablas, 1 h 31 min sumadas.
- 16:51, más lentas: `emisiones_comun/contextoperation` 7 min 09 s (4.115.931 filas), `generales/agregatedriskunit` 6 min 25 s, `satelites/stps_relationagreementpolicy` 6 min 13 s.

## Primas Cedidas, por fase (19-20 dic, en curso)
Las 15 fases van en serie. Noviembre = línea base del lote `20261126000946` (código anterior, 28 h 16 min).

| Fase | DEV 19-20 dic | Noviembre | Conexiones |
|---|---|---|---|
| Preparación de reutilizables | 2 min 50 s | — | — |
| `01_UNIVERSO` | 2 min 21 s | 2 min | 1 |
| `02_OPERACIONES` | **1 h 15 min** | 6 h 52 min (20 ventanas) | 1 (sin `lectura_paralela`) |
| `03A_GROUPINFO` | 41 min 36 s | 41 min | 9 |
| `03B_COMPONENT` | 1 h 50 min | 1 h 25 min | 9 |
| `03C_DETAIL` | 2 h 30 min | 2 h 24 min | 9 |
| `04A`, `04B`, `04D` | ~2 min cada una | 5 min las tres | 1 |
| `04C_PROPERTY` | **9 h 38 min** | 9 h 30 min | 9 |
| `05A` a `05C` | ~2 min cada una | 5 min las tres | 1 |
| `06A_COVERAGEDCO` | 1 h 22 min | 1 h 18 min | 9 |
| `06B_COBERTURA` | en curso | 5 h 51 min | 9 |

- Solo mejoró `02_OPERACIONES` (una lectura en vez de 20 ventanas). Las demás tardan como en noviembre porque leen la tabla completa y guardan ~1 %.
- `04C_PROPERTY`: 46 min 29 s solo en calcular mínimo y máximo de `ROD_ID` (una conexión), luego 9 partes que cerraron todas al final. Más de 8 h leyendo sin cortes ni `ORA-` en los logs de Spark: en DEV no se vio el corte de 2 h ([[oracle-acsele-pcr]]).

### Cedidas en QA (desde 21-dic 20:56)
`PRIMAS-CEDIDAS-202606-20261222015641`. `qa estado` 22-dic 08:03 (hora de Bogotá), 11 h 07 min:

| Fase | QA | DEV |
|---|---|---|
| Preparación de reutilizables | 2 min 47 s | 2 min 50 s |
| `01_UNIVERSO` | 2 min 10 s | 2 min 21 s |
| `02_OPERACIONES` | 1 h 19 min | 1 h 15 min |
| `03A_GROUPINFO` | 40 min 36 s | 41 min 36 s |
| `03B_COMPONENT` | 1 h 23 min | 1 h 50 min |
| `03C_DETAIL` | 2 h 03 min | 2 h 30 min |
| `04A`, `04B` | 1 min 54 s, 2 min 03 s | ~2 min cada una |
| `04C_PROPERTY` | **9 h 10 min** (02:46 a 11:56) | 9 h 38 min |
| `04D`, `05A`, `05B`, `05C` | ~2 min cada una | ~2 min cada una |
| `06A_COVERAGEDCO` | 1 h 23 min (12:10 a 13:34) | 1 h 22 min |
| `06B_COBERTURA` | **9 h 19 min** (13:38 a 22:57) | sin dato en DEV (noviembre 5 h 51 min) |
| Validación técnica (copia `cedidasTemporal`, 23-dic) | 1 min 36 s (11:55:04) | — |
| Remediación | 4 min 23 s (11:56:51) | 4 min 15 s |
| Silver | 23 min 35 s (12:01:48 a ~12:25:23) | 23 min 28 s |
| Crawler de Silver | ~4 min 44 s (hasta el inicio de Gold) | ~1 min 30 s (paso manual) |
| Gold SCD | 19 min 37 s (12:30:07 a ~12:49:44) | 19 min 29 s |

- Del Bronce al Gold, QA y DEV tardan casi igual (~55 min en QA desde la validación). La diferencia de Cedidas está toda en la extracción.

- QA llegó a `04C` 5 h 50 min después del inicio, ~30 min antes que DEV. `qa estado` 12:40: `06A` a las 15 h 14 min del inicio. Estimado (propuesta): `06A` hasta ~13:30; `06B` sin tiempo de DEV registrado; con noviembre (5 h 51 min) la extracción iría hasta ~19:30 y la malla hasta ~20:20 del 22-dic. `qa estado` 14:20: `06B` desde 13:38:45; con noviembre, hasta ~19:30.

### Cedidas en DEV con el código nuevo (desde 29-dic 17:21, hora de Bogotá)
`PRIMAS-CEDIDAS-202606-20261229222131`. `logcedidas` del 29-dic 23:39, 6 h 18 min, `RUNNING` en `04C_PROPERTY`. Contexto en [[cifras-cedidas-202606]].

| Fase | 29-dic | DEV 19-20 dic |
|---|---|---|
| Preparación de reutilizables | 2 min 58 s | 2 min 50 s |
| `01_UNIVERSO` | 1 min 40 s | 2 min 21 s |
| `02_OPERACIONES` | 1 h 23 min | 1 h 15 min |
| `03A_GROUPINFO` | 36 min 43 s | 41 min 36 s |
| `03B_COMPONENT` | 1 h 19 min 41 s | 1 h 50 min |
| `03C_DETAIL` | 2 h 14 min | 2 h 30 min |
| `04A_PARTICIPATION` | 1 min 59 s | ~2 min |
| `04B_THIRDPARTYROLE` | 1 min 46 s | ~2 min |
| `04C_PROPERTY` | en curso desde 23:19:26 | 9 h 38 min |

- 22:25: `ADVERTENCIA_SESION_CERCA_DEL_LIMITE_DBA` en `03C_DETAIL` (87,7 min, `TRABAJANDO`); la fase terminó `SUCCEEDED` en 2 h 14 min, sin evento de corte ni de reintento.
- `ConcurrentRunsExceededException` también al pasar de `04B` a `04C`; el reintento a los 60 s siguió.

## Propuestas para bajar Cedidas (sin aprobar)
1. Límites fijos de `lectura_paralela` en la configuración: quita el cálculo de mínimo y máximo (~46 min en `04C`; medir en `03A`-`06B`).
2. Cruce dentro de Oracle desde `CONTEXTOPERATION` del mes por la cadena de índices `IX_TIMESTAMP_STATUS` → `IX_RO_CXT01` → `ROGI_IX01` → `ROC_IX1` → `FK_ROD_ROC` → `IDX_ROPP_ID_NAME` (y `IX_COVDCO_OPK_DCOID`, `IX_COBERTURA_PK`), como hace `M2_PRIMAS_CEDIDAS.sql`; el semijoin en Spark se mantiene y las vigentes van aparte por llaves. Falta medir `clustering_factor` en `ALL_INDEXES` y una hora del mes en DEV.
3. `lectura_paralela` en `reinsuranceoperation` por `COR_ID` en 9 partes ([[pendientes]]).
