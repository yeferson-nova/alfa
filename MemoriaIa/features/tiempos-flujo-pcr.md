---
tipo: feature
estado: vigente
actualizado: 2026-12-20
---
# Tiempos del flujo completo de PCR por malla

> Tiempo de punta a punta (extracción → Bronce → validación → remediación → Silver → Gold) de cada malla PCR en DEV, por paso, para comparar entre mallas y versiones. Emisiones (19-dic) completa; Cedidas (19-20 dic) en curso. Agregar aquí cada malla nueva (Reaseguros, Primas PCR).

## Cómo se registra
- Fuente: `verificar-despliegue-emisiones-cedidas.sh dev estado` (CloudShell) y los eventos `niif17-log/1` de `/aws-glue/jobs/output`. Horas en Bogotá.
- Tiempo "sin esperas": se descuenta lo manual (revisión del freno del 20 %, relanzamientos). Si los casos corren en paralelo, cuenta el más lento.
- El detalle por tabla de la extracción de Emisiones sigue en [[tiempos-pcr-emisiones]]; la línea base de Cedidas en `Tareas\Modularizacion\PCR\02-primas-cedidas\README.md` (línea base) y [[optimizacion-pcr-cedidas]].

## Resumen por malla (DEV, periodo 202606, tope de 9 conexiones)
| Malla | Ejecución | Extracción | Hasta Silver | Hasta Gold (sin esperas) | Estado |
|---|---|---|---|---|---|
| Emisiones | `EMISIONES-202606-20261219T225836Z` (19-dic 12:58) | 2 h 51 min | 3 h 19 min | **3 h 27 min** | Gold cargado tras revisar el freno |
| Primas Cedidas | `PRIMAS-CEDIDAS-202606-20261220034612` (19-dic 22:46) | en curso (más de 19 h 15 min) | — | — | en `06B_COBERTURA` a las 18:01 del 20-dic |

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

## Primas Cedidas, por fase (19-20 dic, en curso)
Las 15 fases van en serie. Noviembre = línea base del lote `20261126000946` (código anterior, 28 h 16 min).

| Fase | Ahora | Noviembre | Conexiones |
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

## Propuestas para bajar Cedidas (sin aprobar)
1. Límites fijos de `lectura_paralela` en la configuración: quita el cálculo de mínimo y máximo (~46 min en `04C`; medir en `03A`-`06B`).
2. Cruce dentro de Oracle desde `CONTEXTOPERATION` del mes por la cadena de índices `IX_TIMESTAMP_STATUS` → `IX_RO_CXT01` → `ROGI_IX01` → `ROC_IX1` → `FK_ROD_ROC` → `IDX_ROPP_ID_NAME` (y `IX_COVDCO_OPK_DCOID`, `IX_COBERTURA_PK`), como hace `M2_PRIMAS_CEDIDAS.sql`; el semijoin en Spark se mantiene y las vigentes van aparte por llaves. Falta medir `clustering_factor` en `ALL_INDEXES` y una hora del mes en DEV.
3. `lectura_paralela` en `reinsuranceoperation` por `COR_ID` en 9 partes ([[pendientes]]).
