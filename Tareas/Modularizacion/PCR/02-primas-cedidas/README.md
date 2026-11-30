# Malla 2 de PCR: Primas Cedidas

Parte de [PCR](../README.md). Certifica Operaciones. Consulta base: `M2_PRIMAS_CEDIDAS.sql` (versión 1.5 del 2026-11-09, en `Docs\05-arquitectura\Reuniones\Extraccion\`). Entrega: 2026-12-05.

## Objetivo
El mismo de Emisiones, según el estándar de [Modularización](../../README.md): el componente sale con las cuatro cosas a la vez.
1. Código modular y limpio (hexagonal, sin comentarios, pruebas de caracterización, cobertura de 80 % o más).
2. Deuda técnica cerrada junto con su configuración (`cfg-datalake-niif-config-s3`, `cnf-mallas` y configuradora).
3. Observabilidad en tres niveles con un solo `ejecucion_id` de punta a punta.
4. Menos tiempo con las cifras iguales: **1,5 h como máximo** para la extracción completa.

Se da por terminado cuando cumple la lista de verificación de la sección 6 del estándar. El estado de cada punto está en el [plan del repo](plan-repo-pcr-cedidas.md#lista-de-verificación-del-estándar-sección-6).

## Alcance
- **Código:** repo `data-datalake-niif-pcr-cedidas-glue-job`, rama `quality` (commit `9adb82c`, del 2026-11-28). Dos scripts:
  - `src\jobs\extraccion_estandar_cedida.py` (312 líneas): la extracción de Oracle a Bronce.
  - `src\jobs\validacion_tecnica_cedidas.py` (1.088 líneas): la validación técnica.
- **Plan de trabajo del repo:** [plan-repo-pcr-cedidas.md](plan-repo-pcr-cedidas.md).
- **En DEV (medido el 2026-11-30, [salida](validaciones/salidas/medir-tiempos-cedidas-dev-20261130-195549.txt)):** seis jobs con "primas-cedidas" en el nombre, creados entre el 19 y el 28 nov fuera de la IaC: extracción (`niif-dev-extraccion-estandar-primas-cedidas`, G.2X × 10, conexión `datalake-dev-acsele-sop-connection`), validación técnica (sin corridas), Silver, y tres de diagnóstico o inventario.
- **Lo que corre en DEV no es el código de `quality`.** El job de extracción ejecuta `s3://niif-dev-assets/primas-cedidas/niif-dev-extraccion-estandar-primas-cedidas.py` (379 líneas, sha `59c1ebd928fb`). Jenkins publicó `quality` (312 líneas) en `glue-resources/pcr-cedidas/jobs/` el 28 nov, pero el job no apunta ahí. La validación técnica de DEV sí es idéntica a `quality` (sha `81e0f64a4e39`). La línea base es, por tanto, del script de DEV; las diferencias con `quality` salen en la sección 2 de la siguiente corrida del script.
- **Qué extrae:** las tablas de reaseguro de Acsel-e que la malla 1 no trae (`PREPRODUCT`, `REINSURANCEOPERATION` y sus tablas `GROUPINFO`, `COMPONENT`, `DETAIL` y `PROPERTY`, `RI_PARTICIPATION`, `THIRDPARTYROLE`, `PRETHIRDPARTY`, `STPS_AGREEMENTSTATICDAT`, `STAG_AGREEMENTVERSION`, `PREAGREEMENT`, `COVERAGEDCO`, `COBERTURA` y 3 catálogos). Reutiliza lo que deja Emisiones (`em_3`, `em_opr`, `em_pub_acu` y `em_st_cob`).
- **Fuente:** Oracle Acsel-e, la misma conexión de servicio de Emisiones (por confirmar en DEV con la sección 1 del script).

## Línea base (DEV, lote `20261126000946`, periodo 202606)
Es la única extracción completa que hay. Se tomó la última corrida exitosa de cada fase y ventana; las corridas se lanzaron a mano, una por una, entre el 26 y el 28 nov (no hay Step Function).

| Fase | Corridas | Minutos | DPU-hora | Tabla grande que lee |
|---|---|---|---|---|
| `01_UNIVERSO` | 1 | 2,2 | 0,6 | |
| `02_OPERACIONES` | 20 ventanas | **411,5** | 135,1 | `REINSURANCEOPERATION` (417 M), una vez por ventana |
| `03A_GROUPINFO` | 1 | 41,0 | 13,6 | `GROUPINFO` (442 M) |
| `03B_COMPONENT` | 1 | 85,3 | 28,4 | `COMPONENT` (643 M) |
| `03C_DETAIL` | 1 | **143,7** | 47,8 | `DETAIL` (819 M) |
| `04A`, `04B`, `04D` | 3 | 5,3 | 1,5 | |
| `04C_PROPERTY` | 1 | **570,4** | 190,0 | `PROPERTY` (6.195 M) |
| `05A` a `05C` | 3 | 5,1 | 1,5 | |
| `06A_COVERAGEDCO` | 1 | 77,8 | 25,9 | `COVERAGEDCO` (1.245 M) |
| `06B_COBERTURA` | 1 | **351,1** | 116,9 | `COBERTURA` (1.245 M) |
| `07_CATALOGOS` | 1 | 2,5 | 0,7 | |
| **Total** | 34 | **1.695,9 (28,3 h)** | **561,9** | |

- **De 03A a 07 son 21,4 h de corridas** (21,7 h de reloj, del 27 nov 06:20 al 28 nov 04:04 UTC): son las "casi 20 horas". Las fases 01 y 02 suman otras 6,9 h.
- **Meta: 1,5 h.** Hay que bajar el tiempo unas 19 veces. Emisiones gasta 42,9 DPU-hora; Cedidas, 561,9.
- **Seis fases ponen el 97 % del tiempo** (`04C`, `02`, `06B`, `03C`, `03B` y `06A`), y son justo las que leen las tablas de 400 a 6.200 millones de filas. Coincide con la hipótesis de abajo, pero falta confirmar qué método de lectura usó cada fase (sección 8 del script).
- **Hubo 24 corridas fuera de la cadena** (fallidas, detenidas o repetidas): 260 min y 83,5 DPU-hora.
- *Por explicar:* una primera vuelta de las fases 03 a 06 (26-27 nov, de madrugada) fue mucho más rápida que la que quedó (`03C` 23,7 contra 143,7 min, `04C` 2,2 contra 570,4, `06A` 21,7 contra 77,8). Entre las dos hubo una prueba `03A_GROUPINFO_COMPLETO_TEST`. *Hipótesis:* la segunda vuelta cambió a lectura completa o a otro universo. Lo confirman los archivos de control y la diferencia del script.

## Cómo corre (verificado en el código)
Es distinto de Emisiones: **cada corrida del job ejecuta una sola fase** (argumento `--FASE`) y, en la fase 2, una sola ventana (`--VENTANA_ID`). Una extracción completa son 15 fases y, por lo tanto, muchas corridas de Glue.

| Fase | Qué lee de Oracle | Cómo |
|---|---|---|
| `01_UNIVERSO` | `PREPRODUCT` | Tabla completa y filtro en Spark con el universo de Emisiones |
| `02_OPERACIONES` | `REINSURANCEOPERATION` | Una corrida por ventana: `WHERE MOD(ABS(COR_ID), total) = ventana`, sin filtro de periodo; el cruce con el universo se hace en Spark |
| `03A` a `03C` | `GROUPINFO` → `COMPONENT` → `DETAIL` | Por llaves de la fase anterior (ver abajo) |
| `04A` a `04D` | `RI_PARTICIPATION`, `THIRDPARTYROLE`, `PROPERTY`, `PRETHIRDPARTY` | Por llaves del detalle |
| `05A` a `05C` | Acuerdo, versión y `PREAGREEMENT` | Por llaves de `em_pub_acu` y de la versión |
| `06A` y `06B` | `COVERAGEDCO` y `COBERTURA` | Por llaves: operaciones que no son de Satélites |
| `07_CATALOGOS` | `RI_REINSURANCECONTRACT`, `REASEGURADOR`, `STRI_REINSURANCEKIND` | Tablas completas |

**Lectura por llaves** (`oracle_read_by_keys`, `:120-171`): hasta 5.000 llaves, un `IN` en grupos de 900; con más llaves, **lee la tabla completa** en 20 particiones por defecto y filtra en Spark. Las tablas que pasan por ahí son grandes (estadísticas del 23 nov, [consulta2-tamanos.xlsx](../01-emisiones/validaciones/salidas/consulta2-tamanos.xlsx)):

| Tabla | Filas en Oracle |
|---|---|
| `REINSURANCEOPERATIONPROPERTY` | 6.195 M |
| `COVERAGEDCO` y `COBERTURA` | 1.245 M cada una |
| `REINSURANCEOPERATIONDETAIL` | 819 M |
| `REINSURANCEOPERATIONCOMPONENT` | 643 M |
| `REINSURANCEOPERATIONGROUPINFO` | 442 M |
| `REINSURANCEOPERATION` | 417 M |

*Hipótesis por medir:* si el universo del periodo pasa de 5.000 llaves, esas fases leen las tablas completas, y eso es lo que pone el tiempo. La sección 8 del script de medición dice qué método usó cada fase (`IN_KEYS` o `FULL_JDBC_PARTITIONED_SEMI_JOIN`) y con cuántas llaves.

## Qué hace lento al job (verificado en el código)
| Hallazgo | Dónde |
|---|---|
| Con más de 5.000 llaves se lee la tabla completa, aunque la columna de cruce tiene índice en Oracle (`ROGI_IX01`, `ROC_IX1`, `FK_ROD_ROC`, `IDX_ROPP_ID_NAME`, `FK_COD_COR`, `IX_COBERTURA_PK`) | `:161-164` |
| La lectura completa abre **20 particiones por defecto**, es decir, hasta 20 sesiones a la vez contra Oracle. En Emisiones el tope medido es 9 y la regla es una sola conexión de servicio con el pool controlado por nosotros | `:98-103` |
| Antes de la lectura completa hace un `MIN`/`MAX` de la columna sobre toda la tabla | `:78-92` |
| La fase 2 recorre `REINSURANCEOPERATION` completa en cada ventana (`MOD(ABS(COR_ID))` no usa el índice `IX_RO_CXT01`) | `:48-63`, `:233-240` |
| Cada fase es una corrida de Glue aparte: arranque del clúster y lectura del Bronce de Emisiones en cada una | `:206-224` |
| Se escribe el parquet y se vuelve a leer para contar | `:189-195` |

## Hallazgos de diseño (verificados en el código)
- **La validación técnica no puede leer lo que deja la extracción.** La validación exige `parametros_extraccion.json` con `estado_extraccion = SUCCESS`, `lote_cargue_id` y `datasets_extraidos` (`validacion_tecnica_cedidas.py:445-459`). La extracción deja otro archivo por fase (`salida.control_fase`, con `estado`, `fase` y `datasets`; `:305-311`). En el repo ningún job escribe el archivo que espera la validación. *Por confirmar en DEV* (sección 10 del script) si otra pieza lo arma.
- **Las tablas `em_*` no las produce ningún job de Emisiones.** `em_3`, `em_opr`, `em_pub_acu` y `em_st_cob` son tablas intermedias de `M1_EMISIONES.sql` (esquema `acsele_alfa_bi` en Oracle). El job de extracción de Emisiones escribe las tablas crudas de Acsel-e, y ningún job de Glue de los repos escribe `em_*` ni el archivo `READY`. Cedidas falla al arrancar si no existen (`:212-220`), en cualquier fase. *Por confirmar en DEV* (sección 9) qué hay en esa ruta y cuándo se escribió.
- **No hay IaC ni configuración versionada de la malla.** La IaC del 18 nov no tiene el job ni una Step Function de Cedidas, `cfg-datalake-niif-config-s3` no tiene su JSON y la configuradora no maneja la malla. La definición de los jobs de DEV no sale de la IaC (el script sí lo publica Jenkins en `glue-resources/pcr-cedidas`).
- **La validación técnica es una copia** de `validacion_tecnica_emisiones.py` con dos diferencias de fondo: la lectura recursiva de lotes queda fija en `true` y agrega un bloque que materializa los fallos por tabla.
- **Siempre termina en `SUCCESS`**: no hay manejo de errores ni estados intermedios; los logs son `print` sin el contrato `niif17-log/1` y sin `ejecucion_id` de punta a punta (`ID_EJECUCION` llega por argumento y no se valida).
- **Calidad:** Spark y Glue se crean al importar (no se puede probar), varias sentencias por línea, una función sin uso (`semi`, `:65-67`), valores fijos en el código (5.000, 900, 20, 20.000, 500.000 y el driver), sin `tests/` (el `tox.ini` corre una carpeta que no existe, con cobertura mínima 0), `Dockerfile` y `tox.init` vacíos, y el README describe otros archivos y otras tablas (`ANP_*`, `PRV_*`).

## Validaciones
| Script (`validaciones\scripts\`) | Dónde corre | Salida (`validaciones\salidas\`) | Resultado |
|---|---|---|---|
| `medir-tiempos-cedidas-dev.sh` (1.ª corrida) | CloudShell de DEV | `medir-tiempos-cedidas-dev-20261130-195549.txt` | Secciones 1 a 4 completas: jobs, scripts, 59 corridas de extracción y tiempo por fase (línea base de arriba). **Se cortó en la sección 5** (corridas sin fase); faltan las secciones 5 a 10. El script ya está corregido. Un error de la sección 3 dejó ver 4 dígitos de la cuenta; se taparon en la salida y el script ahora oculta la cuenta antes de recortar |
| `medir-tiempos-cedidas-dev.sh` (2.ª corrida) | CloudShell de DEV | Pendiente | Trae lo que faltó: Step Function, configuración, método de lectura y llaves por fase, `READY` y `em_*`, el archivo de la validación y la diferencia entre el script de DEV y `quality` |

`medir-tiempos-cedidas-dev.sh` es de solo lectura: no lanza ningún job. Lee lo que ya existe en DEV:
1. Los jobs con "cedid" en el nombre: script, tamaño del clúster, conexión y argumentos por defecto.
2. Si el script desplegado es el de `quality` (huella sha256, sin importar el nombre del archivo) y, si no lo es, su diferencia con lo que publicó Jenkins.
3. Las últimas 1.000 corridas de cada job: estado, minutos, DPU-hora, fase, ventana, periodo y lote.
4. Tiempo por fase (mínimo, mediana, máximo y suma).
5. Tiempo por lote: reloj de punta a punta, suma de corridas y DPU-hora, y la cadena completa (última corrida exitosa de cada fase y ventana).
6. Las Step Functions de la malla (por nombre o porque su definición llama un job de Cedidas), sus estados y el tiempo de cada estado.
7. La configuración usada, completa.
8. Filas, método de lectura y número de llaves por fase, desde los archivos de control.
9. El `READY` y las tablas `em_*` de Emisiones que lee la malla.
10. El archivo que espera la validación técnica.

Cómo correrlo:
```
bash medir-tiempos-cedidas-dev.sh
```
Deja `medir-tiempos-cedidas-dev-<fecha>.txt` en la carpeta donde se corre. Ese archivo se copia a `validaciones\salidas\`. La salida oculta los números de cuenta y las IP; las claves de la conexión no se leen.

## Registro de tiempos
Igual que en Emisiones: cada medición va a `tiempos\registro-tiempos.csv`, con el mismo encabezado, para que el gráfico de la entrega sirva para las dos mallas. Niveles: `job`, `fase` y `tabla`. En Cedidas, la columna `caso` lleva la fase (`01_UNIVERSO`, `02_OPERACIONES`…), porque la malla no tiene casos. Ya tiene la línea base del lote `20261126000946`: una fila por fase y dos del job (`suma_corridas`, 1.695,9 min, y `reloj_manual_con_esperas`, 2.806 min, que incluye las esperas entre corridas lanzadas a mano).

## Carpetas
La misma estructura de [Emisiones](../01-emisiones/README.md):
```
02-primas-cedidas\
├── README.md                      este documento: alcance, hallazgos y validaciones
├── plan-repo-pcr-cedidas.md       plan del repo, punto por punto contra el estándar
├── tiempos\
│   └── registro-tiempos.csv       tiempos de cada medición (fuente del gráfico)
└── validaciones\
    ├── scripts\                   scripts y consultas de solo lectura
    ├── salidas\                   lo que devolvió cada script, con su nombre y la fecha
    └── paquete\                   zip del código para las pruebas en DEV
```
Los documentos de análisis que tiene Emisiones (`analisis-sql-pivote.md`, `diseno-modular-extraccion.md`, `optimizaciones-oracle.md`) se crean aquí cuando haya con qué llenarlos: la medición de DEV y el diseño del paso 1.

## Siguientes pasos
1. ~~Medir en DEV las corridas que ya existen.~~ **Hecho (2026-11-30):** línea base de 28,3 h y 561,9 DPU-hora.
2. Volver a correr `medir-tiempos-cedidas-dev.sh` (corregido) para traer las secciones 5 a 10 y la diferencia entre el script de DEV y `quality`.
3. Con eso, ajustar el [plan del repo](plan-repo-pcr-cedidas.md) y empezar el paso 1 (código modular) con la orden del usuario. Antes hay que decidir qué versión es la base: la de `quality` o la que corre en DEV.
