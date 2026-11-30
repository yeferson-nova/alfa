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
- **En DEV (visto en CloudTrail, sin medir todavía):** hay tres jobs con "primas-cedidas" en el nombre: `niif-dev-extraccion-estandar-primas-cedidas` (modificado el 22 nov), `niif-dev-diagnostico-oracle-primas-cedidas` (24 nov) y `niif-dev-inventario-primas-cedidas` (19 nov). Los tres los modificó un usuario con rol SSO (consola o CLI), no el pipeline. El 20 nov hubo además una corrida fallida del job de Emisiones con `primas-cedidas/config_extraccion_primas_cedidas.json`.
- **Qué extrae:** las tablas de reaseguro de Acsel-e que la malla 1 no trae (`PREPRODUCT`, `REINSURANCEOPERATION` y sus tablas `GROUPINFO`, `COMPONENT`, `DETAIL` y `PROPERTY`, `RI_PARTICIPATION`, `THIRDPARTYROLE`, `PRETHIRDPARTY`, `STPS_AGREEMENTSTATICDAT`, `STAG_AGREEMENTVERSION`, `PREAGREEMENT`, `COVERAGEDCO`, `COBERTURA` y 3 catálogos). Reutiliza lo que deja Emisiones (`em_3`, `em_opr`, `em_pub_acu` y `em_st_cob`).
- **Fuente:** Oracle Acsel-e, la misma conexión de servicio de Emisiones (por confirmar en DEV con la sección 1 del script).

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
| `medir-tiempos-cedidas-dev.sh` | CloudShell de DEV | `medir-tiempos-cedidas-dev-<fecha>.txt` | Pendiente de correr |

`medir-tiempos-cedidas-dev.sh` es de solo lectura: no lanza ningún job. Lee lo que ya existe en DEV:
1. Los jobs con "cedid" en el nombre: script, tamaño del clúster, conexión y argumentos por defecto.
2. Si el script desplegado es el de `quality` (huella sha256).
3. Las últimas 1.000 corridas de cada job: estado, minutos, DPU-hora, fase, ventana, periodo y lote.
4. Tiempo por fase (mínimo, mediana, máximo y suma).
5. Tiempo por lote: reloj de punta a punta, suma de corridas y DPU-hora.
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
Igual que en Emisiones: cada medición va a `tiempos\registro-tiempos.csv` (por job, por fase y por tabla) cuando exista la línea base.

## Siguientes pasos
1. Correr `medir-tiempos-cedidas-dev.sh` en DEV y guardar la salida. Con eso se fija la línea base y se confirman o descartan las hipótesis de arriba.
2. Con la salida, ajustar el [plan del repo](plan-repo-pcr-cedidas.md) y empezar el paso 1 (código modular) con la orden del usuario. La meta de tiempo ya está fijada: 1,5 h.
