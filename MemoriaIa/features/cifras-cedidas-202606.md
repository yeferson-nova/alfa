---
tipo: feature
estado: vigente
actualizado: 2026-12-29
---
# Corrección de cifras de Primas Cedidas 202606: código, configuración y estado en DEV

> Qué se cambió para que Cedidas dé lo certificado, en qué commit, qué cifra debe dar el Gold y qué falta para probarlo en DEV. Reglas y datos de negocio en [[datos-negocio-pcr]]; aquí solo el cambio.

## Causas y corrección (`alfa-repos`, rama `feature/pcr-optimizacion`)
| Causa | Efecto en las cifras | Corrección | Commit |
|---|---|---|---|
| B. El ramo salía de la cobertura (`pc_8`), por operación | La prima se repetía en cada ramo | `pc_8g`: ramo por grupo de reaseguro (`GROUPID` → `RI_REINSURANCEGROUP.REKIND_ID` → `STRI_REINSURANCEKIND`); `pc_12` lo usa. `validar_ramo_grupo` (`SPC-DAT-002`) detiene si un grupo no tiene un ramo único | `78b4d23` |
| E. MI HOGAR SEGURO (ramo 25) no existe en el catálogo | No llegaba al Gold | Lo resuelve la misma regla del grupo | `78b4d23` |
| F. `distinct` sin identificador del detalle | Borraba primas de igual valor (−132.293.019,24 en INCENDIO) | Se distingue por detalle | `78b4d23` |
| Gold: una fila por propiedad | Duplicaba al repetir la carga | Una fila por `reinsuranceoperationdetailid` (llave única del SCD), con prima, comisión, depósito, interés y retención en columnas. `validar_llave_unica` (`SPC-DAT-003`) | `958c219` |
| Gold ya cargado con el formato anterior | No tiene la llave nueva | `politica_formato_anterior` en `standard_scd`: respalda en `gold/GOLD/respaldo_scd/scd_primas_cedidas/lote_cargue_id=<lote>/`, compara conteos y carga desde cero. Si falla la copia (`SCD-RES-001`) no toca el Gold. Activa solo en Cedidas | `958c219` |
| C. `universo` comparaba con `--FECHA_INICIO` (hora de la ejecución) | Todo salía `VIGENTE` | Primer día de `--PERIODO_NEGOCIO` (`month_window`, `ceded_silver/domain/rules.py`) | `65b26e1` |

- Se aparta del `M2` por decisión del usuario en dos puntos: ramo por grupo de reaseguro y una fila por detalle.
- La causa A (operaciones de meses anteriores) no es error: son las `VIGENTE`, que el certificado no trae.
- Extracción: 18 tablas; la nueva es `RI_REINSURANCEGROUP`, y `REKIND_ID` se agregó a `STRI_REINSURANCEKIND`.
- Pruebas en Docker, en verde: Silver 326 (94 %), extracción 793, job del SCD, remediación y validación 707.

## Configuración
- Filas de `cnf-mallas` de Cedidas (`EXTRACCION`, `SILVER`, `VALIDACION`, `SCD`): commit `7d4a831`. Vigilante apagado en DynamoDB y S3 (`c18f1e8`). Van en [[db-datalake-niif-upload-dynamo]].
- `2d60e55` borra 8 archivos viejos de `changes/emisiones` (6 filas de Cedidas y las programaciones de Emisiones y Cedidas). `1641bc1` solo los trae a la rama para poder borrarlos: no se envía.
- Conexión en PRD: el JSON lleva `datalake-{env}-acsele-sop-connection` y el pipeline lo cambia en `main` por `datalake-prd-acsele-prd-connection`. No se escribe el nombre de PRD en el JSON.

## Cifra que debe dar el Gold (202606, sin Pymes)
| Universo | Prima cedida |
|---|---:|
| `MES` | 38.180.329.361,24 |
| `VIGENTE` | 4.242.965.488,25 |
| **Total** | **42.423.294.849,49** |

- `MES` contra el certificado (38.180.458.931,44): −129.570,20, todo en VIDA DEUDORES. Oracle da lo mismo que el flujo; no se corrige en código y falta la respuesta de Julio.
- Gold de DEV antes del cambio: 48.006.105.479,05.
- Comisión, depósito, interés y retención: sin comprobar en Oracle.

## Estado en DEV (2026-12-29, `dev verificar` de las 15:25, hora de Bogotá)
- Comprobado: las 6 filas de Cedidas iguales al repo; paquetes y scripts de Cedidas y del SCD con la huella esperada (Silver `12ed4d5119ee7f45`, con `universo`); el usuario de `datalake-dev-acsele-sop-connection` lee las 18 tablas con sus columnas (sesión de Glue).
- 3 FALTA:
  - Permiso del Silver sobre la raíz del Bronce de Cedidas: falso negado del `verificar` (simula la raíz; la ruta real por tabla sale OK). Falta corregir el `.sh`.
  - Configuradora `0c3a5c726dfb7fb1` (35 archivos): igual al `develop` corporativo, agrega Reaseguros y Primas PCR; no toca los archivos de Cedidas.
  - `standard_remediation` `a339d9426b53c5d9` (esperado `c4f82dbd0287b2a6`): no está en nuestro Git; autor sin validar. Cambian `application/remediate.py` y `domain/availability.py`: lee solo la carpeta del lote (`lot_read_uri`) y omite la tabla si no hay lotes por recuperar. Probado en Docker (29-dic): con dos lotes o dos periodos en la tabla la nuestra falla con `Conflicting directory structures` y la de DEV no; pruebas de remediación y arquitectura con el código de DEV: 357 en verde y 1 distinta (`recuperacion_con_datos_nuevos_y_nada_que_copiar`: antes `IndexError`, ahora sigue). No impide lanzar Cedidas. Falta traerla a nuestra rama para no pisarla.
- Lote viejo `20261220034612` (17 tablas, 38 objetos, 1.561,6 MB): se descartó la prueba rápida sobre ese lote; el usuario eligió el flujo normal completo y el lote se respaldó y se quitó el 29-dic (sección siguiente).
- **La malla no se ha ejecutado con el código nuevo: las cifras del Gold siguen sin comprobar.**

## Ejecución en DEV por el flujo normal (2026-12-29, decisión del usuario)
- Objetivo: lanzar Cedidas como en PRD (programación → manager → configuradora → Step Function), ver qué falla, corregir y repetir igual en QA; QA y PRD solo difieren en conexión, usuario de Oracle y SES.
- 15:48 (Bogotá): `reparar lotes-propios-cedidas aplicar`. 38 objetos respaldados en `s3://alfa-datalake-dev-bronce/respaldo_lotes_cedidas/20261229T204840Z/` (inventario en `inventario.json`); Bronce de Cedidas en 0, como PRD.
- 15:50: `reprogramar PRIMAS_CEDIDAS 2026-12-29T16:20 aplicar`. Horario `niif-dev-primas-cedidas-202606-20261229-1620` ENABLED, `scheduleEstado` PROGRAMADO. Respaldo `respaldo-prg-programaciones-dev-primas_cedidas-20261229T205023Z.json` en CloudShell.
- 17:12: la DBA dio `SELECT` sobre `V_$SESSION`, `V_$SQL` y `V_$SESSION_LONGOPS` a `DATALAKE_ACSELE_SOP` (ACSSOP, 29-dic 14:41). `operar ... dev vigilante permiso`: OK (3 vistas, 3 permisos directos de SYS, consulta del vigilante ve su sesión).
- 17:21: ejecución `PRIMAS-CEDIDAS-202606-20261229222131` con `ruta_base_silver` en la fila (sin `ADVERTENCIA_RUTA_SILVER_DERIVADA`) y vigilante prendido solo en DEV (`vigilante cedidas 30`; el repo estaba entonces en `false`, hoy en `true`). Fase 02: `VIGILANCIA_ACTIVIDAD_INICIADA` con `sesiones_vigilancia: 1` y `ACTIVIDAD_TABLA` `TRABAJANDO` en `reinsuranceoperation` (sesión `NIIF...` ubicada, `avance_lectura_oracle` subiendo, `tareas_activas` 1 y `tareas_terminadas` fijas en 144: el patrón del 23-dic, pero Oracle avanza). `filas_oracle` es `V$SQL.ROWS_PROCESSED` acumulado del cursor, no las filas de esta lectura.
- `ConcurrentRunsExceededException` al pasar de 01 a 02: la Step Function lo reintenta a los 60 s (2 intentos) y siguió.
- `standard_remediation` de DEV (subido el 29-dic 14:08) no está en nuestro Git: traerlo a la rama antes de desplegar en QA.
- PRD, sin cerrar: `SELECT` de `DATALAKE_ACSELE_PRD` sobre las 9 tablas de Cedidas que Emisiones no lee (`REASEGURADOR`, `REINSURANCEOPERATION*` x5, `RI_PARTICIPATION`, `RI_REINSURANCECONTRACT`, `RI_REINSURANCEGROUP`); cargar DynamoDB en `main` solo con `DOMAIN=cedidas`.

## Falta
- [ ] Traer a la rama el cambio de `standard_remediation` de DEV, cuando se confirme su origen.
- [ ] Revisar con `logcedidas dev 2026-12-29T16:00` la ejecución programada a las 16:20, corregir lo que falle y comparar el Gold con la tabla de arriba.
- [ ] QA después de DEV. En PRD, confirmar el `SELECT` sobre `RI_REINSURANCEGROUP` con el usuario de su conexión.

Relacionado: [[datos-negocio-pcr]] · [[comandos-verificar-reparar-pcr]] · [[pendientes]] · `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\Cifras\cifras-certificadas-primas-cedidas-202606.md`
