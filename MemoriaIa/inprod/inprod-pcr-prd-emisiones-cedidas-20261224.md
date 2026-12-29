---
tipo: inprod
estado: vigente
actualizado: 2026-12-28
---
# PRD 202606: Emisiones y Cedidas en el paso a PRD del 23 y 24 de diciembre

> Resultado comprobado con logs de PRD (sesión de validación del 28-dic). **Emisiones:** el 23-dic falló por un falso positivo del vigilante; el 24-dic, con el vigilante apagado, terminó bien de punta a punta (Bronce, Silver, Gold y certificación), pero el correo no salió porque en PRD no existe el configuration set de SES. **Cedidas:** el 24-dic falló a los 6 min por una conexión de Glue que no existe en PRD. Las 6 correcciones para el próximo paso a PRD están al final.

Era un paso a PRD para pruebas de las áreas usuarias, no una salida al aire. Herramienta: `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\pasoPRD\operar-emisiones-cedidas.sh` (huella en PRD `c72f784e698c13d6`; actual `13c43b3bbf208331`; en PRD borran el `.sh` y hay que subirlo en cada sesión). Evidencia en `pasoPRD\salidas\`: `val-prd-20261224T164059Z`, `val-prd-20261228T210459Z` (bloque 2b con historia y log de cada job), `logcedidas-prd-20261228T212417Z` y `extra-prd-20261228T212952Z`. Todas las horas son de Bogotá. Relacionado: [[datos-negocio-pcr]], [[data-datalake-niif-pcr-emisiones-glue-job]], [[optimizacion-pcr-cedidas]], [[inprod-emisiones-firewall-oracle-20261207]], [[job-notificacion-ses]], [[cambios-cnf-mallas]].

## 1. Emisiones, 23-dic 22:00: falso positivo del vigilante
- **Tabla:** `acsele_alfa/prepolicy` (caso `emisiones_comun`, fase 3, etiqueta `NIIF153E60E0C5F2`). Oracle leía (`direct path read`, de 3,9 M a 11,6 M filas leídas).
- **Qué pasó:** al terminar la lectura, Oracle cierra la sesión, pero Spark sigue escribiendo con 1 tarea activa (`tareas_activas: 1`). Las tareas terminadas no suben, así que `_without_session` (`activity_watch.py:190-197`) suma revisiones `SIN_SESION` y `_exhausted` (199-200) cancela a las 5 revisiones de 60 s. Canceló a los 15,7, 16,0 y 17,5 min. La extracción toma la cancelación como conexión perdida: 3 intentos, luego `ERROR_REINTENTOS_AGOTADOS_ORACLE` y `ADVERTENCIA_EXTRACCION_DETENIDA`.
- **Prueba de que es falso positivo:** sin vigilante (24-dic) la tabla tardó 17,2 min (1.032 s, 4.115.660 filas) y terminó bien.
- **Qué hacía Spark (comprobado con tiempos):** el 24-dic `prepolicy` leyó y escribió en 6,4 min y luego pasó 10,7 min en el paso de vigentes (`VIGENTES_AGREGADAS`, 38 lotes, 187.153 operaciones; `_add_current_rows`, `extract_table.py:118-128`: une las consultas por lote en `read.sessions` o 1 partición, cruza contra el Parquet escrito y agrega). El 23-dic la sesión desapareció entre los 4,6 y los 10,2 min de cada intento y Spark quedó con 1 tarea activa y 75 terminadas sin subir (75, 150 y 225 en los 3 intentos). La cancelación cayó en vigentes. Qué hace la tarea minuto a minuto: sin validar.
- **No era solo `prepolicy`:** el 24-dic, 9 de 97 tablas pasaron más de 5 min en vigentes: `direccion` 14,6; `prepolicy` 10,7; `stte_thirdpartyaddressbook` 6,8; `personanatural` 6,8; `stte_thirdparty` 6,7; `riskunitdco` 6,4; `policydco` 6,1; `eventdco` 5,7; `agregatedpolicy` 5,1. Todas podían caer en el mismo falso positivo.
- **Por qué no se vio antes:** en DEV el vigilante nunca vigiló Oracle (falta el permiso sobre `V_$SESSION`, `ORA-00942`, se apaga solo; validado 2026-12-19). QA: sin validar. PRD fue el primer ambiente con el permiso (otorgado el 23-dic 16:05).

### Otros problemas del vigilante (revisión del código, 28-dic)
1. **Spark solo, sin Oracle (la causa):** `_without_session` (190-197) y la rama `QUIETA` (183-184) solo cuentan como avance que suban las tareas terminadas. Una etapa de 1 tarea larga (vigentes, cruce, escritura) se ve "quieta".
2. **Avance contra el máximo, no contra la revisión anterior:** `last_rows`, `last_read_progress` y `last_completed` guardan el máximo (174, 181-182). En un reintento o en otra consulta de la misma tabla, las filas arrancan en 0 y no cuentan como avance hasta pasar el máximo anterior; solo salva `sesiones_trabajando > 0`. Si Oracle espera en `SQL*Net message from client` (Idle, se vio en la revisión 5 del 23-dic), el reintento puede cancelarse en plena lectura.
3. **No se reinicia tras cancelar:** hay un solo `TableWatch` por tabla para todos los intentos (`run_phases.py:63`, el reintento va dentro de `_extract`). Tras cancelar, `still_checks` queda en el tope y `seen` en verdadero: si en la pausa del reintento (30 y 60 s) o al abrir la conexión una revisión no ve sesión, cancela otra vez el intento nuevo. El 23-dic no pasó; queda latente.
4. **La cancelación se reporta como conexión perdida:** `ADVERTENCIA_REINTENTO_CONEXION_ORACLE` ("Se perdio la conexion con Oracle") y al final `ERROR_REINTENTOS_AGOTADOS_ORACLE`. Manda el diagnóstico a Oracle y a la DBA cuando la causa es el vigilante.
5. **Una tabla tumba toda la extracción:** al agotar los reintentos de `prepolicy`, la parada temprana canceló tablas en curso de otros casos (`openitemreference` de Generales, `aseguradovida` y `prethirdparty` de Satélites, `insuranceobject` de PCR Vida). Se perdieron 1 h 15 min de G.2X x10.
6. **Riesgo del arreglo simple:** si se ignora `SIN_SESION` mientras haya tareas activas, una tarea pegada en un socket muerto (firewall, [[inprod-emisiones-firewall-oracle-20261207]]) tras matar la sesión no se cancelaría nunca. El timeout del job es de 48 h.
7. Ya anotados en [[pendientes]]: `spark.task.reaper.enabled` y `ORA-00028` en los marcadores de conexión perdida.

### Arreglo propuesto (sin aprobar, sin código)
- **Dominio (`activity_watch.py`):**
  - Estado nuevo `SOLO_SPARK`: ya hubo sesión, ahora no hay y Spark tiene tareas activas. No suma a `revisiones_sin_avance` (5); suma a un tope aparte, `revisiones_solo_spark` (clave nueva). Valor *propuesta*: 30, el doble de los 14,6 min de `direccion`.
  - Sin sesión y sin tareas activas sigue siendo `SIN_SESION` con el tope de 5.
  - Avance contra la revisión anterior (filas, avance de lectura o `sql_id` distintos), no contra el máximo.
  - Reiniciar contadores y `seen` después de cada cancelación, o un `TableWatch` por intento.
- **Aplicación:** que la cancelación del vigilante tenga código y mensaje propios (no "conexión perdida"), manteniendo el reintento.
- **Configuración, en el mismo cambio:** la clave nueva va en `cnf-mallas` `MALLA#PCR_VIDA|GENERALES|SATELITES/EXTRACCION` (`controlExtraccion.vigilante_actividad`) y en los 3 `config_extraccion_<caso>.json` de `cfg-datalake-niif-config-s3`; la configuradora copia `controlExtraccion` completo. Hay que recalcular las huellas del `.sh`.

### Pruebas propuestas
- **Unitarias del dominio:**
  - la secuencia del 23-dic (1 sesión, luego 0 con 1 tarea activa y 75 terminadas fijas) no cancela antes del tope nuevo;
  - firewall: sesión presente, quieta, sin filas nuevas y 1 tarea activa: cancela a las 5;
  - sesión matada y tarea pegada: cancela al tope nuevo;
  - reintento con menos filas que el máximo y Oracle en Idle: no cancela;
  - pausa después de cancelar: no cancela de nuevo;
  - sin cambios: sesión nunca vista (`SESION_NO_UBICADA`) y sonda apagada (`SIN_VIGILANCIA_ORACLE`).
- **Aplicación:** `ActivityWatchdog` con sonda y Spark falsos, repitiendo la línea de tiempo del 23-dic; no debe salir `ADVERTENCIA_TABLA_CANCELADA_POR_VIGILANTE`.
- **Adaptador con Spark local:** un grupo con 1 tarea larga debe dar `active_tasks=1` y terminadas fijas en `SparkJobGroups.progress`. Confirma el supuesto del arreglo.
- **DEV o QA, punta a punta:** necesita el permiso sobre `V_$SESSION`, `V_$SQL` y `V_$SESSION_LONGOPS` para el usuario de servicio (vía Andrés → DBA). Sin él, la rama de Oracle no se puede probar antes de PRD.
  - Criterio: las 9 tablas de vigentes largas pasan por `SOLO_SPARK` sin cancelar.
  - *Propuesta:* pedir a la DBA que mate la sesión de una tabla de prueba a mitad de lectura y ver que el vigilante cancela y el reintento termina.

## 2. Escrituras hechas en PRD el 24-dic (decisión del usuario)
- 12:04: vigilante apagado (`habilitado=false`) en `cnf-mallas` `MALLA#PCR_VIDA|GENERALES|SATELITES/EXTRACCION`. Respaldos en CloudShell: `/home/cloudshell-user/respaldo-cnf-mallas-prd-{pcr_vida,generales,satelites}-extraccion-20261224T17043*Z.json`. El 28-dic seguía apagado.
- 12:06: Emisiones reprogramada para el 24-dic a las 13:00 (respaldo `/home/cloudshell-user/respaldo-prg-programaciones-prd-emisiones-20261224T170623Z.json`; horario `niif-prd-emisiones-202606-20261224-1300`).

## 3. Emisiones, 24-dic: `EMISIONES-202606-20261224T180003Z` SUCCEEDED (13:00:05 a 16:43:33)
Lote `20261224180003`, ventana del 2026-06-01 al 2026-07-01, `status [2]`, los 3 casos activos.

| Paso | Hora | Job y tiempo | Resultado |
|---|---|---|---|
| Configurar | 13:00 | configuradora general | 3 casos `PUBLICADO` |
| Extracción | 13:00 a 16:04 | `niif-prd-extraccion-estandar-emisiones`, 10.837 s, G.2X x10 | OK; 123 tablas `TABLA_FIN`, 3 `CASO_EXTRACCION_OK` |
| Crawler Bronce | 16:04 a 16:06 | | OK |
| Validación técnica | 16:06 | `niif-prd-val-tecnica-emisiones`: Vida 100 s, Generales 126 s, Satélites 132 s | Vida `SUCCESS` (0 hallazgos); Generales `FAILED` (92 hallazgos; 36 tablas `VALIDADA` y 3 `SIN_FILAS`); Satélites `FAILED` (74 hallazgos; 49 `VALIDADA` y 2 `SIN_FILAS`) |
| Remediación | 16:08 a 16:18 | `niif-prd-remediacion-estandar`: Vida 573 s, Generales 423 s, Satélites 365 s | OK |
| Silver | 16:16 a 16:30 | Satélites 610 s y Generales 299 s (G.2X x10); Vida 231 s | OK |
| Crawler Silver | 16:30 a 16:34 | | OK |
| Gold SCD | 16:34 a 16:37 | `niif-prd-scd` x3: 85, 95 y 158 s | OK |
| Crawler Gold | 16:37 a 16:38 | | OK |
| Certificación | 16:38 a 16:43 | `niif-prd-certification`, 230 s, G.1X x4 | OK; después el evaluador crea el `certCode` `202606-20261224-1639` |

- **`FAILED` de la validación técnica no es una falla:** significa que hay hallazgos que pasan a remediación, sin detener el flujo (`emissions_validation/domain/outcome.py:27-37`, `validacion_tecnica_detiene_flujo: False`). Una tabla sin filas genera un hallazgo por columna (`no_rows_findings`, `outcome.py:20-24`; `run_validation.py:115-117`).
  - **Comprobado con los `PASO_FIN` de `validar_tabla`:** todos los hallazgos son de tablas sin filas; ninguna fila con datos violó una regla.
  - Generales: 92 = `povdeudores` 30 + `cancelarhogar` 16 + `urvdeudores` 46.
  - Satélites: 74 = `poaccpersonales` 28 + `urvdeudores` 46.
- **Costo:** 248.688 DPU-s (69,1 DPU-h) en total. La extracción es el 87 % (216.740 DPU-s).

### Tablas que no llegaron
- **13 tablas opcionales dieron `ORA-00942` y quedaron `SKIPPED_NOT_AVAILABLE`. Pasa igual en DEV y QA ([[modularizacion-extraccion]], [[inprod-pcr-emisiones-202606]]).** Lo más probable es que falte un permiso, no que falten las tablas:
  - `ORA-00942` también sale por falta de permiso;
  - la propia configuración dice `motivo: "Objeto no accesible para DATALAKE_ACSELE_SOP"`, con `ACSELE_ALFA` como esquema;
  - en las estadísticas del 22-23 nov (`01-emisiones\validaciones\salidas\oracle\consulta2-tamanos.xlsx`) existen `ACSELE_ALFA.URPETLOVER` (7.681 filas), `POPETLOVER` (7.679), `OAMASCOTAS` (3.538) y `PODECENAL` (2).
  - Falta confirmar en Oracle de PRD, con la DBA, si existen y si `DATALAKE_ACSELE_PRD` tiene `SELECT` sobre ellas.
  - Generales: `oamascotas`, `podecenal`, `pomascotas`, `urdecenal`, `urmascotas`, `urproteccionfinanciera`.
  - Satélites: `oaexequiastradicional`, `oapetlover`, `popetlover`, `urexequiastradicional`, `urpetlover`, `urproteccionsalud`, `urproteccionvida`.
- **Tablas con 0 filas en PRD.**
  - Generales: `povdeudores`, `cancelarhogar` y `urvdeudores`.
  - Satélites: `poaccpersonales` y `urvdeudores`.
- **Diferencia entre casos en Silver.**
  - Generales omite las 3 tablas vacías (`ADVERTENCIA_DATASET_IGNORADO_RUTA_NO_EXISTE`), porque su ruta de Silver no existe.
  - Satélites registra sus vacías como vista vacía: 2 desde el esquema de Bronce y 7 desde el esquema declarado (las `SKIPPED_NOT_AVAILABLE`).
  - Revisar si los dos casos deben tratar igual una tabla vacía.

### Silver y Gold (cifras de PRD)
- **Filas de Silver** (`s3://alfa-datalake-prd-silver/niif/preparacion_emisiones/<caso>/periodo_negocio=202606/`):

  | Caso | Filas | Fuentes registradas |
  |---|---|---|
  | PCR Vida | 3.704.665 | 25 |
  | Generales | 204.006 | 42 |
  | Satélites | 206.954 | 61 |

- **Detalle de Satélites:**
  - 206.954 filas con acuerdo, evento y cobertura, todas con ramo contable;
  - 28.141 con cancelación;
  - 171 productos especiales, ninguno sin ramo;
  - 0 duplicados;
  - `tributarios_pendientes`: `RETEICA_AGENTE`, `RETEFTE_AGENTE` y `RETIVA_AGENTE`. **No es propio de PRD: es igual en todos los ambientes.**
    - Vienen en NULL por diseño, heredado del job original (`tests/fixtures/referencia/silver_satelites_referencia.py:527-584`, `ESTADO_VALORES_TRIBUTARIOS = PENDIENTE_DEFINICION_FN_VALORES_TRIBUTARIOS`).
    - Hoy salen de la configuración `tributarias_pendientes` (`config_silver_satelites.json:280`; código en `satelites_sql.py:557`).
    - `M1_EMISIONES.sql` no los menciona. Decidir con negocio si deben venir (ligado a PCE-3 de [[inprod-pcr-emisiones-202606]]).
- **Gold:**
  - Era la primera carga en PRD. Silver registró `ALINEACION_GOLD_OMITIDA_PRIMERA_CARGA` porque `s3://alfa-datalake-prd-gold/niif/scd_generales/` estaba vacío.
  - Los 3 SCD (`glue-resources/estandar/scd.py`, con `--RUTA_CONFIG_SCD` por caso) terminaron bien, pero su log no trae conteos.
  - **Las filas de Gold y su cuadre con Silver están sin validar:** falta un conteo en Athena por caso y periodo.
- **Advertencias de configuración de la extracción** (limpiar en `cnf-mallas` y en la configuradora):
  - `NUCLEO_COMUN_SQL_DIFERENTE`: los casos tienen diferencias en el SQL del núcleo común y se usa el del primero;
  - `ADVERTENCIA_NUCLEO_COMUN_TABLAS`;
  - `CLAVES_SIN_EFECTO` (x3);
  - `RUTA_SILVER_DERIVADA` (x2);
  - `CALIDAD_INCOMPLETA` (x2).
- **Pendiente de revisar:** en el log de la extracción aparece un `java.lang.InterruptedException`. El job terminó bien.

## 4. Notificación de Emisiones: el correo no salió
- **Recorrido:** el evaluador compuesto creó el `certCode` `202606-20261224-1639` (`PENDING`) en la tabla de notificación. El trigger lanzó `niif-prd-notification-certification` (`jr_758754c491543c1cf93aab9a5ea9072f940cbdbc39f9f7f9e25bf2908516ef18`).
- **Falla:** terminó `FAILED` a los 54 s con `RuntimeError: SES no envio el correo a ningun destinatario`. Los 5 destinatarios dieron `NotFoundException: Configuration set <datalake-ses-cofiguration-set> does not exist`.
- **SES de PRD está bien:**
  - acceso de producción (sin sandbox), `SendingEnabled`, `HEALTHY`, 50.000 correos al día;
  - dominio `segurosalfa.com.co` verificado; `--SES_SENDER` es de ese dominio.
- **Causa:**
  - `aws sesv2 list-configuration-sets` da vacío en PRD.
  - El nombre, con la errata "cofiguration", viene de la IaC `iac-analytics-datalake-niif-operations-manager`: `stacks/analytics/glue_jobs/parameters.tf:270` y la política en `data.tf:751`.
  - El job lo usa si recibe `--SES_CONFIGURATION_SET` (`notification_certification.py:70-74,127-128`).
- **Destinatarios:**
  - Salen de `s3://niif-prd-assets/emisiones/emisiones.json` → `email.destinations` (`notification_certification.py:693`), no de DynamoDB. DynamoDB solo guarda el registro de la certificación.
  - En PRD el archivo (23-dic 18:26, 179.492 bytes) trae los 5 correos de `envConfig.prd`, y su `envConfig.prd.destinations` viene vacío. El job no lee `envConfig`.
  - Conclusión: el pipeline de `cfg-datalake-niif-config-s3` (`s3StaticDeployPipeline`) resuelve `envConfig` por ambiente al publicar. El mecanismo no se ha visto.
  - Para cambiar los destinatarios de PRD se edita `envConfig.prd.destinations` en el repo.
- **Estado:** los registros siguen en `PENDING`. Reenviar es decisión de la sesión.
- **Dueño (usuario, 28-dic):** por ahora no lo corregimos nosotros; es de la IaC (Carolina).

## 5. Cedidas, 24-dic 19:00: `PRIMAS-CEDIDAS-202606-20261225000037` FAILED (19:00:37 a 19:06:35)
- **Reutilizables:** `niif-prd-preparacion-reutilizables-emisiones` terminó bien: 160 s, G.2X x10, `CONTRATO_EMISIONES_VALIDADO` y `REUTILIZABLES_LISTOS`. Es decir, Cedidas sí leyó lo que dejó Emisiones.
- **Dónde falló:** en la Step Function hija `niif-prd-extraccion-primas-cedidas` (ejecución `cfa5a88f-a441-4e35-a97f-b86fea0cc67e`), en el job `niif-prd-extraccion-estandar-primas-cedidas`, fase `01_UNIVERSO`, a los 59 s (1.180 DPU-s).
  - Error: `extractJDBCConf: Connection with name datalake-prd-acsele-sop-connection ... is not found`.
  - Clasificado como `EXT-CON-001`, paso `resolver_conexion`. No llegó a Oracle.
  - La Step Function padre termina en `ExtraccionPrimasCedidasFallida` y luego en `FalloMallaPrimasCedidas`.
- **Causa:** la conexión está en `cnf-mallas` `MALLA#PRIMAS_CEDIDAS/EXTRACCION`. En PRD el job ya tiene adjunta `datalake-prd-acsele-prd-connection` (`val-prd-20261224T164059Z\04-conexiones.txt`). Revisar también la IaC `parameters.tf:1075`.
- **Sin datos de Cedidas en PRD:** no se pudo comparar con el certificado (cifras en [[datos-negocio-pcr]]).

## 6. Retención de logs en PRD
- Grupos de Glue (`/aws-glue/jobs/error`, `logs-v2` y `output`): sin límite.
- `/aws/vendedlogs/states/niif-prd`: 30 días. La historia de las ejecuciones del 23 y 24 de diciembre se pierde hacia el 23 de enero; ya quedó bajada en `pasoPRD\salidas\`.

## 7. Correcciones para el próximo paso a PRD (DEV → QA → PRD)
1. Conexión de Cedidas: cambiar `acsele-sop` por `acsele-prd` en `cnf-mallas` `MALLA#PRIMAS_CEDIDAS/EXTRACCION` (en el JSON del repo de DynamoDB) y revisar `parameters.tf:1075`.
2. Configuration set de SES en PRD, por IaC (Carolina; **no lo corregimos nosotros por ahora**, usuario 28-dic). Hay tres salidas: crearlo con ese nombre, corregir la errata en `parameters.tf:270` y en `data.tf:751`, o quitar el argumento en PRD.
3. Vigilante: arreglo y pruebas de la sección 1 (estado `SOLO_SPARK` con tope propio, avance contra la revisión anterior, reinicio tras cancelar y código propio de cancelación).
4. Prender el vigilante en PRD cuando entre la corrección 3 (`vigilante 5 aplicar` o `revertir` con los respaldos).
5. Quitar las 11 falsas alarmas de `verificar` y `preparar` del `.sh`.
6. Configuración de Emisiones:
   - limpiar las advertencias de la sección 3;
   - decidir con negocio qué hacer con las 13 tablas `ORA-00942` (punto 8) y con los tributarios pendientes de Satélites;
   - unificar el trato de las tablas vacías en Silver.
7. Antes de dar Emisiones por cuadrada: contar Gold en Athena por caso y compararlo con Silver; comprobar en Oracle de PRD las cifras de control de [[datos-negocio-pcr]].
8. Las 13 tablas `ORA-00942`: confirmar con la DBA si es falta de permiso del usuario de servicio de PRD.
