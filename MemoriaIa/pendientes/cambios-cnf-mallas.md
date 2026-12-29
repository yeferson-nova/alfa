---
tipo: pendiente
estado: vigente
actualizado: 2026-12-29
---
# Cambios acumulados de `cnf-mallas` y la configuradora

> Lista única de lo que hay que cambiar en DynamoDB `cnf-mallas`, en la lambda configuradora y en los JSON de `cfg-datalake-niif-config-s3` por los cambios de código. Se acumula aquí y se aplica cuando se toque ese repo. Lo aplicado en DEV está en la primera sección; QA y PRD, nada.

**Carpetas `Tareas\Modularizacion\PCR\cnf-mallas-{dev,qa,prd}\` (filas, zips y `cargar-cnf-mallas.py`) borradas el 2026-12-29 (usuario); quedan en el historial de Git.** Todo su contenido está en [[db-datalake-niif-upload-dynamo]]. Lo que sigue sobre esas carpetas es historial. Para revertir un respaldo de CloudShell se recupera `cargar-cnf-mallas.py` del historial.

## Paquete aplicado en DEV (2026-12-18 21:02 UTC)
**Aplicado por el usuario: 10 de 10 filas en `OK` y la simulación posterior da 0 diferencias.** Respaldo en CloudShell: `~/respaldo-cnf-mallas-dev-20261218T210229411911Z` (se revierte con `python3 cargar-cnf-mallas.py revertir <carpeta>`). Falta probarlo con la malla y llevarlo a QA y PRD.

Decisión del usuario: los JSON los generamos y cargamos nosotros, sin depender de Manuel. Carpeta `Tareas\Modularizacion\PCR\cnf-mallas-dev\` (`cargar-cnf-mallas.py` con `simular`, `aplicar` y `revertir`; `filas\` con 10 JSON; `cnf-mallas-dev.zip`).
- **Emisiones (7 filas):** `CICLO#001` de los 3 casos con los SQL de Git y marcadores (sin `universos`), `EXTRACCION` (`controlExtraccion` con 9 sesiones, sonda y vigilante) y `SCD` de Generales (agrega `IVA_COMISION_INTERMEDIARIO`).
- **Pendiente de cargar (2026-12-19):** las 3 filas `EXTRACCION` de Emisiones (12, 22 y 32) traen además `controlExtraccion.universo_vigente` ([[pendientes]]). La carpeta y el zip ya están actualizados; las otras 7 filas no cambian.
- **Cedidas (3 filas):** cubre C1 y C2 de abajo.
- **Comprobado en local:** la configuradora modular con estas filas produce los mismos JSON de Git en las 137 tablas (solo falta `ajuste_rrc_iva_comision`, informativo). Cargar, repetir y revertir probado con una copia de las filas de DEV del 17 de diciembre.
- **`VALIDACION` no se toca:** la de DEV está mejor que la de Git. Git tiene `RUD_ISINHERITE{env}ENT` y similares (un reemplazo de `DEV` por `{env}` dañó nombres de columna), `UAADETAIL.PROPERTY` como `INTEGER` (es `VARCHAR2`) y le falta `oasalvafactura`. Pendiente corregirlo en `cfg-datalake-niif-config-s3`.
- **Pymes (55139):** la programación vigente de Generales no lo trae; los JSON de Git sí. Con estas filas se extraen los 6 productos de la programación.
- **Riesgo:** la limpieza del 2026-12-09 19:08 UTC ya no está (la fila viva es de las 14:26 UTC, con `universos`): algo volvió a cargar la versión anterior. Verificar `cnf-mallas` justo antes de ejecutar.

## Por qué van juntos
- La fuente es DynamoDB (plantillas con `${FECHA_INICIO}`, `${PRODUCTOS}`…); los JSON de S3 son salida renderizada. Los ítems no están en ningún repo ([[modularizacion-extraccion]] §Configuración real).
- La configuradora (`sc-datalake-niif-configuration-general`, `conf_emisiones.py` `build_config`, rama `main`) reescribe el JSON en cada corrida ([[preferencias-usuario]], regla no negociable). Qué conserva (revisado 2026-11-26):
  - Copia enteros (con `deepcopy`) `rutas`, `controlExtraccion`, `fuente` (ítem `EXTRACCION`) y `nucleoComun` y `ciclos` (ítem `CICLO#001`): **una clave nueva dentro de esos bloques o dentro de una tabla pasa sin tocar código**.
  - La raíz del JSON es una lista fija: **una clave nueva en la raíz se pierde** si no se agrega a `build_config`.
  - Solo renderiza marcadores (`${FECHA_INICIO}`, `${PRODUCTOS}`…) en `consulta_sql` de cada tabla (`apply_sql_filters`); cualquier otro campo con SQL queda sin renderizar.
- Ítems por caso: `CICLO#001`, `EXTRACCION`, `GENERAL`, `REMEDIACION`, `SCD`, `VALIDACION`. La extracción solo usa `EXTRACCION` y `CICLO#001`; los otros cuatro son de los demás jobs.
- Al aplicar: respaldo del ítem antes, cambio en DEV, corrida de prueba y luego QA/PRD por DevOps.

## Emisiones (`MALLA#PCR_VIDA`, `MALLA#GENERALES`, `MALLA#SATELITES`)
| # | Dónde | Cambio | Origen | Estado |
|---|---|---|---|---|
| 1 | `rutas` | Publicar `s3_silver_base` en Generales y Satélites (hoy se deduce de Bronce y sale `ADVERTENCIA_RUTA_SILVER_DERIVADA`) | Fase 2 | pendiente |
| 2 | `rutas` | Mantener `s3_bronze_comun` en los 3 casos: ahora es obligatoria, sin valor por defecto | Fase 2 | ya publicada; no quitar |
| 3 | `control_extraccion` | Dejar `permitir_reanudacion` explícito (el valor por defecto pasó a `false`; hoy DEV lo trae en `true`) | Fase 2 | ya publicada; decidir el valor |
| 4 | Núcleo común | Igualar en Generales las 5 tablas del núcleo que difieren (`AGREGATEDPOLICY`, `PREPOLICY`, `EVENTDCO`, `RISKUNITDCO`, `PRODUCT`); incluir 55139 en el núcleo de PCR Vida y Satélites, o núcleo único con la unión de productos (ARQ-67) | Fase 2 | pendiente |
| 5 | `control_extraccion` | `nucleo_comun_estricto`: `true` solo después del punto 4 | Fase 2 | pendiente |
| 6 | Raíz, `control_extraccion` y tablas | Dejar de publicar claves sin efecto: `ventana_extraccion`, `filtros_efectivos`, `reglas_arquitectura`, `salida_runtime`, `modo_ejecucion`, `persistir_dataframe` y, por tabla, `fetchsize`, `alcance`, `tipo_tabla`, `orden_fase`, `oracle_parallel` | Fase 2 | pendiente; *propuesta:* `fetchsize` por tabla podría volverse efectivo en la fase 4 |
| 6b | `CICLO#001` de los 3 casos | Quitar claves viejas sin lector (confirmado por Manuel; ningún job ni la configuradora las lee): `preservar_hints_oracle`, `proyectar_columnas`, `universos`, `query_timeout_segundos`, `umbral_broadcast_bytes`, `ajuste_rrc_iva_comision`. `CASCADA_POR_FASE` se queda: es valor en uso (`modos_paralelos`, `forma` de segmento, 3 tablas `modo_fase CASCADA`) | Limpieza 2026-12-09 | **aplicado en DEV 2026-12-09 19:08 UTC** (151 claves, SQL iguales, `origenActualizacion = LIMPIEZA_CLAVES_SIN_USO`) con `validaciones/scripts/limpiar-claves-cnf-mallas.sh`; respaldo en CloudShell `~/respaldo-cnf-mallas-dev-20261209T190843Z`. Falta probar con la malla, y QA/PRD |
| 7 | `control_extraccion` | Claves de concurrencia (valores de hoy por defecto): `max_concurrencia_jdbc` 3, `modos_paralelos` [`PARALELO`, `PARALLEL`], `max_particiones_jdbc` 16, `casos_en_paralelo` false, `max_sesiones_oracle` (sin tope), `pausa_entre_fases_segundos` 0 | Fase 4 (`dba617a`) | pendiente; valores a acordar con Víctor |
| 7c | `control_extraccion` y tablas | `nucleo_en_paralelo` (false), `medir_lectura` (false, solo corridas de diagnóstico), `particiones_escritura` (sin reparto; también por tabla), y `fetchsize` por tabla ahora efectivo (hoy igual a `fuente.fetchsize`, sin cambio). La configuradora ya las conserva (van dentro de `controlExtraccion` y de cada tabla) | Fase 4 (`c3abe1c`, `cf1538c`) | pendiente |
| 7b | Caso y tablas de rama | `contextos_spark` por caso (SQL del contexto de negocio, `max_filas`) y `filtro_spark` por tabla (`modo`, `consulta_lectura`, `cruces`, `distinct`, `max_filas`). Primero en `SOMBRA`; `ACTIVO` solo con equivalencia probada en DEV | Fase 4 (`85ca142`) | pendiente. **Requiere código en la configuradora:** `contextos_spark` va en la raíz (se pierde) y las SQL de `contextos_spark.consulta_sql` y `filtro_spark.consulta_lectura` llevan marcadores que hoy no se renderizan. Las claves del 7 viven en `control_extraccion` y pasan solas |
| 7d | Tablas (`lectura_paralela`) | **Valores finales medidos (2026-11-30, `lectura-paralela-final.json`):** 4 particiones en `prepolicy` (PK), `insuranceobjectdco` y `thirdpartymovementpolicy` (OPERATIONPK), `urvdeudores` (PK) y Generales `stpo_policyparticipationdco` (DCOID); sin partir `eventdco`, `oavdeudores`, y PCR Vida `stpo_policyparticipationdco` y `prethirdparty` (hoy 0..70.000 M). Límites estáticos: revisarlos cada periodo o pasar a límites calculados. Historial: *Propuesta (2026-11-27):* rangos reales en 7 tablas de volumen (núcleo `prepolicy` PK, `eventdco` OPERATIONPK; PCR Vida `insuranceobjectdco` y `thirdpartymovementpolicy` OPERATIONPK, `urvdeudores` y `oavdeudores` PK; Generales `stpo_policyparticipationdco` DCOID), 4 particiones, límites del análisis en [[modularizacion-extraccion]]. Corregir el 0..70.000 millones de PCR Vida `stpo_policyparticipationdco` (100 % en una partición) | Fase 4 (sin código nuevo) | propuesta; antes medir con `medir_lectura` |
| 8 | Configuradora | ID con formato `V2` retrocompatible (`ejecucionId` y `formatoIdEjecucion` opcionales en el evento; por defecto el formato actual) | Fase 1 | pendiente; diseño en [[modularizacion-extraccion]] |
| 9 | Configuradora | No mezclar estado de la corrida (filtros efectivos, `idEjecucion`, `loteCargueId`) con la configuración en el ítem `EXTRACCION` | Hallazgo 25 nov | *propuesta* |

## Primas Cedidas (`MALLA#PRIMAS_CEDIDAS`, 2026-12-17)
| # | Dónde | Cambio | Origen | Estado |
|---|---|---|---|---|
| C1 | Fila `PREPARACION_REUTILIZABLES` | Crear la fila con la config 2.0 (falta en DEV; sin ella la configuradora falla con `No existe CNF`) | Auditoría 2026-12-17 | **aplicado en DEV 2026-12-18**; falta QA/PRD |
| C2 | Filas `EXTRACCION` y `SILVER` | Cargar la extracción 4.0 (`fuente`, y desde `2e92ef1` el bloque `control_extraccion` con la sonda y 3 intentos) y el Silver 3.0 (`reglas_negocio`); DEV tiene 3.0 y 2.0 | Pasos 7 y §8.5 | **aplicado en DEV 2026-12-18**; falta QA/PRD |
| C3 | Fila `REMEDIACION` | Borrarla: ningún job lee `config_remediacion_primas_cedidas.json` (decisión del usuario 2026-12-17). **Orden:** primero desplegar la configuradora `12ee00a` (deja de exigirla); con la configuradora actual, borrarla rompe la malla. Borrar también `s3://niif-<amb>-assets/primas-cedidas/config_remediacion_primas_cedidas.json` | `12ee00a`, `18150b3` | pendiente |

## Cómo se entrega (*propuesta*, en espera de DevOps)
- **Bloqueo:** no sabemos si los ítems tienen repo ni cómo se cambian en QA y PRD. Pregunta en [[preguntas-abiertas]] (§`cnf-mallas`). No armar nada hasta la respuesta (usuario, 2026-11-26).
- Tabla `niif-<amb>-cnf-mallas` (PK `MALLA#<CASO>`, SK por ítem), creada vacía por la IaC (`stacks/database/parameters.tf:126`). DEV: 67 ítems, PITR activado. Copia de los ítems de Emisiones: `Tareas/Modularizacion/PCR/01-Emisiones-Cedidas/01-emisiones/validaciones/salidas/cnf-mallas-emisiones-dev-20261125-2309/`.
- Si no hay repo: paquete en `Tareas\...\01-emisiones\entregables\cnf-mallas\` con `README.md`, `cambios.json` (cambios puntuales por caso e ítem, no el ítem completo) y scripts `aplicar` (sin `--aplicar` respalda y muestra la diferencia; con `--aplicar` escribe y verifica) y `revertir`. Cambios puntuales porque QA y PRD pueden tener ítems distintos de DEV: `update-item SET` sobre `controlExtraccion.*` y `rutas.*`; `filtro_spark` ubicado por `tabla_relativa` y solo si la `consulta_sql` coincide con la usada para generar el bloque.
- Dos entregas: **A** = puntos 1, 3 y 7 (sin código en la configuradora; puede ir con el PR de las fases 1–3). **B** = 7b y 6, después del PR de la configuradora. 4 y 5 esperan la decisión del núcleo común.
- No toca `sc-datalake-niif-manager-configuration`: el programador solo lee `prg-programaciones`.
- **Repo de DevOps desde 2026-12-24:** [[db-datalake-niif-upload-dynamo]] (carpetas `changes/<dominio>/<CHANGE_ID>/`, carga por ajuste). Nuestro alcance: solo entregar los JSON.
- **Estructura `changes/<dominio>/*.json` (2026-12-29)**: Emisiones y Cedidas en `feature/pcr-optimizacion`, sin push; simulación y faltantes en [[db-datalake-niif-upload-dynamo]].
- ***Propuesta* para llevar a Carolina (usuario la ve compleja, 2026-12-24):** un archivo por ítem con la versión vigente (`cnf-mallas/<MALLA>/<SK>.json`, `prs-estructuras/<ESTRUCTURA>/<SK>.json`; `PK` y `SK` dentro del JSON), editar y pasar por PR a `develop` → `quality` → `main`; el pipeline aplica solo los archivos del `git diff` (plan con deriva contra DynamoDB, aprobación, aplicación con respaldo del ítem anterior); el número de cambio en el título del PR o commit, no en carpetas (evita JSON repetidos y que un cambio viejo pise lo vigente); reemplazos por ambiente visibles en `ambientes/<env>.json` (ej. PRD `datalake-{env}-acsele-sop-connection` → `datalake-prd-acsele-prd-connection`). Carga inicial: script de solo lectura en DEV (`scan` de nuestras mallas, un archivo por ítem, claves ordenadas, `dev` → `{env}` solo en patrones `niif-dev-`, `datalake-dev-`, `alfa-datalake-dev-`, reporte de lo que quede con "dev", atributos volátiles aparte); el mismo script en QA y PRD sirve para comparar ambientes. Sin escribir aún.
- **`prg-programaciones` NO va en el repo por PR** (es la orden de cuándo ejecutar, no configuración). El stream de la tabla dispara `niif-{env}-manager-configuration`, que solo actúa con `activo=true` y `scheduleEstado=PENDIENTE` (`scheduler_configurators.py:406-470`), exige `scheduleName`, `scheduleExpression`, `scheduleTimezone` y `periodoNegocio` (`:57-97`), crea o actualiza el horario y marca `PROGRAMADO`. Julio, en QA, edita la hora en la consola de DynamoDB: es lo mismo. Cada despliegue que tocara el archivo reprogramaría la malla y la hora envejece. Propuesta: DEV/QA como hoy (consola o nuestro script), PRD con el paso del script entregado; si DevOps la quiere en Git, solo con `activo=false` o `scheduleEstado=PROGRAMADO`. Sin validar: el manager de PRD puede ser otra versión (su `Input` no trae `periodoNegocio`).

Relacionado, pero no es `cnf-mallas` (DevOps): Step Function `niif-snf-emisiones` con `ejecucionId` y `--EJECUCION_ID`, y el empaquetado del job ([[pendientes]]).

## Otras mallas
| Malla | Cambio | Estado |
|---|---|---|
| ARL | `where` con `PERIODO = 'P'` en vez de `<=` ([[fix-scd-freno-periodo]]) | En revisión desde 2026-12-03 por cifra baja; no aplicar en PRD |
