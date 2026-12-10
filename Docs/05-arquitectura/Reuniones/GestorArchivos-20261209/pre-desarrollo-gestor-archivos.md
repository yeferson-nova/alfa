# Análisis previo al desarrollo: gestor de archivos existente (2026-12-09)

Revisión de lo que ya existe antes de construir el cargue de los 8 parámetros actuariales. Se revisó la Step Function, el job de Glue, las configuraciones y el job de Gold SCD. Fuente de la reunión: `reunion-gestor-archivos-parametros.md`.

## 1. Lo que ya existe y sirve

| Pieza | Dónde | Qué aporta |
|---|---|---|
| Step Function `niif-<amb>-gestor-archivos` | `iac-analytics-datalake-niif-operations-manager`, `stacks/app-integration/step_functions/datafiles/niif_sfn_gestor_archivos.json` | Lote de cargue (contador en DynamoDB `pipeline-estado`), job gestor, validación de la salida, crawlers Bronce y Gold, registro de estado y de fallo |
| Job `gestor_archivos_previsional.py` (1.640 líneas) | `data-datalake-niif-primas-previsional-glue-job`, `src/jobs/` | Todo lo del archivo sale del JSON: nombre, extensión, hoja, columnas, orden, tipos, obligatorio, dominio, rutas, columnas de origen y destino, periodo opcional, metadata opcional |
| JSON global del gestor | `cfg-datalake-niif-config-s3`, `src/previsional/json_global_gestor_archivos.json` | Valores por defecto y columnas del log de validación (Silver `LOGS/FILES_VALIDATION/`) |
| Job `scd_gestor_archivos_previsional.py` (912 líneas), llamado como `niif-<amb>-gold-scd` | mismo repo | **Ya es un consolidador SCD tipo 2 dirigido por JSON** (ver punto 2) |
| Crawler de logs, notificaciones y certificación | IaC y lambdas del proyecto | Base para el aviso al usuario |

## 2. Hallazgo principal: la consolidación ya existe casi completa
El job Gold SCD se configura con un JSON (ejemplo `niif17_reserva_matematica_cargue_unico_gold.json`) con estas piezas:
- `llaves.primaria` y `llaves.apertura`: la clave de negocio.
- `columnas_cambio.normales` y `alerta`: qué columnas, al cambiar, abren una versión nueva (compara por hash).
- `columnas_administrativas`: `FEC_INI_VIG_REG`, `FEC_FIN_VIG_REG`, `VRS_REG` y `ACT_REG`. Son las mismas columnas de vigencia y `ACTIVO` de la hoja `PRM_1` de la reunión.
- `scd.cerrar_ausentes`: cierra los registros que ya no vienen en la carga. Vale `true` por defecto. **Corrección (2026-12-09, pruebas de escritorio):** en los 8 parámetros una llave que no viene sigue activa; solo se da de baja con `INACTIVAR = 1`. Para estos parámetros debe ir en `false`. "Vigentes completos" se refiere a la salida, no a cerrar ausentes.
- `entrada.usar_ultima_carga`: toma la última partición `fecha_carga`.

**Corrección (2026-12-09):** las 4 funcionalidades **no** se cubren solo con configuración. El job abre y cierra versiones con la hora de la ejecución, y las pruebas de escritorio piden: vigencia de negocio (periodo en la 1, fecha de inicio del usuario en la 2 y la 3, fecha asignada en la 4), cierre de la versión anterior en la nueva fecha de inicio menos un día, baja por `INACTIVAR` y, en la 4, versión nueva aunque el valor no cambie. Detalle en `cruce-transcripcion-ppt.md`, secciones 6 y 8. Las llaves y las columnas administrativas sí son configurables.
Lo que el SCD **no** hace hoy: generar la salida de vigentes (`OUT_A1`) ni la de histórico a una fecha (`OUT_B1`). La salida A va al SFTP de FIS en cada carga; la B es bajo demanda (Víctor).

## 3. Brechas encontradas en la Step Function
1. **Todo está fijo para un solo caso:** `--CONFIG_KEY`, el caso `campos_unica_vez`, el contador de lote, el `pipeline_id`, la ruta de la salida (`.../OUT/CAMPOS_UNICA_VEZ/fecha_carga=.../CAMPOS_UNICA_VEZ.xlsx`), el JSON del Gold y los nombres de los crawlers.
2. **Los crawlers son compartidos** (`crawler-previsional-bronze` y `crawler-previsional-gold`): un parámetro nuevo necesita su ruta dentro de esos crawlers, o uno propio.
3. **El rechazo no se detecta de forma directa.** Si el archivo es inválido, el job lo mueve a `ERROR`, escribe el log y **termina bien**. La Step Function se entera porque `ValidarSalidaOUT` (`headObject`) no encuentra el archivo en `OUT`, y registra "ValidacionArchivo". El motivo real solo está en los logs de Silver.
4. **No se notifica a nadie.** `notificar: false` viaja en la entrada pero ningún estado lo usa. Para los parámetros se avisa por SES la carga exitosa y el rechazo (decisión del 2026-12-09); la certificación no aplica (Víctor).
5. **El estado se sobrescribe:** `pipeline_id` es fijo (`<amb>#campos_unica_vez#NO_APLICA`), así que solo queda el resultado de la última ejecución.
6. **El crawler de Bronce no maneja `CrawlerRunningException`**, a diferencia del de logs. Si dos ejecuciones coinciden, la segunda falla.
7. **Disparo manual:** no hay evento de S3 ni programación.

## 4. Brechas encontradas en el job del gestor
1. **El lote no llega a Bronce.** La Step Function pasa `--LOTE_CARGUE_ID`, pero el job no lo lee: `ID_LOTE_CARGUE` sale de `salida_bronze.valor_lote_cargue`, que vale 0 por defecto. El Gold sí lo toma como parámetro. En Bronce queda 0.
2. **El bloque `validaciones` del JSON no se lee.** Las 13 banderas (`nulidad`, `dominio`, `duplicados`, `encabezados_duplicados`, etc.) no gobiernan nada: el código ejecuta siempre lo que tiene.
3. **No encontré validación de registros duplicados por clave** (no hay ninguna referencia a duplicados en el código), aunque el JSON la declara. Un encabezado duplicado sí se detecta de forma indirecta, porque pandas lo renombra y aparece como columna extra. **Corrección:** la nota de memoria inicial afirmaba que el job valida duplicados; se deduce del JSON, no del código.
4. **Un archivo por ejecución y por caso:** el nombre y la hoja son fijos en el JSON, y la ruta local es `/tmp/<archivo>`. Para los parámetros bastará un JSON por cada uno, con la hoja `SRC`.
5. **Lectura completa con pandas en el driver** (`dtype=str`): suficiente para tablas de cientos de filas (mortalidad 112, deslizamiento 120); no sirve para archivos grandes.
6. **`NO_REGISTRO` empieza en 2** (corresponde a la fila de Excel); conviene confirmar que es lo esperado.
7. **El borrado del archivo de `IN` ignora errores** (`s3_copy_and_delete` captura la excepción): si falla el borrado, el archivo queda y se reprocesa en la siguiente ejecución.
8. **Ejecuciones simultáneas del mismo caso chocarían** en `IN` y en `/tmp`, pese a `max_concurrent_runs = 10`.
9. **No hay pruebas automáticas** en el repo (no existe carpeta `tests`).
10. **El código tiene comentarios**, contra el estándar del proyecto; no se tocan en este cambio salvo en las líneas que se modifiquen.

## 5. Lo que falta construir (ya acotado)
1. **8 JSON de caso** del gestor (hoja `SRC`, columnas por parámetro) y **8 JSON de consolidación**, con la funcionalidad, las llaves y `cerrar_ausentes = false`.
1.1. **Consolidación:** extender el Gold SCD (o un componente nuevo que lo reutilice) con la vigencia de negocio por funcionalidad, la baja por `INACTIVAR` y la regla de versión de la funcionalidad 4.
2. **Step Function genérica:** recibir `caso` (o `CONFIG_KEY`) como entrada y derivar de ahí el contador, el `pipeline_id`, el JSON de Gold, la ruta de salida y el crawler.
3. **Job del gestor:** leer `LOTE_CARGUE_ID`, señalar el rechazo de forma directa (salida estructurada o estado de error), y evaluar el uso de `validaciones` y el chequeo de duplicados por clave.
4. **Salidas:** `OUT_A1` (vigentes completos) al SFTP de FIS en cada carga, sin certificación; `OUT_B1` (histórico a una fecha) como consulta bajo demanda.
5. **Avisos por SES** (el mismo de los jobs del proyecto): carga exitosa y rechazo con el motivo. Sin correo de certificación.
6. **Disparo:** al subir el archivo al S3 (dicho por Víctor); falta definir el mecanismo.
7. **Pruebas** con los 8 libros de escritorio de la reunión como casos, incluyendo `SRC_2` (cambio de vigencia).
8. Los archivos de configuración del componente (JSON de `cfg-datalake-niif-config-s3` y lo que publique la lambda configuradora) se evolucionan en el mismo cambio.

## 5.1 Plazo
- Línea de tiempo máxima: **1 mes**, por ahora. Queda pendiente refinar el detalle técnico, así que no es un compromiso final. El plazo cuenta desde la definición de los pendientes de la sección 6, no desde hoy.

## 6. Pendientes para decidir antes de desarrollar
- Ejecución por parámetro (8) o por funcionalidad (4).
- Disparo: Víctor dijo que al subir el archivo; falta el mecanismo (evento de S3 u otro).
- ~~Si hace falta aprobación antes de que un parámetro rija.~~ No: la salida va directo a FIS, sin certificación (Víctor, 2026-12-09).
- Canal y carpeta de FIS para la salida A, destinatarios de los avisos y estructura definitiva de cada `SRC`: preguntas en `cruce-transcripcion-ppt.md`, sección 10.
- Scripts de `files-bronce-quality` y `prm-historic`: no están en ningún repo. Decidir si el nuevo gestor los reemplaza o convive con ellos.
- ~~Si el Gold SCD alcanza sin cambios de código.~~ No alcanza (ver la corrección del punto 2). Decidir si se extiende o se crea un componente de consolidación que lo reutilice.
