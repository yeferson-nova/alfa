# T5. Inventario de componentes (refinamiento técnico)

Lista de lo que hay que construir, modificar o configurar para operacionalizar el gestor de parámetros actuariales. Es la base para contar tareas y estimar esfuerzo; **aquí no hay estimaciones**. Revisado el 2026-12-09 contra el código de los repos (ramas `quality` del 2026-11-12) y la IaC.

Convenciones:
- **Tipo:** `Nuevo` (no existe), `Modificar` (existe y cambia), `Reutilizar` (existe y se usa tal cual o con un ajuste menor), `Configuración` (JSON o carpetas, sin código).
- **Responsable:** `Desarrollo` (nosotros) o `DevOps` (IaC y despliegue). Los cambios de IaC los preparamos nosotros como insumo; los aplica DevOps.
- **Decisión:** si el componente depende de una decisión abierta (sección "Decisiones que cambian el inventario").

## Flujo de referencia
```
[A] Usuario sube Excel ─► landing NIIF17_<PARAMETRO>/IN
        │  evento
        ▼
[B] Step Function gestor de archivos (caso = parámetro)
        │
        ├─► [C] Validación (job gestor) ── rechazo ─► ERROR + [H] correo de rechazo
        │
        ├─► [D] Bronce + crawler
        ├─► [E] Consolidación por funcionalidad ─► zona PRM + crawler
        ├─► [F] Salida A (vigentes) ─► SFTP de FIS ─► Prophet
        └─► [H] correo de carga exitosa

[G] Salida B (históricos a una fecha), bajo demanda
```

## A. Entrada y disparo

| ID | Componente | Tipo | Repo o lugar | Qué hay hoy (verificado) | Qué hay que hacer | Responsable | Decisión |
|---|---|---|---|---|---|---|---|
| A1 | Carpetas de landing por parámetro | Configuración | `cfg-datalake-niif-params-s3-landing` | En el repo solo existen `NIIF17_CAMPOS_UNICA_VEZ` y `NIIF17_PRIMAS_PREVISIONAL`. En QA (consola, 2026-12-10) las 8 carpetas `NIIF17_<PARAMETRO>` existen en el bucket `alfa-datalake-qa-langding`, que es de la solución de GFT (Julio), no del gestor de Manuel | Llevar las 8 carpetas al repo y confirmar qué bucket usa el gestor (la IaC dice `<proyecto>-<amb>-landing`) | Desarrollo | |
| A2 | Disparo al subir el archivo | Nuevo | IaC `iac-analytics-datalake-niif-operations-manager` (stack de almacenamiento y Step Functions) | No hay en la IaC ninguna regla de evento de S3 ni de EventBridge sobre landing; la Step Function se inicia a mano | Regla que, al crear un objeto en `NIIF17_<PARAMETRO>/IN/`, inicie la Step Function con el parámetro como entrada. Habilitar los eventos del bucket de landing | DevOps (diseño nuestro) | D2 |
| A3 | Control de quién sube y registro de usuario y fecha | Nuevo | IAM o política del bucket de landing; registro en DynamoDB o CloudTrail | No hay. Lo exige la hoja `RESUMEN` de `Parametros NIIF17.xlsx` | Limitar la escritura en `IN` a los usuarios autorizados de Actuaría y guardar quién subió cada archivo y cuándo | DevOps y Desarrollo | D7 |

## B. Orquestación

| ID | Componente | Tipo | Repo o lugar | Qué hay hoy (verificado) | Qué hay que hacer | Responsable | Decisión |
|---|---|---|---|---|---|---|---|
| B1 | Step Function del gestor | Modificar o Nuevo | IaC `operations-manager`, `stacks/app-integration/step_functions/datafiles/niif_sfn_gestor_archivos.json` | 27 estados con el caso Campos Única Vez fijo: `--CONFIG_KEY`, contador de lote, `pipeline_id`, ruta de `OUT`, JSON del Gold y crawlers | Recibir el parámetro como entrada y derivar de él el JSON, el lote, el `pipeline_id` (con la ejecución), las rutas y la funcionalidad. Rama de rechazo directa. Estados nuevos: consolidación, salida A y correos | Desarrollo (definición), DevOps (despliegue) | D1 |
| B2 | Permisos del rol de la Step Function | Modificar | IaC `operations-manager`, `step_functions/parameters.tf` (bloque `gestor_archivos`) | Solo lee `landing/NIIF17_CAMPOS_UNICA_VEZ/OUT/*`; jobs `gestor-archivos` y `gold-scd`; 3 crawlers | Agregar las rutas de los 8 parámetros, los jobs y crawlers nuevos, y el envío de correo si lo hace la Step Function | DevOps (insumo nuestro) | D1, D5 |
| B3 | Estado de la ejecución | Modificar | DynamoDB `niif-<amb>-pipeline-estado` (desde B1) | `pipeline_id` fijo: solo queda la última ejecución. El crawler de Bronce no maneja `CrawlerRunningException` | `pipeline_id` por parámetro y ejecución; manejar el crawler ocupado | Desarrollo | |

## C. Validación (gestor de archivos)

| ID | Componente | Tipo | Repo o lugar | Qué hay hoy (verificado) | Qué hay que hacer | Responsable | Decisión |
|---|---|---|---|---|---|---|---|
| C1 | Job `gestor_archivos_previsional.py` | Modificar | `data-datalake-niif-primas-previsional-glue-job`, `src/jobs/` (1.640 líneas) | Valida por JSON. No lee `--LOTE_CARGUE_ID` (en Bronce queda 0), no lee el bloque `validaciones`, no valida duplicados por llave; el rechazo solo se nota porque falta el archivo en `OUT` | Leer el lote; devolver un resultado estructurado (aceptado o rechazado, con los motivos) que la Step Function use para decidir; duplicados por llave; dominio de `INACTIVAR` (0 o 1) | Desarrollo | |
| C2 | JSON de validación por parámetro (8) | Configuración | `cfg-datalake-niif-config-s3` | No existe ninguno | Un JSON por parámetro: nombre, hoja `SRC`, columnas, orden, tipos, obligatorios, dominios, rutas, funcionalidad | Desarrollo | D4 |
| C3 | JSON global del gestor | Modificar (si aplica) | `cfg-datalake-niif-config-s3`, `src/previsional/json_global_gestor_archivos.json` | Valores por defecto y columnas del log de validación | Ajustar si cambia el formato de los motivos de rechazo | Desarrollo | |
| C4 | Permisos del rol del job del gestor | Modificar | IaC `operations-manager`, `stacks/analytics/glue_jobs/data.tf` (`gestor_archivos_previsional_job_policy`) | Permisos solo para rutas de Campos Única Vez y Primas Previsional | Agregar landing y Bronce de los 8 parámetros | DevOps (insumo nuestro) | |
| C5 | Deuda técnica del job | Modificar | Mismo repo | Sin carpeta de pruebas; el código tiene comentarios; el borrado del archivo de `IN` ignora errores; ejecuciones simultáneas chocan en `/tmp` | Cerrarla en las partes que se toquen, con pruebas | Desarrollo | |

## D. Bronce y catálogo

| ID | Componente | Tipo | Repo o lugar | Qué hay hoy (verificado) | Qué hay que hacer | Responsable | Decisión |
|---|---|---|---|---|---|---|---|
| D1 | Rutas de Bronce y crawler del gestor | Reutilizar | IaC `operations-manager`, `glue_crawlers/parameters.tf` (`crawler-previsional-bronze`) | El crawler ya incluye las 8 rutas `NIIF17_<PARAMETRO>/<PARAMETRO>/` | Verificar que lo que escribe el gestor coincide con el modelo BRZ (`NO_REGISTRO`, `ID_LOTE_CARGUE`) y si Bronce acumula lotes o se sobrescribe (hoy `overwrite`) | Desarrollo | |
| D2 | Choque con el catálogo de GFT | Revisar | IaC `iac-analytics-datalake-niif` (crawler `files-bronce`, prefijo `files_`) | Las mismas rutas de Bronce las lee otro crawler que crea las tablas `files_*` en la misma base | Decidir qué crawler queda, para no tener dos tablas por parámetro. Verificar en la consola | DevOps y Desarrollo | D8 |

## E. Consolidación

| ID | Componente | Tipo | Repo o lugar | Qué hay hoy (verificado) | Qué hay que hacer | Responsable | Decisión |
|---|---|---|---|---|---|---|---|
| E1 | Componente de consolidación por funcionalidad | Modificar o Nuevo | `scd_gestor_archivos_previsional.py` (912 líneas, mismo repo) o job nuevo | SCD tipo 2 por llave y hash; vigencia con la hora de la ejecución; `cerrar_ausentes` en `true` por defecto; no lee `INACTIVAR` | Las 4 reglas de vigencia de negocio (periodo; fecha de inicio del usuario; fecha asignada), cierre en la nueva fecha de inicio menos un día, baja por `INACTIVAR`, versión nueva sin cambio de valor (funcionalidad 4), llaves ausentes siguen activas, lote de cargue | Desarrollo | D3 |
| E2 | JSON de consolidación por parámetro (8) | Configuración | `cfg-datalake-niif-config-s3` | No existe ninguno | Funcionalidad, llaves, columnas de valor y columnas de control del modelo PRM | Desarrollo | D4 |
| E3 | Destino de la historia y su crawler | Reutilizar o Nuevo | Bucket y base PRM (`NIIF/PRM_<PARAMETRO>/`, crawler `niif-prm`, IaC `iac-analytics-datalake-niif`) o Gold del gestor | Existen el bucket PRM, la base `niif-prm` y su crawler (los usa la solución de GFT) | Definir dónde queda la historia y dar permisos al job | DevOps y Desarrollo | D3, D8 |
| E4 | Carga inicial de la historia existente | Nuevo | Tablas `niif_prm_*` de la solución de GFT | Hay historia cargada en QA con la solución de GFT | Decidir si se migra o se arranca de cero, y cómo | Desarrollo | D8 |

## F. Salida A (vigentes a FIS)

| ID | Componente | Tipo | Repo o lugar | Qué hay hoy (verificado) | Qué hay que hacer | Responsable | Decisión |
|---|---|---|---|---|---|---|---|
| F1 | Generador de la salida A | Nuevo | Paso del job de consolidación o job propio | No existe | Todos los vigentes del parámetro, con las columnas del `SRC`, en el formato y con el nombre que espera Prophet | Desarrollo | D6 |
| F2 | Entrega al SFTP de FIS | Reutilizar | `sc-datalake-niif-send-via-sftp-lambda` (sube lo que llega a `export/` del bucket de transporte) | Inactiva en DEV; nunca se probó de punta a punta; acepta la clave del servidor sin verificarla | Dejar la salida en la carpeta de transporte que corresponda, activar la lambda y probarla de punta a punta | Desarrollo y DevOps | D6 |
| F3 | Copia de la salida en `OUT` para el usuario | Nuevo (opcional) | Landing `NIIF17_<PARAMETRO>/OUT` | El gestor hoy mueve el archivo original a `OUT` | Definir si además se deja la salida A en `OUT` | Desarrollo | |

## G. Salida B (históricos bajo demanda)

| ID | Componente | Tipo | Repo o lugar | Qué hay hoy (verificado) | Qué hay que hacer | Responsable | Decisión |
|---|---|---|---|---|---|---|---|
| G1 | Consulta de históricos a una fecha | Nuevo | Athena sobre la historia de E3 | No existe | Consulta por parámetro y fecha, con filtro por partición para controlar el costo de Athena | Desarrollo | D9 |
| G2 | Mecanismo de solicitud y entrega | Nuevo | Por definir | No existe | Cómo la pide Actuaría y cómo la recibe | Desarrollo | D9 |

## H. Notificación por SES

| ID | Componente | Tipo | Repo o lugar | Qué hay hoy (verificado) | Qué hay que hacer | Responsable | Decisión |
|---|---|---|---|---|---|---|---|
| H1 | Envío de correos informativos | Nuevo | Por definir | El único envío por SES es el job `notification_certification.py` (`data-datalake-niif-notification-certification-glue-job`), atado a la certificación: exige `certCode`, crea enlaces cortos y lee los registros de certificación en DynamoDB. Se reutilizan el remitente (`--SES_SENDER`), el conjunto de configuración y la lectura de plantillas desde S3 | Enviar el correo de carga exitosa y el de rechazo con los datos de la ejecución | Desarrollo | D5 |
| H2 | Plantillas HTML (2) | Nuevo | `tpl-datalake-niif-email-template-s3`, `src/email-template/` | Hay 6 plantillas, todas de certificación | Plantilla de carga exitosa (parámetro, archivo, registros, vigentes publicados) y de rechazo (parámetro, archivo, motivos) | Desarrollo | |
| H3 | Destinatarios por parámetro | Configuración | JSON del parámetro (C2) | No existe | Lista de correos por parámetro | Desarrollo | D10 |
| H4 | Permiso de SES del componente que envía | Modificar | IaC `operations-manager` | El permiso de SES lo tiene solo el rol del job de notificación; el rol del gestor no | Dar `ses:SendEmail` al componente elegido en D5 | DevOps (insumo nuestro) | D5 |

## I. Pruebas y entrega

| ID | Componente | Tipo | Repo o lugar | Qué hay que hacer | Responsable |
|---|---|---|---|---|---|
| I1 | Pruebas unitarias | Nuevo | Repos de C1 y E1 | Validación y consolidación; casos sacados de las 8 pruebas de escritorio, con todas sus cargas (`SRC_1` a `SRC_4`), incluidos los rechazos | Desarrollo |
| I2 | Pruebas de punta a punta en DEV | Nuevo | DEV | Los 8 parámetros: carga exitosa, rechazo, `INACTIVAR`, correo y llegada a FIS | Desarrollo |
| I3 | Guía para Actuaría | Nuevo | Documento | Cómo diligenciar cada Excel, dónde subirlo y qué significan los correos | Desarrollo |
| I4 | Guía de operación | Nuevo | Documento | Cómo revisar una ejecución, volver a ejecutar y pedir la salida B | Desarrollo |

## Decisiones que cambian el inventario

| ID | Decisión | Opciones | Componentes afectados |
|---|---|---|---|
| D1 | ¿Se generaliza la Step Function existente o se crea una para parámetros? | Generalizar `gestor-archivos` (toca Campos Única Vez) o crear `gestor-parametros` que reutilice los jobs | B1, B2 |
| D2 | ¿Cómo se dispara? | Regla de EventBridge directa a la Step Function, o lambda pequeña que arma la entrada | A2 |
| D3 | ¿La consolidación extiende el Gold SCD o es un job nuevo? | Extender `scd_gestor_archivos_previsional.py` (lo usa Campos Única Vez) o job nuevo que reutilice sus funciones | E1, E3 |
| D4 | Estructura definitiva de cada `SRC` | Pendiente de Víctor (encabezados y columnas de control no coinciden entre el modelo y las pruebas) | C2, E2 |
| D5 | ¿Quién envía los correos? | Modo informativo en el job de notificación, lambda nueva, o envío directo desde la Step Function (integración con SES) | H1, H4, B1, B2 |
| D6 | Canal y formato hacia FIS | Lambda SFTP del bucket de transporte, o `EnvioSftpFis` (bucket `landing-prophet`); carpeta, nombre y formato que espera Prophet | F1, F2 |
| D7 | Control de acceso y registro de usuario | Pendiente con Víctor y Seguridad | A3 |
| D8 | ¿Qué se retira de la solución de GFT? | Jobs `files-bronce-quality` y `prm-historic`, crawlers `files-bronce` y `niif-prm`, tablas `files_*` y `niif_prm_*`, y si se migra su historia | D2, E3, E4 |
| D9 | ¿Cómo se pide y entrega la salida B? | Pendiente con Víctor | G1, G2 |
| D10 | ¿Quién recibe los correos? | Quien subió el archivo o un buzón de Actuaría | H3 |

## Resumen
| Bloque | Componentes | Nuevos | Modificar | Reutilizar | Configuración |
|---|---|---|---|---|---|
| A. Entrada y disparo | 3 | 2 | | | 1 |
| B. Orquestación | 3 | | 3 | | |
| C. Validación | 5 | | 4 | | 1 |
| D. Bronce y catálogo | 2 | | | 1 | 1 (D2, revisión) |
| E. Consolidación | 4 | 1 | 1 | 1 | 1 |
| F. Salida A | 3 | 2 | | 1 | |
| G. Salida B | 2 | 2 | | | |
| H. Notificación | 4 | 2 | 1 | | 1 |
| I. Pruebas y entrega | 4 | 4 | | | |
| **Total** | **30** | **13** | **9** | **3** | **5** |

B1 y E1 cuentan como "Modificar" aunque, según D1 y D3, pueden terminar siendo nuevos.
