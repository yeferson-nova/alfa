# Sesión con Julio Mesías, 2026-12-10: cómo quedó el gestor en QA

Julio muestra en la consola de QA lo que entregó GFT y el cambio que hizo Manuel. Notas tomadas en vivo a partir de la transcripción y las capturas. Lo que se ve en la consola queda como **observado en QA**; no está validado en el código. Las interpretaciones se marcan como tales.

## 1. Parametrización: GFT frente a Manuel (Julio, 10:44)
- **Lo que entregó GFT:** la configuración de las funciones de cada archivo está en registros de DynamoDB, "muchísimos". Julio dice que manejarlos "es un miércolero" y que no es lo conveniente. Falta el nombre de la tabla.
- **Lo que dejó Manuel:** el job lee un JSON por archivo con la longitud, el tipo de dato y las demás reglas. Así quedaron dos casos:
  - **cargue único** (Campos Única Vez, de Reserva Matemática);
  - **previsional** (Primas Previsional).
- Esos dos casos se ejecutan **a mano**; todavía no están programados.
- Opinión de Julio: los parámetros deberían quedar como cargue único o como previsional, no con los registros de DynamoDB.
- Julio confirma que son 8 archivos. La transcripción dice "88 archivitos"; por el contexto, son los 8 parámetros.

## 2. Step Function `niif-qa-gestor-archivos` (captura de la consola)
- Ejecución `8db4b8af-1a79-4529-8860-d0194eb6b0ed`: **ejecutada correctamente**, tipo Standard.
- 29 de septiembre de 2026, de 11:05:08 a 11:12:20 (UTC-05:00): 7 min 12 s, 30 transiciones de estado.
- Rol de IAM `niif-qa-gestor-archivos`.
- Falta ver qué caso procesó (entrada de la ejecución).

## 3. Bucket de landing en QA: `alfa-datalake-qa-langding`
- El nombre real del bucket lleva "langding", no "landing".
- La IaC declara para el gestor `<proyecto>-<amb>-landing`. Está **sin validar** cuál de los dos buckets usa el gestor en QA.
- Tiene 17 objetos en la raíz:
  - **Carpetas de los 8 parámetros:** `NIIF17_IPCTASATECNICA/`, `NIIF17_PRIMALIQUIDEZ/`, `NIIF17_GASTOS/`, `NIIF17_DESLIZAMIENTO/`, `NIIF17_FACTORCAMBIOBENEFICIARIOS/`, `NIIF17_TABLASMORTALIDADNIIF4/`, `NIIF17_TABLASMORTALIDADNIIF17/`, `NIIF17_FACTORMEJORATABLASMORTALIDADNIIF17/`.
  - **Otras carpetas:** `NIIF_ULAES/`, `NIIF17_ARCHIVO_CESION_PREVISIONAL_3/`, `NIIF17_CAMPOS_UNICA_VEZ/`, `NIIF17_PREVISIONAL/`, `NIIF17_PREVISIONAL_2/`, `NIIF17_PRIMAS_PREVISIONAL/`, `NIIF17_ULAES_GENERALES/`, `NIIF17_ULAES_VIDA/`.
  - **Un archivo:** `Paquete_RM.txt` (120,3 KB, 27 de abril de 2026).
- Las carpetas de los parámetros **no** están en el repo `cfg-datalake-niif-params-s3-landing`: se crearon por fuera de él.

## 4. Carpetas de cada parámetro (Julio, 10:47)
- `IN`: ahí se deja el archivo que se va a leer.
- `OUT`: ahí queda el archivo cuando pasa las validaciones.
- `ERROR`: ahí queda cuando no las pasa. Estructura observada: `NIIF17_IPCTASATECNICA/ERROR/IPCTASATECNICA/fecha_carga=<AAAA-MM-DD HH:MM:SS>/`.
- `NIIF17_IPCTASATECNICA/ERROR/IPCTASATECNICA/` tiene 10 cargas rechazadas:

| Fecha | Horas (`fecha_carga`) |
|---|---|
| 2025-10-30 | 15:53:07 |
| 2025-11-10 | 16:45:39 |
| 2025-11-11 | 17:24:37, 18:05:50, 18:21:58 |
| 2026-03-03 | 18:24:52, 18:42:57 |
| 2026-03-06 | 12:03:28 |
| 2026-05-25 | 10:13:01 |
| 2026-06-09 | 11:47:54 |

- Falta ver qué hay en `IN` y `OUT` de los parámetros y qué componente escribió esas carpetas: la solución de GFT o el gestor de Manuel.

## 5. El bucket `langding` es de GFT (Julio, 10:47)
- El nombre está mal escrito ("langding" en vez de "landing"). Así lo dejó GFT al terminar el desarrollo y nunca se corrigió.
- Buckets de la cuenta QA (`ALFA-DATALAKE-QA`, 33 de uso general) relacionados con este flujo:

| Bucket | Creado |
|---|---|
| `alfa-datalake-qa-langding` | 27 de septiembre de 2024 |
| `alfa-datalake-qa-bronce` | 6 de septiembre de 2024 |
| `alfa-datalake-qa-silver` | 6 de septiembre de 2024 |
| `alfa-datalake-qa-gold` | 6 de septiembre de 2024 |
| `alfa-datalake-qa-assets` | 6 de septiembre de 2024 |
| `alfa-datalake-qa-prm` | 20 de octubre de 2025 |
| `alfa-datalake-qa-configuracion-niif17` | 24 de agosto de 2026 |

- La captura no llega a los buckets `niif-qa-*`, así que no se ve si existe `niif-qa-landing`, el que declara la IaC para el gestor de Manuel. Sigue sin validar.

## 6. Reglas del archivo de entrada (Julio)
- El archivo se deja en `IN` y debe tener el nombre y la extensión exactos. Con otro nombre, otra extensión u otro formato, la ejecución debe fallar.
- IPC Tasa Técnica pertenece a la funcionalidad 1.

## 7. Ejecución manual con la solución de GFT (Julio, consola de Glue)
- Job `datalake-qa-files-bronce-quality`, modificado por última vez el 10/6/2026 a la 1:25:34 p. m. Etiquetas: `Environment=qa`, `Layer=Analytics`, `ManagedBy=Terraform-Terragrunt`, `Owner=NIIF`, `Project=NIIF17`.
- Parámetros del job:

| Parámetro | Valor mostrado |
|---|---|
| `--CASE_USE_EVALUATE` | `["NIIF17_IPCTASATECNICA"]` |
| `--CERTIFICATE` | `False` |
| `--PERIOD` | `202501` |
| `--TABLES_PARAMS` | `{"acn":"datalake-qa-artefacto-cor` (texto cortado en la captura) |

- Procedimiento para cada carga:
  1. editar `--CASE_USE_EVALUATE` con la carpeta del parámetro (por ejemplo `["NIIF17_IPCTASATECNICA"]`);
  2. poner el `--PERIOD`;
  3. guardar el job y ejecutarlo.
- Es decir, cada carga **cambia la definición del job en la consola**.
- **Validado en la IaC** (`iac-analytics-datalake-niif`, `stacks/analytics/glue_jobs/parameters.tf:694-717`):
  - el job usa el rol `bronce_layer`;
  - sus valores por defecto son `--CERTIFICATE = "False"`, `--CASE_USE_EVALUATE = ["NIIF17_ARCHIVO_CESION_PREVISIONAL_3"]` y `--PERIOD = "202501"`. El valor de IPC que se ve en QA lo pusieron en la consola, así que **QA difiere de la IaC**;
  - `--TABLES_PARAMS` apunta a 4 tablas de DynamoDB. Es la configuración "por artefacto" de GFT que mencionó Julio (sección 1):

| Clave | Tabla |
|---|---|
| `artefacto` | `datalake-<amb>-artefacto` |
| `acn` | `datalake-<amb>-artefacto-concepto-nota-params` |
| `concepto` | `datalake-<amb>-concepto` |
| `nota` | `datalake-<amb>-nota` |

- **Nombre del job por ambiente** (validado en la IaC): `${var.prefix}-${terraform.workspace}-files-bronce-quality` (`parameters.tf:694`), con `prefix = "datalake"` (`common/common.tfvars:23`).

| Ambiente | Job | Declarado en la IaC |
|---|---|---|
| DEV | `datalake-dev-files-bronce-quality` | Sí (`used_jobs`, `parameters.tf:1652`) |
| QA | `datalake-qa-files-bronce-quality` | Sí (`parameters.tf:1681`; Julio lo mostró en la consola) |
| PRD | No existe | No: PRD solo declara `job_alfprd_general_bronce_extract` y `job_alfprd_general_bronce_quality` (`parameters.tf:1706-1710`) |

- Esto coincide con lo que dijo Zulmira: la solución de GFT no está en producción.
- Las mismas 4 tablas las usan los jobs `files-gold-source` (`parameters.tf:1336`) y `prm-historic` (`parameters.tf:1491`).
- El stack `database` de esa misma IaC declara, además, `tipo-artefacto`, `tipo-concepto`, `tipo-nota` y varias tablas `adm-*` (`stacks/database/parameters.tf:16-204`): `adm-lote-cargue`, `adm-cargue`, `adm-periodo-cargue` y otras.
- *Por confirmar:* qué hace `--CERTIFICATE`. El script no está en ningún repo.

## 8. Prueba en vivo: carga de IPC Tasa Técnica (Julio, 10:52)
1. Julio revisa qué periodo está cargado. Dice "septiembre 26"; parece ser 202609 (*por confirmar*).
2. Edita el Excel de prueba para cambiar el periodo. La transcripción dice "cambiarle todo esto [...] por 106"; no se entiende el valor.
3. Sube el archivo a mano desde la consola de S3 a `alfa-datalake-qa-langding/NIIF17_IPCTASATECNICA/IN/`, con las opciones por defecto: cifrado del bucket, sin etiquetas y sin metadatos. No queda registrado quién subió el archivo, salvo lo que guarde CloudTrail (sin validar).
4. En el job `datalake-qa-files-bronce-quality` deja `--CASE_USE_EVALUATE = ["NIIF17_IPCTASATECNICA"]` y cambia `--PERIOD` a `202612`.
- Julio: "aquí se deja el nombre del archivo que se va a leer y el periodo". El valor es el nombre de la carpeta del caso (`NIIF17_IPCTASATECNICA`), no el del archivo.
- El periodo lo escribe a mano quien ejecuta; no sale del archivo.

## 9. Validación y crawler de Bronce (Julio, 10:57 a 11:00)
- El job `datalake-qa-files-bronce-quality` lee el archivo y valida el tipo de dato y el nombre. Si algo falla, deja el registro del error. En la prueba, el archivo pasó las validaciones.
- Después del job se ejecuta **a mano** el crawler.
- **Crawler `datalake-qa-files-bronce`** (consola):
  - tipo Customer managed, descripción "Glue crawler for Files Bronce Prophet";
  - prefijo de tabla `files_`, base `datalake-qa-bronce-catalog-db`;
  - 20 ejecuciones en el historial.
- **Última ejecución del crawler:** 2026-12-10 de 15:59:11 a 16:00:20 UTC, con 11 cambios de tabla y 2 de partición.
  - **Particiones agregadas:**
    - `files_ipctasatecnica`: `2026-12-10 10:57:38`, la carga que acaba de hacer Julio;
    - `files_campos_unica_vez`: `2026-09-29 16:05:08`. Coincide con la hora de inicio de la ejecución de la Step Function `niif-qa-gestor-archivos` del 29 de septiembre (11:05:08 en UTC-05:00).
  - **Tablas actualizadas:** `files_campos_unica_vez` y 9 tablas con nombre `files_fecha_carga_2026_<mes>_<día>_<hora>`, de mayo a septiembre de 2026.
- **Validado en la IaC** (`iac-analytics-datalake-niif`, `stacks/analytics/glue_crawlers/parameters.tf:359-394`): el crawler de GFT `files-bronce` tiene las mismas 12 rutas de Bronce que el crawler del gestor de Manuel (`crawler-previsional-bronze`, en la IaC `operations-manager`), entre ellas las 8 de los parámetros y `NIIF17_CAMPOS_UNICA_VEZ`. **Dos crawlers catalogan los mismos datos** en la misma base: uno con prefijo `files_` y otro sin prefijo.
- *Interpretación, por confirmar:* las tablas `files_fecha_carga_*` parecen carpetas de partición que el crawler tomó como tablas sueltas. Son basura en el catálogo.

## 10. Datos cargados en Bronce: consulta de Athena (Julio, 11:00)
- Consulta sobre la tabla de Bronce de IPC: 264 filas, 47,79 KB analizados, 1,5 s.
- Columnas: `no_registro`, `periodo`, `t`, `ipc`, `tasa_tecnica`, `inactivar`, `id_lote_cargue`, `fecha_carga`.
- Lo que se ve en los datos:
  - **Tipos:** `periodo` (`202612.0`), `t` (`80.0`) e `inactivar` (`0.0`) quedan como números decimales. El modelo BRZ define `PERIODO` como `CHAR(6)` y `T` como entero.
  - **Lote:** `id_lote_cargue` vale 0 en las filas visibles; el lote de cargue no se llena.
  - **Fecha de carga:** `fecha_carga` = `2026-12-10 10:57:38`, la hora local de la carga.
  - **Decimales:** algunos valores muestran ruido de punto flotante (`6.069999999999999`, `3.9800000000000004`).
- Julio: Bronce guarda **todo lo que se ha cargado** (cada carga es una partición `fecha_carga`); PRM guarda solo lo activo.
- 264 filas son 4 cargas de 66 filas, el tamaño del `SRC` de la prueba de escritorio de IPC (*inferencia, por confirmar*).
- En el panel de Athena se ven también tablas de otra base: `_control_scd`, `historico`, `niif_prima_previsional`, `reserva_matematica_cargue_unico` y las `scd_*` de las mallas.

## Datos que cambian el inventario de la T5
- **A1 (carpetas de landing):** en QA ya existen para los 8 parámetros. Falta llevarlas al repo y confirmar el bucket.
- **D8 (qué se retira de GFT):** la configuración de GFT vive en las tablas de DynamoDB `artefacto`, `artefacto-concepto-nota-params`, `concepto` y `nota` (validado en la IaC). Las usan también `files-gold-source` y `prm-historic`. La carga se hace editando el job en la consola. El bucket `alfa-datalake-qa-langding` es de GFT.
- **A1:** las carpetas de los 8 parámetros que se ven en `alfa-datalake-qa-langding` son de la solución de GFT, no del gestor de Manuel.
- **A3 (control de quién sube):** hoy la carga es manual desde la consola de S3, con un usuario administrador de QA, y no deja registro propio de quién subió el archivo.
- **C2 (JSON de validación):** el periodo hoy lo da quien ejecuta (`--PERIOD`). En la solución nueva hay que definir si se lee del archivo (IPC trae `PERIODO`) o de la ejecución.
- **D2 (choque de catálogos):** confirmado en la IaC: los crawlers `files-bronce` (GFT) y `crawler-previsional-bronze` (Manuel) recorren las mismas 12 rutas. En QA el de GFT además dejó 9 tablas `files_fecha_carga_*`.
- **D1 y E1 (Bronce):** la solución de GFT guarda en Bronce los números como decimales (`periodo 202612.0`) y no llena `id_lote_cargue`. La solución nueva debe respetar los tipos del modelo BRZ y el lote.
