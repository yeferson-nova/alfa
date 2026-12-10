# Reunión del 2026-12-09: gestor de archivos y cargue de parámetros NIIF 17

Notas tomadas de las capturas de pantalla que se compartieron en la reunión. Se van completando a medida que llegan más datos.

## Asistentes (según la reunión de Teams)
- Víctor Daniel Cortés Restrepo (presentó la lámina de parámetros).
- Julio Alberto Mesías Guzmán (compartió el archivo `Tablas Origen GestOper.txt`).
- Zulmira Olivero y Andrés Mauricio (nombres tal como aparecen en pantalla, apellidos cortados).

## 1. Los parámetros (captura `02-lista-de-parametros.jpg`)
Lámina "Parámetros": NIIF 17 estableció la necesidad de implementar una solución para realizar el cargue de los diferentes parámetros. Son 8:

| N.º | Parámetro |
|---|---|
| 1 | IPC Tasa Técnica |
| 2 | Prima Liquidez |
| 3 | Deslizamiento |
| 4 | Gastos |
| 5 | Factor Cambio Beneficiarios |
| 6 | Tablas Mortalidad NIIF 4 |
| 7 | Tablas Mortalidad NIIF 17 |
| 8 | Factor Mejora Tablas Mortalidad NIIF 17 |

## 2. Funcionalidades y orden de ejecución (captura `01-funcionalidades-y-orden-de-ejecucion.jpg`)
Archivo `Tablas Origen GestOper.txt`. Cada parámetro tiene una tabla en Bronce (`files_<parametro>`, base `datalake-<amb>-bronce-catalog-db`) y una tabla en PRM (`niif_prm_<parametro>`, base `datalake-<amb>-niif-prm`). En la captura el ambiente es QA.

| Funcionalidad | Parámetros |
|---|---|
| 1 | IPCTASATECNICA |
| 2 | GASTOS y PRIMALIQUIDEZ |
| 3 | DESLIZAMIENTO y FACTORCAMBIOBENEFICIARIOS |
| 4 | TABLASMORTALIDADNIIF4, TABLASMORTALIDADNIIF17 y FACTORMEJORATABLASMORTALIDADNIIF17 |

Orden de ejecución que figura en el archivo (con prefijo `datalake-<amb>-`):
1. Job `files-bronce-quality`.
2. Crawler `files-bronce` y crawler de `logs_validation`.
3. Job `prm-historic`.
4. Crawler `niif-prm`.

### Qué diferencia a cada funcionalidad (captura `10-funcionalidades-por-clave.jpg`)
Lámina "Funcionalidades": las 4 se distinguen por la **clave con la que opera** el parámetro.

| Funcionalidad | Opera por | Parámetros |
|---|---|---|
| 1 | Periodo e identificador | IPC Tasa Técnica |
| 2 | Identificador único y fecha de inicio de vigencia del parámetro | Prima Liquidez, Gastos |
| 3 | Identificador y fecha de inicio de vigencia del parámetro | Deslizamiento, Factor Cambio Beneficiarios |
| 4 | Identificador | Tablas Mortalidad NIIF 4, Tablas Mortalidad NIIF 17, Factor Mejora Tablas Mortalidad NIIF 17 |

Por eso son 4 funcionalidades y no 8: cada una cambia la regla de cuándo un registro nuevo reemplaza a uno anterior (por periodo, por fecha de inicio de vigencia o solo por identificador). Interpretación nuestra de la lámina; confirmar con Víctor.

## 2.1 Premisas de la solución (captura `03-premisas-de-la-solucion.jpg`)
NIIF 17 tiene cuatro premisas para cumplir el requerimiento:
1. Se guarde la historia de cada uno de los parámetros.
2. La gestión de cada parámetro la realice el área usuaria.
3. Sea una solución paramétrica.
4. Sea una solución que funcione a nivel de servicio.

## 2.2 Pruebas de escritorio (capturas `04-pruebas-de-escritorio-lista.jpg` y `05-pruebas-de-escritorio-hoja-src.jpg`)
- Se hicieron 8 pruebas de escritorio, una por parámetro, para definir cómo funciona cada uno. Son 8 libros de Excel con el nombre `NN_PruebaEscritorio_ParametrosActuariales_<Parametro>_V1.0`: 01 IpcTasaTecnica, 02 PrimaLiquidez, 03 Deslizamiento, 04 Gastos, 05 FactorCambioBeneficiarios, 06 TablasMortalidadNiif4, 07 TablasMortalidadNiif17 y 08 FactorMejoraTablasMortalidadNiif17.
- Se evidenciaron **4 funcionalidades compartidas** entre los 8 parámetros (las del punto 2).
- Ejemplo mostrado (IpcTasaTecnica, hoja `SRC`, pestaña `IpcTasaTecnica_SRC_1`): es la hoja que diligenciarían los usuarios funcionales. Columnas: `PERIODO` (ejemplo 202412), `T` (55 a 73), `IPC`, `TASA_TECNICA` e `INACTIVAR` (en 0).
- Colores de la hoja: verde = atributos de cambio frecuente; azul = atributo llave; violeta = atributo que se usa cuando se requiere inactivar directamente una configuración.

## 2.3 Hojas de cada prueba de escritorio (capturas `06`, `07` y `08`)
Cada libro de Excel tiene una hoja por etapa. Ejemplo con IpcTasaTecnica:

| Hoja | Para qué sirve | Columnas del ejemplo |
|---|---|---|
| `SRC_1` | La diligencian los usuarios funcionales | `PERIODO`, `T`, `IPC`, `TASA_TECNICA`, `INACTIVAR` |
| `PRM_1` | Define el universo histórico del catálogo del parámetro (`06-hoja-prm-universo-historico.jpg`) | `PERIODO`, `PER_FEC_INI_VIG`, `PER_FEC_FIN_VIG`, `T`, `IPC`, `TASA_TECNICA`, `FEC_INI_VIG_REG`, `FEC_FIN_VIG_REG`, `ACTIVO` |
| `PRS_1` | Define el proceso de consulta de los registros activos (`07-hoja-prs-consulta-activos.jpg`) | Las mismas de `PRM_1` |
| `OUT_A1` | Salida de los registros actuales, que los usuarios podrán consultar en certificación (`08-hoja-out-a1-salida-certificacion.jpg`) | `PERIODO`, `T`, `IPC`, `TASA_TECNICA`, `INACTIVAR` |

- En `PRM_1` y `PRS_1` los colores son: verde = atributos de cambio frecuente; azul = atributo llave; crema = atributo cuya responsabilidad es de la automatización (las fechas de vigencia, las fechas de registro y `ACTIVO`).
- En el ejemplo, la vigencia del periodo va de 1/12/2024 a 31/12/2024, la fecha de inicio de registro es 28/11/2024, la fecha fin de registro está vacía y `ACTIVO` es 1.
- La captura muestra más pestañas a la derecha de `OUT_A1`, que no se alcanzan a leer.

## 2.3.1 Hoja `OUT_B1`: consulta de históricos (captura `09-hoja-out-b1-historicos-a-una-fecha.jpg`)
- `OUT_B1` es la salida de los registros históricos **hasta una fecha determinada**, que los usuarios podrán consultar en certificación. Tiene las mismas columnas de `PRM_1` (periodo, vigencias, fechas de registro y `ACTIVO`).
- Se entiende que el negocio solicita poder consultar el histórico a una fecha. Con `OUT_A1` (vigentes) y `OUT_B1` (históricos a una fecha) hay dos salidas de consulta.
- En la barra de pestañas aparecen además `SRC_2` y `PRM_2`, que corresponden a una segunda carga del mismo parámetro; no se alcanzan a ver sus datos.

## 2.5 Flujo de la solución (captura `11-flujo-solucion.jpg`)
Diagrama "Flujo Solución", en AWS, cuenta `alfa-datalake`, región us-east-1. Contiene una máquina llamada `gestionar_parametros` con dos bloques, y una lambda de notificación.

```
(1) Usuario deja el archivo ──► S3 Archivos / IN
                                     │
(2) gestor_archivos ◄────────────────┘
      ETL ◄──► Dynamo (base de administración)
      ETL ──► Zona Bronce
                │
(3) gestor_parametros
      ETL ──► Crawler ──► Catalog
      ETL ◄──► Dynamo (base de administración)
      ETL ──► Zona Bronce
                │
        consultaCatalogo (consulta al catálogo)
                │
(4) Lambda generarNotificaciónCertificación
      ├──► emailCertificación (correo)
      ├──► Administración Notificaciones (Dynamo)
      └──► S3 Archivos / OUT o ERROR ◄── el usuario recoge el resultado
```

- Paso 1: el usuario deposita el archivo en el bucket, carpeta `IN`.
- Paso 2: `gestor_archivos` es un ETL que valida el archivo; usa una base Dynamo de administración y escribe en Zona Bronce.
- Paso 3: `gestor_parametros` es otro ETL que carga el parámetro; después corre un crawler y actualiza el catálogo. También usa una base Dynamo de administración y Zona Bronce.
- Paso 4: tras consultar el catálogo, una lambda genera la notificación de certificación, envía el correo y registra en Dynamo; el resultado queda en `OUT` o `ERROR` para el usuario.
- Esto corresponde a lo que ya existe en nuestro proyecto de forma parcial: la Step Function `niif-<amb>-gestor-archivos` (paso 2), los jobs de Bronce y PRM (paso 3) y las lambdas de notificación y certificación (paso 4). La correspondencia exacta es interpretación nuestra.

## 2.6 Decisión de diseño: del modelo relacional al gestor de archivos con consolidación
- La solución de ellos estaba amarrada a un **modelo relacional**. El ejercicio nuevo la lleva al **gestor de archivos que ya existe** (el nuestro, sobre S3, Glue y Step Functions), al que se le agrega un **componente de consolidación**.
- El componente de consolidación **respeta las 4 funcionalidades**: según el parámetro, toma la funcionalidad que le corresponde, y esa funcionalidad define **cómo se consolida la historia** (la clave con la que un registro nuevo reemplaza al anterior y cómo se cierra la vigencia).

```
Parámetro recibido ──► tabla parámetro → funcionalidad (1, 2, 3 o 4)
                                │
                                ▼
                  consolidación según la clave de la funcionalidad
                                │
                  ┌─────────────┴─────────────┐
                  ▼                           ▼
        vigentes completos (OUT_A1)   histórico a una fecha (OUT_B1)
```

- Consecuencia para el diseño: la correspondencia parámetro → funcionalidad debe ser **configuración** (en el JSON del parámetro), no código; así agregar un parámetro nuevo no cambia el componente.

## 2.7 Quién hace qué
- El usuario sube los archivos al S3 (carpeta `IN`) y de ahí pasan al **gestor de archivos**, que es la Step Function. Es el punto de entrada de todo el flujo.
- Por confirmar: si el paso del S3 a la Step Function es automático (evento al llegar el archivo) o si el usuario lo inicia.

## 2.4 Cómo se ejecuta (lo que se dijo en la reunión)
- Cada vez que se ejecuta un parámetro, el flujo trabaja con el conjunto **completo de los registros vigentes** de ese parámetro, y no solo con las filas nuevas.
- Además de la salida de vigentes (`OUT_A1`), genera la **salida histórica** (`PRM_1`).
- Queda por confirmar si la ejecución es por parámetro o por funcionalidad (las 4 funcionalidades agrupan los 8 parámetros).

## 3. Lo que se verificó en el código (2026-12-09)
- Los dos jobs y los crawlers están declarados en la IaC `iac-analytics-datalake-niif` (`stacks/analytics/glue_jobs/parameters.tf`). El job `prm-historic` recibe `--FUNCTION_TO_EVALUATE` con `Funcionalidad_1` a `Funcionalidad_4`, igual que el archivo de la reunión.
- Los scripts de los jobs (`files_bronce_dev_quality_extract.py` y `params_prm_dev_historic.py`) no están en ningún repo; solo se referencian en S3.
- Ninguna Step Function, lambda ni job de los repos encadena esos pasos ni lee las tablas `files_*` o `niif_prm_*`. No se descarta una Step Function o un schedule creado en la consola de AWS.
- La Step Function `niif-<amb>-gestor-archivos` solo procesa el Excel de Campos Única Vez; no carga estos parámetros. Detalle en la memoria del proyecto.

## 4. Pendiente de confirmar
- Quién ejecuta los 4 pasos y cómo (a mano, programado o con Step Function).
- Con qué frecuencia entrega el área usuaria cada Excel y cómo llega a landing. El formato parece ser Excel con una hoja `SRC` (los 6 CSV de `Docs` serían la salida ya cargada); confirmar.
- Quién consulta las tablas `niif_prm_*` al final.
- Cómo maneja `prm-historic` las vigencias.
