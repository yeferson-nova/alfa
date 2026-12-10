# Reunión del 2026-12-09: gestor de archivos y cargue de parámetros NIIF 17

Notas de la reunión. La fuente es la presentación `docs\PresentacionGestorParametrosPatrocinadores_V1.0.pptx` (se cita por número de lámina), la transcripción (`transcripcion.txt`) y la captura `01-funcionalidades-y-orden-de-ejecucion.jpg`, la única que no sale de la presentación. El cruce detallado de lo que dijo Víctor con la presentación, las pruebas de escritorio y el código está en `cruce-transcripcion-ppt.md`.

## Asistentes
- Víctor Daniel Cortés Restrepo (arquitecto de soluciones, presentó el gestor de parámetros).
- Julio Alberto Mesías Guzmán (pruebas; compartió `Tablas Origen GestOper.txt`).
- Zulmira Oliveros Henao.
- Andrés Mauricio Castañeda Castañeda.
- Yeferson Nova Almanza.

## 1. Los parámetros (lámina 3)
NIIF 17 estableció la necesidad de implementar una solución para cargar 8 parámetros. Los pidió Actuaría porque el módulo de parámetros de FIS es muy costoso (Víctor).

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

## 2. Funcionalidades y orden de ejecución actual (captura 01, Notepad de Julio)
Archivo `Tablas Origen GestOper.txt`. Cada parámetro tiene una tabla en Bronce (`files_<parametro>`, base `datalake-<amb>-bronce-catalog-db`) y una en PRM (`niif_prm_<parametro>`, base `datalake-<amb>-niif-prm`). En la captura el ambiente es QA.

| Funcionalidad | Parámetros |
|---|---|
| 1 | IPCTASATECNICA |
| 2 | GASTOS y PRIMALIQUIDEZ |
| 3 | DESLIZAMIENTO y FACTORCAMBIOBENEFICIARIOS |
| 4 | TABLASMORTALIDADNIIF4, TABLASMORTALIDADNIIF17 y FACTORMEJORATABLASMORTALIDADNIIF17 |

Orden de ejecución, hoy **manual** (Julio), con prefijo `datalake-<amb>-`:
1. Job `files-bronce-quality`: valida formato, campos vacíos y nombres de campo, y carga a Bronce.
2. Crawler `files-bronce` y crawler de `logs_validation` (si el archivo falla, queda en la tabla de logs).
3. Job `prm-historic`.
4. Crawler `niif-prm`.

### Qué diferencia a cada funcionalidad (lámina 11)
| Funcionalidad | Opera por | Parámetros |
|---|---|---|
| 1 | Periodo e identificador | IPC Tasa Técnica |
| 2 | Identificador único y fecha de inicio de vigencia | Prima Liquidez, Gastos |
| 3 | Identificador y fecha de inicio de vigencia | Deslizamiento, Factor Cambio Beneficiarios |
| 4 | Identificador | Tablas Mortalidad NIIF 4 y NIIF 17, Factor Mejora |

Víctor: "las funcionalidades son maneras de consolidar la información"; cada una preserva la historia de forma distinta. Cómo consolida cada una, leído en las pruebas de escritorio: `cruce-transcripcion-ppt.md`, sección 6.

## 2.1 Premisas de la solución (lámina 4)
1. Se guarde la historia de cada uno de los parámetros.
2. La gestión de cada parámetro la realice el área usuaria.
3. Sea una solución paramétrica.
4. Sea una solución que funcione a nivel de servicio.

## 2.2 Pruebas de escritorio (láminas 5 y 6)
- 8 pruebas de escritorio, una por parámetro (`docs\01` a `08_PruebaEscritorio_ParametrosActuariales_<Parametro>_V1.0.xlsx`), validadas con los usuarios funcionales (Víctor). De ellas salen 4 funcionalidades compartidas.
- La hoja `SRC` es la que diligencia el usuario funcional. Ejemplo IPC: `PERIODO`, `T`, `IPC`, `TASA_TECNICA`, `INACTIVAR`.
- Colores: verde = atributos de cambio frecuente; azul = atributo llave; violeta = `INACTIVAR`, para dar de baja una configuración antes de que termine su vigencia o para restituir una que se había apagado.

## 2.3 Hojas de cada prueba de escritorio (láminas 6 a 10)
Cada libro repite estas hojas por cada carga (`_1`, `_2`, `_3` y a veces `_4`):

| Hoja | Para qué sirve |
|---|---|
| `SRC_n` | Lo que diligencia el usuario |
| `PRM_n` | Universo histórico del parámetro, con vigencias y `ACTIVO` |
| `PRS_n` | Registros activos |
| `OUT_An` | Salida de vigentes (columnas del `SRC`) |
| `OUT_Bn` | Salida de históricos hasta una fecha (columnas de `PRM`) |

En `PRM` y `PRS` el color crema marca lo que calcula la automatización: fechas de vigencia, fechas de registro o de cargue y `ACTIVO`.

## 2.4 Qué pasa con las salidas (dicho por Víctor; cambia lo que dicen las láminas 9 y 10)
- **Salida A (vigentes):** cada vez que se carga un parámetro, la lista **completa** de sus vigentes va **directo al SFTP de FIS**, donde la lee Prophet. **No pasa por certificación** ni por el correo de certificación. Las láminas 9 y 10 decían "consultar en certificación"; eso ya no aplica.
- **Salida B (históricos):** quedó **bajo demanda**. Actuaría la pide; es una consulta por parámetro con un periodo de tiempo como entrada. No se genera en cada carga.

## 2.5 Flujo de la solución (lámina 16)
Diagrama "Flujo Solución", en AWS, cuenta `alfa-datalake`, región us-east-1.

```
(1) Usuario deja el Excel ──► S3 Archivos / IN
                                   │
(2) gestor_archivos (ETL que valida; Dynamo de administración; Zona Bronce)
                                   │
(3) gestor_parametros (ETL ──► Crawler ──► Catalog; Dynamo; Zona Bronce)
                                   │
        consultaCatalogo
                                   │
(4) Lambda generarNotificaciónCertificación ──► emailCertificación,
    Administración Notificaciones (Dynamo), S3 Archivos OUT o ERROR
```

Ajustes que dio Víctor en la reunión:
- El paso 4 ya no va: "ya no se necesita este email de notificación ni de nada"; lo vigente va directo al SFTP de FIS.
- Si el archivo no cumple las reglas, se le devuelve al negocio de inmediato con una notificación que dice qué falló.
- Decisión posterior a la reunión (2026-12-09): los avisos al usuario, tanto de carga exitosa como de rechazo, van por correo con el mismo SES que ya usan los jobs del proyecto. Son informativos; no hay certificación. Tarea: `Tareas\T5-gestor-parametros-actuariales\`.
- Al subir el archivo al S3 "debería activarse" el gestor de archivos (disparo automático; mecanismo por confirmar).

## 2.6 Decisión de diseño: del modelo relacional al gestor de archivos con consolidación
- La solución anterior (GFT) quedó amarrada a un **modelo relacional**. La nueva va sobre el **gestor de archivos ya operacionalizado** (el de Manuel), con un **componente de consolidación** que aplica, según el parámetro, una de las 4 funcionalidades.
- El gestor de archivos funciona como el job de extracción, pero mezclado con un validador: no remedia; valida nombre, ubicación, cabeceras, estructura y tipos de dato.
- El núcleo de configuración del gestor queda igual; cambian las reglas de cada archivo (un JSON por parámetro). Indicación de Víctor: adaptar lo que existe, no empezar de cero.
- La correspondencia parámetro → funcionalidad va en la configuración del parámetro, no en el código (*propuesta*).

## 2.7 Volumen, frecuencia, estado y plazo
- Archivos pequeños: el más grande tiene unas 120 filas (Julio). Algunos parámetros son mensuales, con vigencia anual o trimestral; otros son bajo demanda (Víctor).
- El administrador de parámetros de GFT fue probado por el usuario pero no se desplegó en producción (Zulmira).
- Plazo: un mes, del 9 de diciembre al 9 de enero, en paralelo con PCR tradicional, que sigue con prioridad (Zulmira). Las prioridades se revisan con Andrés.
- Siguiente paso: leer la documentación; después Julio explica cómo funcionaba con GFT y cómo funciona con el gestor de Manuel.

## 3. Lo que se verificó en el código (2026-12-09)
- Los jobs `files-bronce-quality` y `prm-historic` y sus crawlers están declarados en la IaC `iac-analytics-datalake-niif` (`stacks/analytics/glue_jobs/parameters.tf`). `prm-historic` recibe `--FUNCTION_TO_EVALUATE` con `Funcionalidad_1` a `Funcionalidad_4`. Sus scripts (`files_bronce_dev_quality_extract.py` y `params_prm_dev_historic.py`) no están en ningún repo.
- Ninguna Step Function, lambda ni job de los repos encadena esos pasos ni lee las tablas `files_*` o `niif_prm_*`.
- La Step Function `niif-<amb>-gestor-archivos` solo procesa el Excel de Campos Única Vez. Su revisión está en `pre-desarrollo-gestor-archivos.md`.
- Validación del resto (Gold SCD, Lambda SFTP, notificación): `cruce-transcripcion-ppt.md`, sección 8.

## 4. Pendiente de confirmar
Las preguntas para Víctor y Julio están en `cruce-transcripcion-ppt.md`, sección 10.
