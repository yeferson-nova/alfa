# Gestor de parámetros actuariales: cruce de la reunión con la presentación y los documentos

Reunión del 2026-12-09 (Zulmira Oliveros, Víctor Cortés, Julio Mesías, Andrés Castañeda y Yeferson Nova). Este documento cruza lo que se dijo (`transcripcion.txt`) con la presentación y los documentos que entregó Víctor (`docs\`), y lo valida contra lo que ya existe en los repos. Lo que no está confirmado se marca "por confirmar".

## 1. Material entregado (carpeta `docs\`)

| Archivo | Qué es |
|---|---|
| `PresentacionGestorParametrosPatrocinadores_V1.0.pptx` | Presentación "NIIF 17 Gestión Parámetros Actuariales", Víctor Cortés, 18 de julio de 2025. 17 láminas (mapa en la sección 2) |
| `000_GestorParametros_001_PRM_V1.0.docx` | Levantamiento técnico "Gestor de parámetros bodega NIIF17" (v1, 08/07/2025). Gerente y usuaria solicitante: Constanza Hurtado; responsable funcional: Paula Camila Correa; responsable técnico: Víctor Cortés |
| `NIIF17_DATA_LAKE_GestorParametros_00_SRC_V1.0` (.png y .pdf) | Modelo de datos de los 8 Excel que diligencia el usuario |
| `NIIF17_DATA_LAKE_GestorParametros_01_BRZ_V1.0` (.png y .pdf) | Modelo de datos de las 8 tablas de Bronce |
| `NIIF17_DATA_LAKE_GestorParametros_02_PRM_V1.0` (.png y .pdf) | Modelo de datos de las 8 tablas de la zona de parámetros (PRM) |
| `NIIF17_ProcesoGestorParametros_ Funcionalidad_1..4_V1.0.png` y `NIIF17_ProcesoGestorParametros_V1.0.bpm` | Diagramas de proceso (Bizagi) de las 4 funcionalidades |
| `DiagramaSoluciónGestorParametros_V1.0.png` | Diagrama "Flujo Solución" |
| `01` a `08_PruebaEscritorio_ParametrosActuariales_<Parametro>_V1.0.xlsx` | Las 8 pruebas de escritorio, con 3 o 4 cargas sucesivas por parámetro (hojas `SRC_n`, `PRM_n`, `PRS_n`, `OUT_An`, `OUT_Bn`) |
| `Parametros NIIF17.xlsx` | Archivo del área actuarial con los valores reales y una hoja `RESUMEN` de restricciones |

## 2. Mapa de la presentación y de las capturas de la reunión

Las capturas que se tomaron durante la reunión salían de esta presentación, salvo la 01. Se eliminaron las 02 a 11; la tabla dice dónde quedó cada una.

| Lámina | Título | Contenido | Captura eliminada | Equivalente en `docs\` |
|---|---|---|---|---|
| 1 | NIIF 17 Gestión Parámetros Actuariales | Portada, 18 de julio de 2025 | | |
| 2 | Agenda | Contexto, pruebas de escritorio, funcionalidades | | |
| 3 | Parámetros | Los 8 parámetros | `02-lista-de-parametros.jpg` | |
| 4 | Premisas Solución | Las 4 premisas | `03-premisas-de-la-solucion.jpg` | |
| 5 | Pruebas de Escritorio | Lista de los 8 libros; 4 funcionalidades compartidas | `04-pruebas-de-escritorio-lista.jpg` | Los 8 `.xlsx` |
| 6 | Pruebas de Escritorio | Hoja `SRC` y colores (verde, azul, violeta) | `05-pruebas-de-escritorio-hoja-src.jpg` | Hoja `IpcTasaTecnica_SRC_1` |
| 7 | Pruebas de Escritorio | Hoja `PRM`: universo histórico; crema = automatización | `06-hoja-prm-universo-historico.jpg` | Hoja `IpcTasaTecnica_PRM_1` |
| 8 | Pruebas de Escritorio | Hoja `PRS`: consulta de los activos | `07-hoja-prs-consulta-activos.jpg` | Hoja `IpcTasaTecnica_PRS_1` |
| 9 | Pruebas de Escritorio | Hoja `OUT_A1`: registros actuales "que podrán consultar los usuarios en certificación" | `08-hoja-out-a1-salida-certificacion.jpg` | Hoja `IpcTasaTecnica_OUT_A1` |
| 10 | Pruebas de Escritorio | Hoja `OUT_B1`: históricos hasta una fecha, "en certificación" | `09-hoja-out-b1-historicos-a-una-fecha.jpg` | Hoja `IpcTasaTecnica_OUT_B1` |
| 11 | Funcionalidades | Las 4 funcionalidades y sus parámetros | `10-funcionalidades-por-clave.jpg` | Sección 5 del `.docx` |
| 12 | Funcionalidades | Diagrama Funcionalidad 1 | | `Funcionalidad_1_V1.0.png` (idéntica) |
| 13 | Funcionalidades | Diagrama rotulado "Funcionalidad 2", pero con el paso `INACTIVAR` de la 3 (ver sección 7) | | Ninguna idéntica; se parece a `Funcionalidad_3_V1.0.png` |
| 14 | Funcionalidades | Diagrama Funcionalidad 2 | | `Funcionalidad_2_V1.0.png` (idéntica) |
| 15 | Funcionalidades | Diagrama Funcionalidad 4 | | `Funcionalidad_4_V1.0.png` (idéntica) |
| 16 | Flujo Solución | Diagrama de la solución en AWS | `11-flujo-solucion.jpg` | `DiagramaSoluciónGestorParametros_V1.0.png` (idéntica) |
| 17 | Gracias | | | |

- La captura `01-funcionalidades-y-orden-de-ejecucion.jpg` **no** sale de la presentación: es el Notepad++ de Julio (`Tablas Origen GestOper.txt`) con las tablas `files_*` y `niif_prm_*` de QA y el orden de ejecución manual. Se conserva.
- Las láminas 12, 14, 15 y 16 son byte a byte iguales a los PNG de `docs\` (misma huella MD5). La presentación no trae el diagrama correcto de la Funcionalidad 3; está en `docs\`.

## 3. Palabras que la transcripción automática escribió mal

| En la transcripción | Quiere decir |
|---|---|
| Jefferson, Jeffer, jefer, "el viejo Jefferson" | Yeferson |
| Vic, Vicky | Víctor |
| Zul, zulme, solmit | Zulmira |
| Juli, Julie | Julio |
| manu, Malu | Manuel (Machado), quien operacionalizó el gestor de archivos |
| gfti, "Jeff Ty", "GF mal no me acuerdo" | GFT, el proveedor anterior (el nombre aparece en otras reuniones del proyecto) |
| cony | Constanza (Constanza Hurtado figura en el `.docx` como gerente y usuaria solicitante). *Por confirmar* |
| ipz tasa técnica, ipeza, "IPZ Sacnica" | IPC Tasa Técnica |
| "del miento" | Deslizamiento |
| "por año 17" | NIIF 4 y NIIF 17 (tablas de mortalidad) |
| "funcionalidad cambio" | Funcionalidad 4 |
| "las 4:00 funcionalidades" | Las 4 funcionalidades |
| yo, yot | Job (de Glue) |
| pm, pereme | PRM (zona de parámetros) |
| fees, fish, "Sptp Defprop" | FIS y el SFTP de FIS |
| profet, profit | Prophet, la herramienta actuarial |
| c 3, s 3 | S3 |
| jason | JSON |
| excelis, excelles | Excel |
| "cargónico y carbónico" | Cargue único (Campos Única Vez, de Reserva Matemática) |
| "Eduard amarrado" | Quedó amarrado (a un modelo relacional) |
| breakpoint | Punto de equilibrio (de costo) |
| "este debería ser 2.52", "kel vo Operacionalizó", "Automokin", "pertex" | Sin sentido recuperable; no se usan |

## 4. Lo que dijo Víctor frente a la presentación

| Tema | Lo que dijo Víctor (minuto) | Lámina | Resultado |
|---|---|---|---|
| Origen | Lo pidió Actuaría porque el módulo de parámetros de FIS es muy costoso para la compañía (7:21) | No está | **Nuevo**. El `.docx` agrega que Prophet necesita la historia de los parámetros |
| Parámetros | Los 8; Actuaría los maneja en Excel como "vectores" (7:21) | 3 | Coincide |
| Premisas | Historia, gestión por el área usuaria, paramétrica, a nivel de servicio (7:21) | 4 | Coincide palabra por palabra |
| Pruebas de escritorio | 8 pruebas, **validadas con los usuarios funcionales**; de ellas salen 4 funcionalidades (7:21) | 5 | Coincide; la validación con usuarios no está en la lámina |
| Colores e `INACTIVAR` | Verde, azul, violeta. `INACTIVAR` sirve para dar de baja antes de que termine la vigencia, o para restituir un parámetro apagado con una vigencia nueva (7:21) | 6 | Coincide; el motivo es **nuevo** |
| `SRC`, `PRM`, `PRS` | `SRC` la diligencia negocio; `PRM` es el universo histórico; `PRS` los activos; crema = automatización (7:21) | 6 a 8 | Coincide |
| Salida A (vigentes) | Va **directo** al SFTP de FIS para Prophet, cada vez que se carga un parámetro, con la lista **completa** de vigentes de ese parámetro. **No pasa por certificación** (7:21 y 16:41) | 9 dice "consultar en certificación" | **Cambia** |
| Salida B (históricos) | Quedó **bajo demanda**: Actuaría la pide; es una consulta por parámetro con un periodo de tiempo como entrada (7:21) | 10 dice "consultar en certificación" | **Cambia** |
| Funcionalidades | Mismo reparto: 1 IPC; 2 Prima Liquidez y Gastos; 3 Deslizamiento y Factor Cambio; 4 las tablas de mortalidad y su factor de mejora (7:21) | 11 | Coincide |
| Modelo de la solución | La solución anterior quedó amarrada a un **modelo relacional**; ahora va sobre el **gestor de archivos ya operacionalizado** más un **componente de consolidación** que, según el parámetro, aplica una de las 4 funcionalidades (7:21) | No está | **Nuevo** |
| Flujo y notificación | "Ya no se necesita este email de notificación ni de nada"; lo vigente va directo al SFTP (16:41) | 16 tiene la lambda `generarNotificaciónCertificación` y el correo | **Cambia**: el paso 4 de la lámina 16 sale del alcance |
| Rechazo | Si el archivo no cumple la estructura, se le devuelve "de una vez" al negocio con una notificación que dice qué falló (18:09) | No está | **Nuevo**. Medio definido después de la reunión: correo por SES (sección 9) |
| Disparo | El usuario sube el Excel al S3 y "ahí debería activarse" el gestor de archivos (17:42) | 16 muestra la carpeta `IN` | Coincide; el disparo automático es **nuevo** (*por confirmar* el mecanismo) |
| Qué valida | El gestor es una mezcla entre extracción y validador: no remedia, pero valida nombre, ubicación, cabeceras, estructura y tipos de dato (18:09 y 27:04) | No está | **Nuevo** |
| Reutilización | El núcleo de configuración del gestor queda igual; cambian las reglas por archivo. "No hagas cosas desde cero, adapta lo que ya hay" (24:21 y 26:52) | No está | **Nuevo** |
| Formato | Lo que sube el usuario es Excel (21:06) | 6 | Coincide. Los CSV que compartió Julio son la salida ya cargada en PRM |
| Tamaño | Máximo unos 52 vigentes por temporada; Julio corrige: el más grande tiene unas 120 filas (22:11) | No está | `Parametros NIIF17.xlsx` lo confirma: IPC y Deslizamiento tienen 120 filas; las tablas de mortalidad, 112 |
| Frecuencia | Unos son mensuales, con vigencia anual o trimestral; otros son bajo demanda (22:29) | No está | **Nuevo** |

## 5. Lo que dijeron Julio y Zulmira

- **Proceso actual (Julio, 1:03 y 25:43):** hoy todo es manual, con lo que entregó GFT. Por cada funcionalidad: job `files-bronce-quality` (valida formato, campos vacíos y nombres de campo, y carga a Bronce), crawler de Bronce y crawler de `logs_validation` (si falla, queda en una tabla de logs), job `prm-historic` y crawler `niif-prm`. Coincide con la captura 01 y con la IaC (los scripts de esos jobs no están en ningún repo).
- **Gestor de archivos de Manuel (Julio, 25:43):** si el archivo no pasa las validaciones, el job termina y el mensaje queda en el job. Hoy carga el "cargue único" de Reserva Matemática con su JSON; previsional va aparte con sus propias validaciones. Coincide con lo revisado en el código (sección 8).
- **Destino final (Zulmira, 6:18):** los archivos llegan a una carpeta del SFTP de FIS y los lee Prophet, que usan Constanza y Javier para los modelos actuariales.
- **Estado y plazo (Zulmira, 27:51):** el administrador de parámetros fue probado por el usuario, pero **no se desplegó en producción**; hay que desplegarlo. Va en paralelo con PCR tradicional: del 9 de diciembre al 9 de enero, un mes. PCR sigue con prioridad; la idea es que Constanza sepa que ya se está revisando.
- **Pendiente acordado:** Julio explica a Yeferson cómo funcionaba con GFT y cómo funciona con el gestor de Manuel, después de que Yeferson lea la documentación.

## 6. Cómo consolida cada funcionalidad (leído en las pruebas de escritorio)

Fechas convertidas de los números de Excel. En las pruebas, la primera carga se hace el 28/11/2024, la segunda el 29/12/2024 y la tercera el 29/01/2025.

| Funcionalidad | Qué pone el usuario | Qué calcula la automatización | Cuándo se cierra un registro |
|---|---|---|---|
| 1. IPC Tasa Técnica | `PERIODO`, `T`, valores, `INACTIVAR` | Vigencia del periodo (`PER_FEC_INI_VIG` y `PER_FEC_FIN_VIG` = primer y último día del mes) y vigencia del registro (`FEC_INI_VIG_REG` = fecha de cargue) | Al llegar un periodo nuevo para el mismo `T`: `FEC_FIN_VIG_REG` = fecha del nuevo cargue menos un día. O con `INACTIVAR = 1` |
| 2. Prima Liquidez, Gastos | `FECHA INICIO` y el valor. **Sin `INACTIVAR`** | `FECHA FIN`, `ACTIVO`, `FEC_CARGUE` | Al llegar una fecha de inicio nueva: `FECHA FIN` = nueva fecha de inicio menos un día. Un solo registro vigente |
| 3. Deslizamiento, Factor Cambio Beneficiarios | `FECHA_INICIO`, llave (`T` u `ORIGEN_RENTAS`), valores, `INACTIVAR` | `FEC_FIN_VIG`, `ACTIVO`, `FEC_CARGUE` | Al llegar la misma llave con fecha de inicio nueva y valor distinto: `FEC_FIN_VIG` = nueva fecha menos un día. En Factor Cambio, la misma llave con fecha nueva y **el mismo valor** no abrió versión. O con `INACTIVAR = 1` |
| 4. Tablas de mortalidad NIIF 4 y NIIF 17, Factor Mejora | `EDAD`, valores, `INACTIVAR`. **Sin fechas** | `FEC_INI_VIG` (en las pruebas, el primer día del mes siguiente al cargue; *hipótesis*), `FEC_FIN_VIG`, `ACTIVO` | Al llegar la misma `EDAD`, **aunque traiga los mismos valores**: se cierra y se abre versión nueva. O con `INACTIVAR = 1` (cierra con la fecha del cargue) |

Reglas comunes que muestran las pruebas:
- **Una llave que no viene en la carga sigue activa.** Ejemplos: `T` 119 y 120 en IPC y Deslizamiento, las edades 4 a 111 en mortalidad. Solo se da de baja con `INACTIVAR = 1`. Por eso la salida A tiene que publicar todos los vigentes del parámetro, no solo los de la última carga (es lo que pidió Víctor).
- La salida A lleva las columnas del `SRC` (con `INACTIVAR` en 0); la salida B, las de `PRM`.
- En IPC, la salida A puede mezclar periodos: en la carga 3 quedan activos `T` 119 y 120 del periodo 202501 junto al 202502.

## 7. Inconsistencias en el material (preguntar a Víctor antes de escribir los JSON)

1. **Lámina 13 mal rotulada:** dice "Funcionalidad 2" (igual que la 14), pero tiene el paso `INACTIVAR` de la 3. El PNG correcto de la Funcionalidad 3 está en `docs\` y difiere en el texto ("según la llave y la fecha de inicio" frente a "según la llave de registro único").
2. **Encabezados del `SRC` distintos al modelo de datos:** el modelo SRC usa `FECHA_INICIO` y `FECHA_FIN` en Prima Liquidez, Gastos, Deslizamiento y Factor Cambio. Las pruebas usan `FECHA INICIO` (con espacio) en Prima y Gastos, no traen `FECHA_FIN`, y desde la segunda carga Deslizamiento (`SRC_4`) y Factor Cambio (`SRC_2` en adelante) cambian a `FEC_INI_VIG`. La validación de estructura necesita un solo nombre por columna.
3. **Columnas de automatización distintas entre parámetros:** IPC usa `FEC_INI_VIG_REG` y `FEC_FIN_VIG_REG`; los demás `FEC_CARGUE`; las tablas de mortalidad no tienen fecha de cargue. Todas las tablas PRM tienen `ID_LOTE_CARGUE`, que las pruebas no muestran.
4. **Llave de Prima Liquidez y Gastos:** el modelo pone como única `(FECHA_INICIO, valor)`, es decir, el valor hace parte de la llave. Confirmar que la regla es "una fecha de inicio nueva reemplaza al vigente".
5. **Datos de prueba con errores:** Gastos `OUT_B2` muestra 1,4 donde `PRM_2` tiene 1,41; Deslizamiento `OUT_A3` trae datos de la carga 4; Factor Cambio `PRM_4` inactiva sin fecha fin y `PRS_4` muestra los activos con `ACTIVO = 0`; Mortalidad NIIF 17 usa los valores `LX` de NIIF 4, mientras el archivo real trae probabilidades `QX`.
6. **Unidades:** `Parametros NIIF17.xlsx` dice que IPC, Deslizamiento y Gastos vienen multiplicados por 100 y que "en el código se debe dividir por 100". Falta saber si la división la hace Prophet o este proceso.
7. **Restricciones de la hoja `RESUMEN`** que no se nombraron en la reunión: guardar un registro con el usuario y la fecha de cada modificación, y que solo usuarios autorizados creen o modifiquen parámetros. Define también "cambio retroactivo" y "cambio solo para nueva expedición", que las pruebas no cubren.

## 8. Validación contra lo que ya existe

| Pieza | Qué se encontró | Consecuencia |
|---|---|---|
| Gestor de archivos (Step Function `niif-<amb>-gestor-archivos` y job `gestor_archivos_previsional.py`, repo `data-datalake-niif-primas-previsional-glue-job`) | Valida por JSON nombre, extensión, hoja, columnas, orden, tipos, nulos y dominio. Hoy tiene fijo el caso Campos Única Vez | Coincide con lo que dijeron Víctor y Julio. Brechas en `pre-desarrollo-gestor-archivos.md` |
| Gold SCD (`scd_gestor_archivos_previsional.py`, versión de `quality` del 2026-11-12) | Compara por llave y hash. Abre y cierra versiones con la **hora de la ejecución**; no conoce fechas de negocio. `cerrar_ausentes` vale `true` por defecto. No lee `INACTIVAR` | Para estos parámetros: `cerrar_ausentes = false` en los 4 casos; faltan la vigencia de negocio (periodo, fecha de inicio, fin = inicio nuevo menos un día), la baja por `INACTIVAR` y la versión nueva sin cambio de valor (Funcionalidad 4) |
| Jobs `files-bronce-quality` y `prm-historic` (IaC `iac-analytics-datalake-niif`) | Declarados en la IaC; sus scripts no están en ningún repo; ninguna Step Function los encadena | Es la solución de GFT que hoy se ejecuta a mano |
| Lambda SFTP (`sc-datalake-niif-send-via-sftp-lambda`) | Sube a FIS lo que llega a `export/` del bucket de transporte; inactiva en DEV, sin prueba de punta a punta, acepta la clave del servidor sin verificarla (SEG-16) | Candidata para entregar la salida A sin pasar por certificación. *Por confirmar* la carpeta de FIS que lee Prophet |
| Lambda `EnvioSftpFis` | Se dispara desde el bucket `alfa-datalake-<amb>-landing-prophet` (carpeta `landing/`); no es del flujo NIIF de las mallas | Por el nombre del bucket podría ser el canal hacia Prophet. *Por confirmar* con Víctor antes de usarla |
| Notificación | El gestor no notifica hoy (`notificar: false` no lo usa ningún estado). Los jobs del proyecto ya envían correo por SES (`--SES_SENDER`, plantillas HTML en `tpl-datalake-niif-email-template-s3`) | Se reutiliza ese SES para avisar la carga exitosa y el rechazo; la certificación no aplica |

## 9. Qué cambia frente al análisis previo (`pre-desarrollo-gestor-archivos.md`)

- **Sale del alcance:** la certificación de la salida A y la lambda `generarNotificaciónCertificación` del diagrama.
- **Entra:** entrega de la salida A al SFTP de FIS en cada carga; disparo al subir el archivo; aviso al usuario por correo, con el mismo SES que ya usan los jobs del proyecto, tanto de la carga exitosa como del rechazo (decisión del 2026-12-09, después de la reunión). Son avisos informativos, sin botones de certificación.
- **Salida B:** consulta bajo demanda por parámetro y fecha, no en cada carga.
- **Consolidación:** el Gold SCD no alcanza "solo con configuración". `cerrar_ausentes` debe ir en `false` (no en `true`, como suponía el análisis previo), y hay que agregar la vigencia de negocio, `INACTIVAR` y las reglas de cada funcionalidad.
- **Plazo:** un mes (9 de diciembre a 9 de enero), en paralelo con PCR, que sigue con prioridad.

## 10. Preguntas para Víctor y Julio

1. ¿La salida A va por la Lambda SFTP del bucket de transporte, por `EnvioSftpFis` (bucket `landing-prophet`) o por otro canal? ¿En qué carpeta de FIS la espera Prophet, y con qué nombre y formato (Excel, CSV con `|`)?
2. Los avisos de carga exitosa y de rechazo van por correo (SES). ¿A quién: al usuario que subió el archivo o a un buzón de Actuaría?
3. ¿Cómo se pide la salida B: quién la solicita, por qué medio y en qué formato se entrega?
4. ¿Cuál es la estructura definitiva de cada `SRC` (sección 7, puntos 2 a 4)?
5. ¿La ejecución es por parámetro (8) o por funcionalidad (4)? Lo dicho apunta a por parámetro (un Excel por parámetro dispara su carga).
6. ¿Cómo se cumplen el registro de usuario y fecha y la restricción de usuarios autorizados de la hoja `RESUMEN`?
7. ¿Quién divide entre 100 los valores en porcentaje?
8. ¿Qué parte de la solución de GFT se retira (jobs `files-bronce-quality` y `prm-historic`, tablas `files_*` y `niif_prm_*`) y qué se conserva?
