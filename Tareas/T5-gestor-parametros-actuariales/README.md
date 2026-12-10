# T5. Gestor de parámetros actuariales

**Estado:** análisis hecho, sin código. **Plazo:** del 9 de diciembre de 2026 al 9 de enero de 2027, en paralelo con PCR, que sigue con prioridad. **Depende de:** respuestas de Víctor Cortés (sección "Preguntas") y la explicación de Julio Mesías sobre cómo funciona hoy el gestor de archivos.

Material de la reunión del 2026-12-09 en `Docs\05-arquitectura\Reuniones\GestorArchivos-20261209\`:
- `cruce-transcripcion-ppt.md`: lo que dijo Víctor frente a la presentación, las reglas de cada funcionalidad leídas en las pruebas de escritorio, las inconsistencias del material y la validación contra el código;
- `reunion-gestor-archivos-parametros.md`: notas de la reunión por lámina;
- `pre-desarrollo-gestor-archivos.md`: revisión del gestor de archivos que ya existe;
- `docs\`: presentación, levantamiento técnico, modelos de datos, diagramas y las 8 pruebas de escritorio.

## Qué se pidió
Operacionalizar el cargue de los 8 parámetros actuariales de NIIF 17 para que el área de Actuaría los administre sola y Prophet reciba siempre los vigentes. Los parámetros son: IPC Tasa Técnica, Prima Liquidez, Deslizamiento, Gastos, Factor Cambio Beneficiarios, Tablas Mortalidad NIIF 4, Tablas Mortalidad NIIF 17 y Factor Mejora Tablas Mortalidad NIIF 17.

## El problema
- Actuaría necesita la historia de cada parámetro, y el módulo de parámetros de FIS es muy costoso para la compañía.
- El proveedor anterior (GFT) dejó una solución basada en un modelo relacional, con los jobs `files-bronce-quality` y `prm-historic`. Se ejecuta a mano, paso por paso, y no se desplegó en producción. Sus scripts no están en ningún repo.
- La solución tiene que cumplir cuatro premisas: guardar la historia de cada parámetro, que la gestión la haga el área usuaria, ser paramétrica y funcionar a nivel de servicio.

## Alcance
```
Usuario sube el Excel del parámetro al S3 (IN)
        │
        ▼
Gestor de archivos: valida nombre, ubicación, cabeceras, estructura y tipos
        │
        ├── No cumple ──► archivo a ERROR + correo de rechazo con el motivo (SES)
        │
        ▼
Consolidación según la funcionalidad del parámetro (historia con vigencias)
        │
        ▼
Salida A: todos los vigentes del parámetro ──► SFTP de FIS (lo lee Prophet)
        │
        ▼
Correo de carga exitosa (SES)

Salida B: históricos a una fecha, solo cuando Actuaría la pide
```

- **Entrada:** un Excel por parámetro, hoja `SRC`, que el usuario sube al S3. Al llegar el archivo se dispara el gestor de archivos.
- **Validación:** la hace el gestor de archivos existente, con un JSON por parámetro. No remedia; si el archivo no cumple, se rechaza completo.
- **Consolidación:** componente nuevo o extensión del Gold SCD existente. Aplica una de las 4 funcionalidades según el parámetro; la correspondencia parámetro → funcionalidad va en la configuración.
- **Salida A:** la lista completa de vigentes del parámetro va directo al SFTP de FIS en cada carga. No pasa por certificación: no lleva botones Certificar ni No certificar.
- **Salida B:** consulta de históricos por parámetro y fecha, bajo demanda.
- **Notificación al usuario:** por el mismo servicio SES que ya usan los jobs del proyecto (job `niif-<amb>-notification-certification`, argumento `--SES_SENDER`, plantillas HTML en `tpl-datalake-niif-email-template-s3`). Dos avisos informativos:
  - **carga exitosa:** parámetro, archivo, cantidad de registros cargados y vigentes publicados;
  - **rechazo:** parámetro, archivo y motivo de cada regla que falló.

## Las 4 funcionalidades
Son las formas de consolidar la historia. Detalle con ejemplos en `cruce-transcripcion-ppt.md`, sección 6.

| Funcionalidad | Parámetros | Llave | Cómo se abre y se cierra la vigencia |
|---|---|---|---|
| 1 | IPC Tasa Técnica | Periodo e identificador (`T`) | La vigencia es el mes del `PERIODO`. Un periodo nuevo para el mismo `T` cierra el anterior |
| 2 | Prima Liquidez, Gastos | Fecha de inicio | Un solo vigente. Una fecha de inicio nueva cierra el anterior el día previo |
| 3 | Deslizamiento, Factor Cambio Beneficiarios | Identificador y fecha de inicio | La misma llave con fecha nueva y valor distinto cierra el anterior el día previo |
| 4 | Tablas de mortalidad NIIF 4 y NIIF 17, Factor Mejora | Identificador (`EDAD`) | La fecha la asigna el proceso. La misma edad abre versión nueva aunque no cambie el valor |

En las cuatro, una llave que no viene en la carga sigue vigente. Solo se da de baja con `INACTIVAR = 1`. Prima Liquidez y Gastos no tienen `INACTIVAR`.

## Qué se reutiliza y qué falta
| Pieza | Existe | Falta |
|---|---|---|
| Step Function `niif-<amb>-gestor-archivos` | Lote de cargue, job, validación de la salida, crawlers, registro de estado y de fallo | Recibir el caso como entrada (hoy está fijo en Campos Única Vez), disparo al subir el archivo, rechazo directo, avisos |
| Job del gestor de archivos (`data-datalake-niif-primas-previsional-glue-job`) | Validación dirigida por JSON | 8 JSON de parámetro, leer el lote de cargue, validar duplicados por llave, informar el motivo del rechazo |
| Gold SCD (mismo repo) | Historia tipo 2 por llave y hash | Vigencia de negocio por funcionalidad (hoy usa la hora de la ejecución), baja por `INACTIVAR`, regla de la funcionalidad 4, `cerrar_ausentes = false` |
| Entrega a FIS | Lambda SFTP `sc-datalake-niif-send-via-sftp-lambda` | Confirmar canal y carpeta que lee Prophet; la lambda está inactiva en DEV y nunca se probó de punta a punta |
| Notificación SES | Envío por SES y plantillas HTML en los jobs del proyecto | Dos plantillas nuevas (carga exitosa y rechazo) y los destinatarios por parámetro |
| Salida B | No existe | Consulta bajo demanda por parámetro y fecha |
| Configuración | `cfg-datalake-niif-config-s3` | Los JSON de cada parámetro, en el mismo cambio que el código |

## Qué exigen los estándares
| Requisito | Fuente |
|---|---|
| Validar que el archivo exista, tenga la estructura correcta y no esté vacío; si no cumple, notificar | Estándar DataStage 8.9 |
| Lo rechazado no se descarta: queda con su motivo | HU-TR-03 |
| Componentes dirigidos por metadata: agregar un parámetro no cambia código | HU de gobierno de ingestas |
| Registro del usuario y la fecha de cada modificación; solo usuarios autorizados crean o modifican | Hoja `RESUMEN` de `docs\Parametros NIIF17.xlsx` |
| Llaves parametrizables por función y trazabilidad de lo procesado | Levantamiento técnico, criterios de aceptación |

## Plan propuesto
1. Cerrar las preguntas de abajo y la estructura definitiva de cada `SRC`.
2. Escribir los 8 JSON de validación y los 8 de consolidación.
3. Ajustar el gestor de archivos y su Step Function para recibir el caso, el disparo y el rechazo directo.
4. Construir la consolidación por funcionalidad y probarla con todas las cargas de las 8 pruebas de escritorio (`SRC_1` a `SRC_4`).
5. Publicar la salida A al SFTP de FIS y enviar los avisos por SES.
6. Construir la consulta de la salida B.
7. Decidir con Víctor qué se retira de la solución de GFT.

## Preguntas
1. ¿Por qué canal y a qué carpeta de FIS va la salida A? ¿Con qué nombre y formato la espera Prophet?
2. ¿Quién recibe los correos de carga exitosa y de rechazo: quien subió el archivo o un buzón de Actuaría?
3. ¿Cómo se pide la salida B y en qué formato se entrega?
4. ¿Cuál es la estructura definitiva de cada `SRC`? El modelo de datos y las pruebas no coinciden en los encabezados de fecha ni en las columnas de control.
5. ¿La ejecución es por parámetro (8) o por funcionalidad (4)?
6. ¿Cómo se registra el usuario que sube cada archivo y quién tiene permiso para subirlo?
7. ¿Quién divide entre 100 los valores en porcentaje: Prophet o este proceso?
