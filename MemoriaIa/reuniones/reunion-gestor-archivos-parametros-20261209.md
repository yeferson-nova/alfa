---
tipo: tarea
estado: vigente
actualizado: 2026-12-09
---
# Reunión del 2026-12-09: gestor operativo y cargue de parámetros

> Víctor Cortés y Julio Mesías mostraron los 8 parámetros de NIIF 17, las 4 funcionalidades del gestor de parámetros (`Tablas Origen GestOper.txt`) y el orden de ejecución con los jobs `files-bronce-quality` y `prm-historic`. Se va completando con más capturas.

Documento humano: `Docs\05-arquitectura\Reuniones\GestorArchivos-20261209\reunion-gestor-archivos-parametros.md` (con las 2 capturas).

## Puntos
- **8 parámetros**: IPC Tasa Técnica, Prima Liquidez, Deslizamiento, Gastos, Factor Cambio Beneficiarios, Tablas Mortalidad NIIF 4, Tablas Mortalidad NIIF 17 y Factor Mejora. Los CSV de `Docs` son 6; faltan IPC Tasa Técnica y Gastos.
- **4 funcionalidades** (1: IPC; 2: Gastos y Prima Liquidez; 3: Deslizamiento y Factor Cambio Beneficiarios; 4: las tres tablas de mortalidad). Cada parámetro tiene tabla en Bronce (`files_*`) y en PRM (`niif_prm_*`).
- **Orden**: job `files-bronce-quality` → crawlers → job `prm-historic` → crawler `niif-prm`. Los jobs están en la IaC `iac-analytics-datalake-niif`; `prm-historic` recibe `Funcionalidad_1` a `Funcionalidad_4`. Sus scripts no están en ningún repo.
- Ninguna Step Function de los repos los encadena ni los lee. "GestOper" es el nombre del archivo de tablas origen; no se confirmó que sea el "gestor operativo" que pide DWH (ver [[parametros-actuariales-prm]]).

- **4 premisas**: guardar la historia de cada parámetro; la gestión la hace el área usuaria; solución paramétrica; funcionar a nivel de servicio.
- **8 pruebas de escritorio** (Excel `NN_PruebaEscritorio_ParametrosActuariales_<Parametro>_V1.0`) y 4 funcionalidades compartidas. Cada parámetro se diligencia en una hoja `SRC` (ejemplo IPC: `PERIODO`, `T`, `IPC`, `TASA_TECNICA`, `INACTIVAR`); verde = cambio frecuente, azul = llave, violeta = inactivar una configuración. Indica que la entrega es Excel (los CSV son la salida ya cargada).

- **Hojas por etapa** (cada libro de prueba): `SRC_1` (usuario diligencia) → `PRM_1` (universo histórico, con vigencias y `ACTIVO`) → `PRS_1` (consulta de los activos) → `OUT_A1` (salida para consultar en certificación). Crema = lo calcula la automatización (fechas de vigencia, fechas de registro, `ACTIVO`); el usuario solo llena `SRC` (y `INACTIVAR` para dar de baja). Coincide con los `files_*` y `niif_prm_*` y con el job `prm-historic`.
- **Dos salidas de consulta para certificación**: `OUT_A1` (vigentes) y `OUT_B1` (históricos hasta una fecha determinada, pedido del negocio). Pestañas `SRC_2` y `PRM_2` = segunda carga del mismo parámetro (sin datos legibles).
- **Qué distingue a las 4 funcionalidades** (lámina "Funcionalidades"): la clave de operación. 1 = periodo e identificador; 2 = identificador único y fecha de inicio de vigencia; 3 = identificador y fecha de inicio de vigencia; 4 = solo identificador. Es la regla de cuándo un registro nuevo reemplaza al anterior (*interpretación nuestra*, por confirmar).
- **Flujo Solución** (lámina con diagrama, us-east-1): máquina `gestionar_parametros` con `gestor_archivos` (valida; Dynamo de administración y Zona Bronce) → `gestor_parametros` (ETL, crawler, catálogo; Dynamo y Bronce) → `consultaCatalogo` → lambda `generarNotificaciónCertificación` (correo, Dynamo de notificaciones, archivos en `OUT` o `ERROR`). El usuario entrega en `IN` y recoge en `OUT`/`ERROR`. Detalle en el documento humano, sección 2.5.
- **Decisión de diseño:** se abandona el modelo relacional; se usa nuestro gestor de archivos existente con un **componente de consolidación** que, según el parámetro, aplica una de las 4 funcionalidades; ellas definen cómo se consolida la historia. La correspondencia parámetro → funcionalidad debe ir en la configuración del parámetro (*propuesta*).
- **Entrada:** el usuario sube los archivos al S3 (`IN`) y pasan al gestor de archivos, que es la Step Function. Por confirmar si el disparo es automático o lo inicia el usuario.
- **Plazo:** máximo 1 mes por ahora; falta refinar lo técnico. Revisión del gestor existente en `pre-desarrollo-gestor-archivos.md` (Docs, misma carpeta). Julio explicará cómo funcionaba antes y cómo funciona ahora, para completar el contexto.
- **Ejecución (dicho en la reunión):** cada ejecución de un parámetro toma los vigentes completos del parámetro y genera también la salida histórica. Pendiente: si se ejecuta por parámetro o por funcionalidad.
- **Pedido del usuario:** al terminar de pasar las capturas, decir qué hay que hacer para operacionalizar la solución.

## Relacionadas
[[parametros-actuariales-prm]] · [[gestor-archivos-step-function]] · [[preguntas-abiertas]]

## Pedido de DWH (2026-12-09, canal "Daily desarrollos ingesta de datos")
- Andrés Mauricio Castañeda pidió el export de la versión actualizada y optimizada del "gestor operativo" que está en desarrollo, porque el equipo de DWH (área analítica) debe empezar a trabajar sobre esa versión. Dijo que Yeferson aún ajusta la optimización en DEV.
- Respuesta del usuario: hoy no está lista, y menos con los cambios de tiempos; prueba cambios en las consultas SQL de DynamoDB. Si es necesario entregar ya, exportaría la última versión que entregó Manuel en QA.
- Por aclarar con Andrés: qué piezas son el "gestor operativo" (el repo `iac-analytics-datalake-niif-operations-manager`, el flujo de extracción de Emisiones, o también los parámetros). Ver [[parametros-actuariales-prm]] y [[pendientes]].
