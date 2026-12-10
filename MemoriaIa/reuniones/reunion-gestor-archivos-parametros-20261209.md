---
tipo: tarea
estado: vigente
actualizado: 2026-12-09
---
# Reunión del 2026-12-09: gestor de parámetros actuariales

> Víctor, Julio y Zulmira presentaron el gestor de parámetros (8 parámetros, 4 funcionalidades) y lo volvieron tarea nueva: gestor de archivos existente + consolidación, vigentes directo al SFTP de FIS sin certificación. La tarea está en [[gestor-parametros-actuariales]].

Documentos humanos en `Docs\05-arquitectura\Reuniones\GestorArchivos-20261209\`: `reunion-gestor-archivos-parametros.md` (notas por lámina), `cruce-transcripcion-ppt.md` (cruce y glosario) y `transcripcion.txt` (transcripción automática con errores: "yo" = job, "pm" = PRM, "fees/fish" = FIS, "profet" = Prophet, "manu" = Manuel, "gfti" = GFT, "cony" = Constanza *por confirmar*).

## Material
- Presentación `docs\PresentacionGestorParametrosPatrocinadores_V1.0.pptx` (Víctor, 18 jul 2025, 17 láminas). Las capturas 02 a 11 salían de ella y se eliminaron (mapa lámina ↔ captura en `cruce-transcripcion-ppt.md` §2). Se conserva `01-funcionalidades-y-orden-de-ejecucion.jpg` (Notepad de Julio, no está en la presentación).
- `docs\`: levantamiento técnico `.docx` (8 jul 2025), modelos SRC, BRZ y PRM, diagramas Bizagi de las 4 funcionalidades, diagrama de solución, 8 pruebas de escritorio y `Parametros NIIF17.xlsx` (valores reales y restricciones).

## Puntos
- **8 parámetros** y **4 funcionalidades** por clave (1: periodo e identificador, IPC; 2: identificador único y fecha de inicio, Prima Liquidez y Gastos; 3: identificador y fecha de inicio, Deslizamiento y Factor Cambio; 4: identificador, las 3 tablas de mortalidad). Cada parámetro tiene `files_*` en Bronce y `niif_prm_*` en PRM.
- **Proceso actual, manual** (Julio): `files-bronce-quality` → crawlers de Bronce y de logs → `prm-historic` → crawler `niif-prm`. Es lo de GFT; probado por el usuario, **no desplegado en PRD** (Zulmira).
- **Premisas** (lámina 4): historia, gestión por el área usuaria, paramétrica, a nivel de servicio.
- **Pruebas de escritorio** validadas con usuarios: hojas `SRC` → `PRM` → `PRS` → `OUT_A` → `OUT_B` por carga. Reglas leídas en ellas: [[gestor-parametros-actuariales]].
- **Cambios de Víctor frente a la presentación:** salida A (vigentes completos) va **directo al SFTP de FIS** para Prophet, **sin certificación ni correo** (cambia láminas 9 y 16); salida B **bajo demanda** (cambia lámina 10); rechazo con aviso inmediato al negocio; disparo al subir al S3. Después de la reunión el usuario definió que los avisos (carga exitosa y rechazo) van por el SES de los jobs.
- **Diseño:** se abandona el modelo relacional de GFT; gestor de archivos de Manuel (mezcla de extracción y validador, sin remediación) + componente de consolidación por funcionalidad. Núcleo igual, reglas por archivo. "Adaptar lo que hay".
- **Volumen y frecuencia:** máximo unas 120 filas; parámetros mensuales con vigencia anual o trimestral y otros bajo demanda.
- **Plazo:** 9 dic a 9 ene (1 mes), en paralelo con PCR tradicional, que sigue con prioridad. Prioridades con Andrés.
- **Siguiente:** leer la documentación; Julio explica cómo funcionaba con GFT y cómo con Manuel.

## Correcciones a lo anotado antes en esta nota
- "Cada ejecución genera también la salida histórica": no; la B quedó bajo demanda.
- "Dos salidas de consulta para certificación" y "lambda `generarNotificaciónCertificación`": ya no aplican.
- "`cerrar_ausentes` da los vigentes completos": no; en las pruebas las llaves ausentes siguen activas (ver [[gestor-archivos-step-function]]).

## Relacionadas
[[gestor-parametros-actuariales]] · [[parametros-actuariales-prm]] · [[gestor-archivos-step-function]] · [[preguntas-abiertas]]

## Pedido de DWH (2026-12-09, canal "Daily desarrollos ingesta de datos")
- Andrés Mauricio Castañeda pidió el export de la versión actualizada y optimizada del "gestor operativo" que está en desarrollo, porque el equipo de DWH (área analítica) debe empezar a trabajar sobre esa versión. Dijo que Yeferson aún ajusta la optimización en DEV.
- Respuesta del usuario: hoy no está lista, y menos con los cambios de tiempos; prueba cambios en las consultas SQL de DynamoDB. Si es necesario entregar ya, exportaría la última versión que entregó Manuel en QA.
- Por aclarar con Andrés: qué piezas son el "gestor operativo" (el repo `iac-analytics-datalake-niif-operations-manager`, el flujo de extracción de Emisiones, o también los parámetros). Ver [[parametros-actuariales-prm]] y [[pendientes]].
