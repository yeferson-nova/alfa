---
tipo: feature
estado: vigente
actualizado: 2026-12-09
---
# Tarea: operacionalizar el gestor de parámetros actuariales

> Tarea nueva (2026-12-09, plazo 9 dic a 9 ene, en paralelo con PCR): cargar los 8 parámetros actuariales con el gestor de archivos existente más un componente de consolidación por funcionalidad, y publicar los vigentes al SFTP de FIS para Prophet, sin certificación. Alcance, reglas leídas en las pruebas de escritorio, brechas del código y preguntas.

Carpeta de la tarea: `Tareas\T5-gestor-parametros-actuariales\README.md`. Documentos de la reunión (carpeta `Docs\05-arquitectura\Reuniones\GestorArchivos-20261209\`): `cruce-transcripcion-ppt.md` (cruce Víctor ↔ PPT ↔ pruebas ↔ código, glosario de la transcripción, mapa de láminas), `reunion-gestor-archivos-parametros.md` y `pre-desarrollo-gestor-archivos.md`. Reunión: [[reunion-gestor-archivos-parametros-20261209]].

## Alcance (dicho por Víctor, 2026-12-09)
- Usuario sube un Excel por parámetro al S3 (`IN`) → se dispara el gestor de archivos (mecanismo por confirmar) → valida nombre, ubicación, cabeceras, estructura y tipos (no remedia).
- Avisos al usuario por el mismo SES de los jobs ([[job-notificacion-ses]]: `--SES_SENDER`, plantillas en `tpl-datalake-niif-email-template-s3`): **carga exitosa y rechazo** con el motivo. Decisión del usuario, 2026-12-09. Informativos, sin botones de certificación.
- Válido: consolidar según la funcionalidad del parámetro → salida A (vigentes **completos** del parámetro) **directo al SFTP de FIS**, que lee Prophet. **Sin certificación ni correo** (el paso 4 de la lámina 16 sale).
- Salida B (históricos a una fecha): **bajo demanda**, consulta por parámetro y periodo.
- Reutilizar: núcleo del gestor igual, reglas por archivo (un JSON por parámetro). La solución de GFT (modelo relacional, jobs `files-bronce-quality` y `prm-historic`, manual) no se desplegó en PRD.

## Reglas de consolidación (pruebas de escritorio, `docs\0N_PruebaEscritorio_*.xlsx`)
- Común: una llave ausente en la carga **sigue activa**; solo `INACTIVAR = 1` da de baja.
- F1 IPC: vigencia = mes de `PERIODO`; vigencia del registro = fecha de cargue; periodo nuevo para el mismo `T` cierra el anterior (fin = cargue nuevo − 1 día).
- F2 Prima Liquidez y Gastos: un solo vigente; fecha de inicio nueva cierra el anterior (fin = inicio nuevo − 1 día). Sin `INACTIVAR`.
- F3 Deslizamiento y Factor Cambio: llave `T` u `ORIGEN_RENTAS` + fecha de inicio del usuario; mismo valor con fecha nueva no abre versión (Factor Cambio).
- F4 mortalidad y factor de mejora: llave `EDAD`, sin fechas del usuario; la misma edad abre versión aunque no cambie el valor; inicio asignado (primer día del mes siguiente al cargue: *hipótesis*).
- Material con inconsistencias (lámina 13 mal rotulada, encabezados `FECHA INICIO`/`FECHA_INICIO`/`FEC_INI_VIG`, columnas de control distintas, errores de datos): lista en `cruce-transcripcion-ppt.md` §7.

## Brechas del código existente (verificado 2026-12-09)
- Gestor de archivos y su Step Function: ver [[gestor-archivos-step-function]] (caso fijo, lote no llega a Bronce, rechazo indirecto, sin aviso).
- Gold SCD (`scd_gestor_archivos_previsional.py`, `quality` 2026-11-12): vigencia = hora de ejecución, `cerrar_ausentes` en `true` por defecto, no lee `INACTIVAR`. **No alcanza solo con configuración**: faltan vigencia de negocio, baja por `INACTIVAR` y la regla de F4.
- Entrega a FIS: candidata [[sc-datalake-niif-send-via-sftp-lambda]] (inactiva en DEV, SEG-16, ARQ-30). Alternativa por confirmar: `EnvioSftpFis`, que se dispara desde el bucket `alfa-datalake-<amb>-landing-prophet` ([[job-notificacion-ses]]).

## Requisitos que no se nombraron en la reunión
- Hoja `RESUMEN` de `docs\Parametros NIIF17.xlsx`: registro de usuario y fecha por modificación; solo usuarios autorizados (seguridad del bucket `IN`). Valores en porcentaje ×100 ("dividir por 100": quién, por confirmar).
- `.docx` (criterios): llaves parametrizables por función, jobs acoplables a las mallas, trazabilidad del proceso.

## Inventario de componentes (2026-12-09)
- `Tareas\T5-gestor-parametros-actuariales\inventario-componentes.md`: 30 componentes en 9 bloques (13 nuevos, 9 a modificar, 3 a reutilizar, 5 de configuración) y 10 decisiones (D1 a D10) que lo cambian. Sin estimaciones todavía.
- Verificado en código e IaC: el crawler `crawler-previsional-bronze` ya tiene las 8 rutas `NIIF17_<PARAMETRO>/`; las carpetas de landing de los parámetros no existen (`cfg-datalake-niif-params-s3-landing` solo tiene Campos Única Vez y Primas Previsional); la IaC no tiene disparo por evento de S3; el permiso de SES es del rol del job de notificación, no del gestor; `notification_certification.py` exige `certCode` y crea enlaces cortos, así que el correo informativo es pieza nueva (reutiliza remitente, conjunto de configuración y plantillas de S3); los permisos del gestor y de su Step Function están limitados a Campos Única Vez y Previsional.

## Estado
- Análisis hecho; sin código. Pendientes y preguntas en [[pendientes]] y [[preguntas-abiertas]] (§Gestor de parámetros). Siguiente: explicación de Julio y respuestas de Víctor (canal FIS, destinatarios de los avisos, estructura de cada `SRC`).
- Relacionadas: [[parametros-actuariales-prm]].
