---
tipo: inprod
estado: vigente
actualizado: 2026-11-30
---
# Incidente: RVI falla en la remediación de QA por un lote que no encuentra (30 nov 2026)

> La malla RVI falló en QA el 30 nov 17:58 UTC en `niif-qa-remediacion-estandar`: `general/anp_movimientos_pago: lotes requeridos ausentes en Bronze y Silver: [1795038161]`. Causa confirmada: la remediación busca el lote en la ruta Silver nueva (`caso_uso=`), el lote está en la de siempre y Bronce se reescribió el 20 nov (ARQ-70, ARQ-71). Además, un despliegue de configuración pisó el estado de la corrida (ARQ-72).

Humano: `Docs\06-brechas\auditoria-extraccion-2026-11.md` §"Revisión del 2026-11-30". Relacionado: [[auditoria-extraccion-2026-11]], [[data-datalake-niif-rmd-ext-estandar-glue-job]], [[data-datalake-niif-reserva-matematica-rvi-glue-job]], [[cfg-datalake-niif-config-s3]], [[inprod-primas-rentas-202606]] (segmentación por exclusión).

## Evidencia (QA, solo lectura, 30 nov; capturas del usuario, sin guardar en el repo)
- Step Function `niif-qa-reserva-matematica-rvi`, ejecución `rvi-202606-auto-20261130T171306Z-…`: `Remediacion` falla a los 65 s.
- `parametros_extraccion.json` versión 17:56:26 (la que leyó la remediación): lote `1796058829`; `anp_movimientos_pago` con `exclusion_aplicada: true`, 0 filas, 100.615 excluidas, `lotes_segmento` y `lotes_usados_preparacion_silver` = `[1795038161]` (18 nov 21:42 UTC; los lotes de la extracción estándar son segundos desde 1970).
- Bronce `alfaprd_general_anp_movimientos_pago/`: solo lote `1795198381`, escrito el 20 nov 18:24 UTC.
- Silver de siempre (sin `caso_uso`): 6 lotes del 18 al 20 nov, cada uno con 22.904.074 filas; el `1795038161` está. `caso_uso=reserva_matematica_rvi/data/` no existe.
- Versiones del `parametros`: escrituras de la extracción a las 17:45-17:46, validación a las 17:56:26 y **19:41:55 con contenido de agosto** (lote `1787327690`), en el mismo minuto que 103 archivos de 15 carpetas de `niif-qa-assets` → despliegue de `cfg-datalake-niif-config-s3`.

## Causa (código `quality` del 27 nov, `inprod-rmd-quality`)
- Remediación: `construir_ruta_destino_silver` (`:142-200`, entró entre el 20 y el 27 nov) agrega `caso_uso=<caso>`; con exclusión busca los lotes solo ahí y en Bronce (`:390-432`).
- Extracción: la exclusión revisa Bronce y Silver de siempre (`:619-770`): da el lote por disponible.
- Bronce de tablas segmentadas en `overwrite` sin partición por lote si no hay exclusión (`:1500-1520`).

## Estado
- No se tocó nada. Relanzar solo la remediación no sirve: el `parametros` actual es el de agosto.
- **Recuperación del lote, verificada en lectura (30 nov):**
  - **(A)** Bronce y Silver tienen versionado; hay versiones anteriores del 18 nov en Bronce.
  - **(B) Elegida:** en la raíz de Silver hay 20 archivos con solo el lote `1795038161`, que suman 22.904.074 filas y 1.052,5 MB, y el destino `caso_uso=reserva_matematica_rvi/data/` está vacío. La remediación copia de Bronce a Silver sin transformar (`:495-535`), así que esos archivos son la misma copia que escribiría el job.
  - **Copia hecha (30 nov, CloudShell de QA):** `copiar-lote-1795038161-a-rvi.sh`; comprobada: 20 archivos y 22.904.074 filas del lote en `caso_uso=reserva_matematica_rvi/data/` (PASS). Versión del proyecto que se valida sola: `Tareas\Fixs\RviLotesQa\` (`scripts\copiar-lote-rvi.sh`).
  - **Relanzar, pendiente:**
    - **No usar "Nueva ejecución" directo:** `config_extraccion_reserva_matematica_rvi.json` también quedó pisado por el despliegue de las 19:41:55. La plantilla del repo pesa 11.665 B; la que publicó la configuradora a las 17:13:07, para la corrida, 12.520 B. Los despliegues del 28 nov y de las 16:44 del 30 nov hicieron lo mismo (más evidencia de ARQ-72).
    - **Comparación (30 nov):** la versión de la configuradora solo agrega `segmentacion_horizontal.periodo_negocio` (20 tablas, todas `202606`). En la del despliegue, 19 vienen vacías, y la extracción usa el periodo de la corrida (`:558`), que es `202606` en las dos. Son equivalentes.
    - **Decisión:** "Nueva ejecución" con la misma entrada, sin restaurar. El `parametros` de agosto está en `SUCCESS`, así que la extracción no reanuda: arranca de cero con un lote nuevo.
    - **Pendiente:** resultado de la corrida. En la remediación debe salir `presentes_silver=[1795038161]`.
- Arreglo de fondo (ARQ-70, ARQ-71 y ARQ-72): pendiente de decisión del usuario.
- *Por confirmar:* qué malla reescribió Bronce el 20 nov y si los lotes de 22,9 M filas son de Rentas (sin `where`) o de RVI.
