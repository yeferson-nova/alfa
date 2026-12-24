---
tipo: auditoria
estado: vigente
actualizado: 2026-12-19
---
# Auditoría de observabilidad (2026-11-19)

> Brechas de logs, trazas, métricas y alarmas encontradas al revisar con código los 28 repos de `main` y la IaC. Humano: `Docs\06-brechas\roadmap-observabilidad.md` §8.

- **ARQ-51** Avisos de falla solo de plataforma y parciales: `ALFA-DEV-DATALAKE-PipelineObserver` (CloudFormation) avisa por SNS `ALFA-DEV-DATALAKE-Critical`/`-Warning` (correo) cuando falla una Step Function; de Glue y crawlers solo publica métricas. Sin aviso fuera de las Step Functions (configuradores, job de notificación, lambdas de certificación, SFTP, rebotes). Application Insights `niif-dev` tiene alarmas **sin acción** (0 de N avisan). Detalle previo en `Docs\05-arquitectura\flujo-integral-niif17.md` §F.
- **ARQ-52** Step Functions sin logs (DEV: 24 en `OFF`); lambdas sin X-Ray (DEV: todas `PassThrough`); Glue de las mallas sin `--enable-observability-metrics`. El API **sí** tiene logs de acceso y X-Ray en DEV.
- **ARQ-53** Los 12 repos de Glue registran texto libre, sin `ejecucion_id`, `JOB_RUN_ID`, duración ni conteos estructurados.
- **ARQ-54** Contrato de log sin unificar (skill con `ts`/`periodo`, código con `marcaTiempo`/`periodo_negocio`); la librería no trae `malla`, `etapa`, `paso`, `duracion_ms`, `resultado`, `config_version`.
- **ARQ-55** `pipeline-estado` (llave `amb#malla#periodo`) se sobrescribe: no guarda historial por paso.
- **ARQ-56** `except: pass` fuera de lo ya auditado (ARQ-26): SFTP enviar (5) y traer (4), `primas-previsional`, `pcr-emisiones`, `configuration-general`.
- **SEG-17** Job de notificación en `main` registra correos de destinatarios y enlaces; `short-link-redirect` registra el evento HTTP completo y `token -> URL`.
- **COS-10** Sin retención declarada en los grupos de logs. **Confirmado en DEV (us-east-1, 2026-11-19):** grupos de Glue y de todas las lambdas NIIF sin retención.

Ya conocidas que cierra el roadmap: ARQ-12, ARQ-26, ARQ-31, ARQ-32, ARQ-33, SEG-07, SEG-12, SEG-15. Plan: [[roadmap-observabilidad]].

## Comprobación en DEV de los 5 jobs de Emisiones (2026-12-19)
Con Logs Insights sobre `/aws-glue/jobs/output`, filtro `esquema = "niif17-log/1"`. Ejecuciones `EMISIONES-202606-20261219T201404Z` (detenida por ORA-04036) y `EMISIONES-202606-20261219T225836Z` (completa, con Gold frenado y luego cargado). Resultados en `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\validaciones\salidas\log-analytics-results-2026-12-20*.json`.

- **Funciona:** las dos fallas de datos salen en ERROR, clasificadas y con su job: `EXT-ORI-001` en `extraer_tabla` y `SCD-DAT-001` en `evaluar_freno_apagado` (Generales y Satélites). Cada falla se registra varias veces (error clasificado, fin del paso y, si el job cierra, fin del job): no contar ERROR como número de fallas. `request_id`, `etapa` y `mensaje` están en el 100 % de los eventos.
- **Inicio y fin:** 16 jobs con inicio y 15 con fin en la completa. Un job detenido a mano o por otra rama no deja `COMPONENTE_FIN`; se ve en el estado del job de Glue.
- **32 WARN en la completa, ninguno es una falla nueva:** 20 salen de las mismas 7 tablas vacías (Generales: `povdeudores`, `podecenal`, `cancelarhogar`, `urvdeudores`, `urdecenal`; Satélites: `poaccpersonales`, `urvdeudores`), que ya venían en 0 en ejecuciones anteriores. PCR Vida siguió sin freno por no tener `periodo_activo.json`, con 0 registros apagados.
- **Carpeta de hallazgos de PCR Vida vacía: es correcto.** `emissions_validation/application/run_validation.py` solo genera hallazgos por tablas sin filas o ilegibles, y ese caso no tuvo avisos de ese tipo.
- **Sin cubrir:** lambda configuradora, Step Function y crawlers no escriben en ese grupo; las métricas `NIIF17/*` no se revisaron.
- Mejoras por hacer (propuesta, sin aprobar): [[pendientes]], "Observabilidad de Emisiones".
