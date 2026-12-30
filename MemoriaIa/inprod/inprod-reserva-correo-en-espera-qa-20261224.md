---
tipo: inprod
estado: vigente
actualizado: 2026-12-30
---
# Incidente: Reserva Matemática termina bien en QA pero no envía el correo de certificación (24 dic 2026)

> No falló el envío: ARP y RVI comparten un solo correo por periodo (`NIIF17#casosCompuestos#2`) y el evaluador respondió `COMPOSITE_WAITING` en las dos ejecuciones. Se ejecutó una sola malla de cada periodo después de que el correo anterior ya había usado a su pareja.

## Evidencia (QA, solo lectura, 30 dic; horas de Bogotá)
- `arp-202604-auto-20261224T190018Z-d76b2d6b` y `rvi-202606-auto-20261224T220537Z-f06b2d97`: `COMPOSITE_WAITING`, terminan en `SuccessEsperandoComposite` (la Step Function queda `SUCCEEDED`, sin aviso).
- Tabla `niif-qa-composite-notification-status`:

| Periodo | ARP | RVI | Correo anterior |
|---|---|---|---|
| 202603 | listo (29 dic) | `CONSUMED` | 27 oct 16:59 |
| 202604 | listo (24 dic) | `CONSUMED` | 27 oct 19:02 |
| 202605 | listo (3 dic) | `CONSUMED` | 28 oct 14:34 |
| 202606 | `CONSUMED` | listo (24 dic) | 16 dic 17:23 |

## Causa (código)
- Evaluador: el grupo exige los dos miembros en `READY_TO_NOTIFY` (`composite_notification_evaluator.py:64-77` y `:454-467`).
- Al enviar, el job de notificación marca los miembros `CONSUMED` (`notification_certification.py:561-600`). Reprocesar solo una malla deja el correo en espera hasta ejecutar la otra.

## Riesgo al completar la pareja
- El correo lee Gold con `act_reg = 1` y `per_corte` del periodo; `PER_CORTE` es parte de la llave del SCD, así que cargar otro periodo puede apagar el anterior (regla de [[fix-scd-freno-periodo]]). Falta ver en Athena qué periodo está activo en cada tabla.
- RVI 202603 falló el 29 dic: error sin ver. RVI de otros periodos podría caer en ARQ-70/71 ([[inprod-auxilios-lotes-ausentes-qa-20261224]]), hipótesis.

## Abierto
- Qué periodo necesita certificar el negocio.
- Sin aviso cuando el correo queda en espera, y regla para reprocesar una sola malla: sin decidir.

Relacionado: [[sc-datalake-niif-composite_notification_evaluator]], [[data-datalake-niif-notification-certification-glue-job]].
