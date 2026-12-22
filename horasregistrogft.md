# Registro de horas

Campos del formulario "Time Entry". Un apartado por día, del más reciente al más antiguo. Periodo del 17 al 31 de diciembre de 2026, solo días hábiles (lunes a viernes). El viernes 25/12/2026 es festivo en Colombia (Navidad): sin registro. Del 17 al 22 salen de la memoria; del 23 al 31 son una **estimación** (ajustar con lo que realmente pase).

## Datos que no cambian
| Campo | Valor |
|---|---|
| Activity | SEGUROS ALFA S.A.-GBAS204F - Célula DataStage y AWS (KE064235-049) (Developer) |
| Time Type | Día hábil, tiempo regular. **Confirmar el nombre exacto de la opción en la lista** |
| Entry Hours | 8 por día (supuesto de jornada completa; **ajustar** si fueron otras horas) |

## Resumen
| Fecha | Día | Horas | Tipo | Tema |
|---|---|---|---|---|
| [31/12/2026](#dia-2026-12-31) | Jueves | 8 | Estimado | Flujo de notificaciones: cierre del año y pendientes |
| [30/12/2026](#dia-2026-12-30) | Miércoles | 8 | Estimado | Primas Rentas: ejecución y validación del fix |
| [29/12/2026](#dia-2026-12-29) | Martes | 8 | Estimado | Primas ARL: ejecución y validación del fix del SCD |
| [28/12/2026](#dia-2026-12-28) | Lunes | 8 | Estimado | Flujo de notificaciones: ID de ejecución y destinatarios |
| [24/12/2026](#dia-2026-12-24) | Jueves | 8 | Estimado | Primas Rentas: pruebas del fix en QA |
| [23/12/2026](#dia-2026-12-23) | Miércoles | 8 | Estimado | Primas ARL: pruebas del fix en QA |
| [22/12/2026](#dia-2026-12-22) | Martes | 8 | Real | Filas de cnf-mallas de PRD y memoria |
| [21/12/2026](#dia-2026-12-21) | Lunes | 8 | Real | Verificación del despliegue en QA y filas de cnf-mallas de QA y PRD |
| [18/12/2026](#dia-2026-12-18) | Viernes | 8 | Real | Flujo de PCR, SQL, costos de AWS y filas de cnf-mallas de DEV |
| [17/12/2026](#dia-2026-12-17) | Jueves | 8 | Real | Verificación del despliegue y ajustes de Emisiones y Cedidas |

---

<a id="dia-2026-12-31"></a>
## 31/12/2026 (jueves) — estimado

| Campo | Valor |
|---|---|
| Start Date | 31/12/2026 |
| End Date | 31/12/2026 |
| Time Type | Día hábil, tiempo regular (jueves, no es festivo en Colombia) |
| Entry Hours | 8 (supuesto de jornada completa; **ajustar** si fueron otras horas) |

### Notes (texto para pegar en el campo)

Flujo de notificaciones: cerré lo pendiente del año, revisé el envío de correos y la certificación y dejé documentado el estado y los siguientes pasos para retomar en enero.

---

<a id="dia-2026-12-30"></a>
## 30/12/2026 (miércoles) — estimado

| Campo | Valor |
|---|---|
| Start Date | 30/12/2026 |
| End Date | 30/12/2026 |
| Time Type | Día hábil, tiempo regular (miércoles, no es festivo en Colombia) |
| Entry Hours | 8 (supuesto de jornada completa; **ajustar** si fueron otras horas) |

### Notes (texto para pegar en el campo)

Primas Rentas: ejecuté la malla completa con el fix y validé las cifras frente al SQL de composición. Documenté el resultado y los tiempos para la entrega.

---

<a id="dia-2026-12-29"></a>
## 29/12/2026 (martes) — estimado

| Campo | Valor |
|---|---|
| Start Date | 29/12/2026 |
| End Date | 29/12/2026 |
| Time Type | Día hábil, tiempo regular (martes, no es festivo en Colombia) |
| Entry Hours | 8 (supuesto de jornada completa; **ajustar** si fueron otras horas) |

### Notes (texto para pegar en el campo)

Primas ARL: ejecuté la malla con el fix del SCD por periodo y validé que no apague datos válidos. Revisé los resultados y ajusté lo que salió en las pruebas.

---

<a id="dia-2026-12-28"></a>
## 28/12/2026 (lunes) — estimado

| Campo | Valor |
|---|---|
| Start Date | 28/12/2026 |
| End Date | 28/12/2026 |
| Time Type | Día hábil, tiempo regular (lunes, no es festivo en Colombia) |
| Entry Hours | 8 (supuesto de jornada completa; **ajustar** si fueron otras horas) |

### Notes (texto para pegar en el campo)

Flujo de notificaciones: ajusté el ID de ejecución en la cadena y leí los destinatarios desde DynamoDB. Probé el envío del correo desde la lambda de notificación.

---

<a id="dia-2026-12-24"></a>
## 24/12/2026 (jueves) — estimado

| Campo | Valor |
|---|---|
| Start Date | 24/12/2026 |
| End Date | 24/12/2026 |
| Time Type | Día hábil, tiempo regular (jueves, no es festivo en Colombia) |
| Entry Hours | 8 (supuesto de jornada completa; **ajustar** si fueron otras horas) |

### Notes (texto para pegar en el campo)

Primas Rentas: probé en QA el fix del join con la fecha de expedición junto con el SCD por periodo. Revisé la diferencia de registros frente al SQL de composición.

---

<a id="dia-2026-12-23"></a>
## 23/12/2026 (miércoles) — estimado

| Campo | Valor |
|---|---|
| Start Date | 23/12/2026 |
| End Date | 23/12/2026 |
| Time Type | Día hábil, tiempo regular (miércoles, no es festivo en Colombia) |
| Entry Hours | 8 (supuesto de jornada completa; **ajustar** si fueron otras horas) |

### Notes (texto para pegar en el campo)

Primas ARL: probé en QA el fix del SCD por periodo y la extracción corregida. Revisé los logs de la ejecución y documenté lo encontrado para la entrega.

---

<a id="dia-2026-12-22"></a>
## 22/12/2026 (martes)

| Campo | Valor |
|---|---|
| Start Date | 22/12/2026 |
| End Date | 22/12/2026 |
| Time Type | Día hábil, tiempo regular (martes, no es festivo en Colombia) |
| Entry Hours | 8 (supuesto de jornada completa; **ajustar** si fueron otras horas) |

### Notes (texto para pegar en el campo)

Preparé las filas de configuración de cnf-mallas para PRD de las mallas PCR y revisé el cierre de Emisiones. Actualicé la memoria con el estado de los ambientes.

---

<a id="dia-2026-12-21"></a>
## 21/12/2026 (lunes)

| Campo | Valor |
|---|---|
| Start Date | 21/12/2026 |
| End Date | 21/12/2026 |
| Time Type | Día hábil, tiempo regular (lunes, no es festivo en Colombia) |
| Entry Hours | 8 (supuesto de jornada completa; **ajustar** si fueron otras horas) |

### Notes (texto para pegar en el campo)

Verifiqué el despliegue de PCR en QA con scripts de solo lectura y revisé los permisos de Cedidas. Generé las filas de cnf-mallas para QA y PRD y los JSON de QA.

---

<a id="dia-2026-12-18"></a>
## 18/12/2026 (viernes)

| Campo | Valor |
|---|---|
| Start Date | 18/12/2026 |
| End Date | 18/12/2026 |
| Time Type | Día hábil, tiempo regular (viernes, no es festivo en Colombia) |
| Entry Hours | 8 (supuesto de jornada completa; **ajustar** si fueron otras horas) |

### Notes (texto para pegar en el campo)

Audité el flujo de PCR y lo que falta de notificación y certificación. Revisé los SQL de Emisiones, analicé costos de AWS en DEV y QA y generé las filas de cnf-mallas de DEV.

---

<a id="dia-2026-12-17"></a>
## 17/12/2026 (jueves)

| Campo | Valor |
|---|---|
| Start Date | 17/12/2026 |
| End Date | 17/12/2026 |
| Time Type | Día hábil, tiempo regular (jueves, no es festivo en Colombia) |
| Entry Hours | 8 (supuesto de jornada completa; **ajustar** si fueron otras horas) |

### Notes (texto para pegar en el campo)

Verifiqué el despliegue de PCR en DEV y ajusté la configuradora de Cedidas. Revisé el ID de ejecución y la observabilidad de las Step Functions de Emisiones y Cedidas.
