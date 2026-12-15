---
tipo: tarea
estado: vigente
actualizado: 2026-12-15
---
# Reunión del 2026-12-15: traspaso de los pendientes de Emisiones (Manuel a Yeferson)

> Julio y Manuel le pasan al usuario los 3 compromisos de Emisiones del correo de Zulmira (2026-11-25): Pymes (no se toca), Protección Financiera (es la consulta de notificación, no la extracción) e IVA de comisión de intermediario (6 tablas + ajuste, lógica del PDF del RRC). Manuel queda de subir una rama con lo que alcanzó a hacer. Recomendaciones: revisar la zona horaria del filtro de fechas y simplificar las rutas de Bronce a 5 niveles sin romper el contrato `parametros_extraccion.json`.

Transcripción pegada en el chat del 2026-12-15 (con errores: "Cuba" = QA, "Atenas" = Athena, "Jason" = JSON, "yo/Joe" = job, "parques" = Parquet, "crawler" = crawler de Glue, "RAM/ranita" = rama). Correo de origen: "Compromisos Emisiones PCR", Zulmira Oliveros, 2026-11-25, reenviado el 2026-12-15.

## Los 3 compromisos
| Compromiso | Lo que dijo Manuel | Estado |
|---|---|---|
| **Pymes (55139)** | "Ahorita no lo tocamos" | En pausa. En Git ya está en las listas de productos ([[inprod-emisiones-qa-20261211]] §Estado en Git) |
| **Protección Financiera** (Accidentes Personales y conceptos de Vida) | La data sí llega; el error estaba en la **consulta de Athena de la notificación/certificación de Emisiones**. Corregida en "la carpeta de desarrollo" | Falta ver el archivo (rama de Manuel). No es de la extracción |
| **IVA de comisión de intermediario** | Requiere extraer **6 tablas** en uno de los casos y ajustar el cálculo. La lógica sale del **PDF del RRC**, no del SQL certificado | Falta la rama. Las versiones de QA y DEV "se volaron" (se reemplazaron); en Git, Silver sin IVA y configs con IVA |

## Recomendaciones de Manuel
1. **Zona horaria del filtro de fechas:** cree que Oracle maneja UTC y que el filtro desde las 0:00 del día 1 trae registros de mayo (5 horas antes). Posible causa de un registro faltante en Primas Cedidas. **Por validar.** Hechos: `CONTEXTOPERATION.TIME_STAMP` es `DATE` (sin zona, [[oracle-acsele-pcr]]); las SQL usan literales `TO_DATE('2026-06-01 00:00:00', …)` y el job arma la ventana con fechas sin zona (`emissions_common/domain/period.py:7-15`). Con eso, el filtro en Oracle no convierte zona; *hipótesis* a revisar: el desfase aparece después, al leer el `DATE` en Spark o al filtrar en Silver/Cedidas.
2. **Rutas de Bronce:** hoy tienen unos 10 niveles (esquema, tabla, lote, periodo, `data`…), restos de pruebas. El crawler lee hasta el nivel 5: el catálogo tiene unas 500.000 "tablas" y Primas Cedidas falla leyendo esas rutas. Simplificar a 5 niveles (o ajustar los crawlers). Es deuda técnica.
3. **Contrato:** validación técnica, remediación, Silver y SCD consumen `parametros_extraccion.json`. Si cambian las rutas en `cnf-mallas`, verificar que todos los consumidores lean las rutas nuevas.

## Acuerdo
- Manuel crea una rama en Git con los archivos de IVA y Protección Financiera, la configuración de la malla y los jobs de preparación. **El usuario la espera para empezar.**

## Relacionadas
[[inprod-emisiones-qa-20261211]] · [[inprod-pcr-emisiones-202606]] · [[productos-genericos-emisiones]] · [[data-datalake-niif-pcr-emisiones-glue-job]] · [[data-datalake-niif-pcr-cedidas-glue-job]] · [[pendientes]]
