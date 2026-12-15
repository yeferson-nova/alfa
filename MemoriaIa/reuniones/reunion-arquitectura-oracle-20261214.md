---
tipo: tarea
estado: vigente
actualizado: 2026-12-14
---
# Reunión del 2026-12-14: tiempos de extracción y Oracle, con el arquitecto Yair

> Con Yair Panqueva (arquitecto), Víctor, Andrés y Manuel. Acuerdo: antes de pedir más conexiones, pedir el DDL y ajustar las consultas a particiones e índices; luego el horario; al final las conexiones, con evidencias. Víctor reveló que la DBA mata las sesiones de más de 2 horas: cada lectura debe guardar y retomar antes de 1,5 h.

Transcripción automática (con errores): `Docs\05-arquitectura\Reuniones\teunion_yair_arquietctura-14-12-26.txt`. Glosario: "FIWARE" = firewall, "Datagard" = Data Guard, "Axel/Axelis" = Acsel-e, "DLL" = DDL, "FEPS/fet size" = `fetchsize`, "Groove" = Glue, "Cloud" = Claude. Motivo de la reunión: el correo a la base de datos sobre tiempos y una sola conexión (en el chat del 2026-12-14).

## Base de datos
- **Tiempos variables:** con 9 sesiones, 2 h un sábado y 4 h un lunes. Yair: acordar con el dueño de la base la franja sin picos. Víctor: comparar días equiparables (lunes contra martes) y promediar.
- **Yair: primero lo nuestro.** Saber, por tabla, particiones (columna, tipo, si es automática) e índices, y que las consultas vayan por la partición. Sin eso, infraestructura y la DBA devuelven la solicitud. En otro proyecto suyo bajaron los tiempos al consultar por partición.
- **Víctor:** con Oracle hay que indicar el índice con hints; si no, Oracle escoge. Desde AWS "ya se hizo lo humanamente posible"; falta el balance con infraestructura.
- **Fuente en PRD: Data Guard, no Golden Gate.** El proyecto se diseñó sobre Golden Gate (la preparación de 1:30 h allá tardaba 2 min). Golden Gate se apaga; la fuente de PRD es el **Data Guard de producción** (contingencia, réplica de Acsel-e) y soporte se basa en Data Guard. Índices y particiones pueden diferir de la base principal. Detalle en [[oracle-acsele-pcr]].
- **DDL:** Andrés lo pide a infraestructura, que lo pasa a la DBA. Para **PRD (el Data Guard de producción, no la base Acsel-e principal) y soporte**. Yair revisa con el DDL dónde mejorar.

## Acuerdo: orden de trabajo (resumen de Andrés)
1. Optimizar las consultas con el DDL (particiones, índices, hints).
2. Buscar el mejor horario de extracción con el dueño de la base.
3. Pedir más conexiones, con la evidencia de 1 y 2 (ejemplo: 1 conexión unas 24 h, 9 conexiones unas 2 h). Ruta: correo a Yair y Víctor → Jorge Mario (arquitectura) → infraestructura (John Wilson, gerente, y Armando Estrella). Puede pasar por el comité de diseño técnico.

## Al final: sesiones de más de 2 horas y entregas parciales (Víctor)
- **Script de la DBA en todas las Oracle de Alfa:** revisa las conexiones de más de 2 h y clasifica como "parasitarias" las no prioritarias. Si no están haciendo nada, las mata; si tardan en responder la revisión, también; si trabajan pero no son prioritarias y los recursos pasan un umbral, también. Los batch grandes empiezan después de las 7 p. m. y ahí se matan las nuestras.
- **Glue no se entera:** queda colgado como si la conexión siguiera viva. La sonda TCP no lo evita ([[inprod-emisiones-firewall-oracle-20261207]]).
- **Regla de Víctor:** a la **1:30 h** empezar a guardar: consolidar lo recibido, persistir lo pendiente, cerrar la conexión y retomar como continuidad. Controlar los bloques de respuesta (`fetchsize`) contra el reloj: si el siguiente bloque no alcanza antes de 90 min, no pedirlo.
- **Lo que dijo el usuario:** no conocía el script. Hay consultas en que Oracle lee disco más de una hora sin mandar filas: ahí no hay nada que guardar. Queda en el backlog (Andrés).
- Lo que se respondió en la reunión y lo que implica para el diseño: [[pendientes]] §Oracle: sesiones de más de 2 horas.

## Relacionadas
[[oracle-acsele-pcr]] · [[inprod-emisiones-firewall-oracle-20261207]] · [[reunion-extraccion-victor]] · [[modularizacion-extraccion]] · [[preguntas-abiertas]]
