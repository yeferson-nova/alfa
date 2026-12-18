**Para:** Andrés Mauricio Castañeda Castañeda
**CC:** Leidy Carolina Posada Ortegon
**Asunto:** RE: Costo proyectados a fin de Noviembre de 2026 para ALFA-DATALAKE-DEV y ALFA-DATALAKE-QA

Hola Andrés,

Ya quedó en el backlog. Hice una primera revisión: **las extracciones de PCR sí aportan al aumento, pero en DEV explican cerca de una tercera parte. En QA todavía no lo puedo confirmar.**

**DEV**
- El aumento es casi todo de Glue: según la gráfica del correo, pasó de unos 100 USD en octubre a unos 1.200 USD al 24 de noviembre.
- La extracción de PCR Emisiones se ejecutó 34 veces entre el 16 y el 24 de noviembre y costó unos 362 USD. De ese valor, unos 125 USD son de ejecuciones detenidas o fallidas.
- Falta identificar qué procesos generaron el resto del gasto de Glue.

**QA**
- Glue ya venía subiendo desde septiembre (unos 500 USD ese mes y unos 820 USD al 24 de noviembre). No tengo el detalle por proceso de esos meses.

**Después del correo de Carlos**
- Primas Cedidas, en DEV: las pruebas del 26 al 28 de noviembre costaron unos 284 USD. Una extracción completa tarda 28 horas y cuesta unos 247 USD.
- Emisiones, en DEV: las 10 ejecuciones iniciadas entre el 7 y el 11 de diciembre costaron unos 406 USD y ninguna terminó bien. Una sola duró casi 26 horas, hasta que se detuvo a mano, y costó unos 228 USD.
- Emisiones, en QA: las ejecuciones del 9 y 10 de diciembre costaron unos 193 USD.

**Por qué la demora cuesta**
Glue cobra por el tiempo que el proceso está encendido, aunque esté esperando a Oracle. Estas extracciones usan 10 máquinas y pueden durar hasta 48 horas antes de que AWS las corte.

**Qué propongo**
1. Bajar ese límite de 48 horas y revisar si se necesitan las 10 máquinas (con DevOps).
2. Terminar la optimización de las extracciones. En la prueba de DEV del 30 de noviembre, Emisiones bajó de 5 h 21 min a 2 h 9 min, y de unos 47 a 19 USD por ejecución. Cedidas está pendiente de medir con la versión nueva.
3. Pedirle a Carlos el costo diario de Glue y S3 en DEV y QA, de septiembre a hoy, y a DevOps el historial de ejecuciones de Glue en QA. Con eso identifico qué procesos generan el resto.

Los costos por ejecución son estimados con el precio de lista de Glue (0,44 USD por DPU-hora); el valor exacto es el de la factura.

Quedo atento.

Yeferson Nova Almanza
