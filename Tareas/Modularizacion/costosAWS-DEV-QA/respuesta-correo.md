**Para:** Andrés Mauricio Castañeda Castañeda
**CC:** Leidy Carolina Posada Ortegon
**Asunto:** RE: Costo proyectados a fin de Noviembre de 2026 para ALFA-DATALAKE-DEV y ALFA-DATALAKE-QA

Hola Andrés,

Revisé el consumo de los dos ambientes. **Sí: el consumo se disparó por PCR, y la causa principal son las extracciones.**

**Costo real (USD, Cost Explorer)**

| Mes | DEV total | DEV Glue | QA total | QA Glue |
|---|---|---|---|---|
| Septiembre | 620 | 96 | 1.275 | 522 |
| Octubre | 644 | 117 | 1.627 | 586 |
| Noviembre | 2.278 | 1.750 | 2.379 | 1.173 |
| Diciembre (parcial, al 18) | 1.535 | 1.235 | 1.460 | 860 |

**DEV**

Todo el aumento de noviembre es de Glue: pasó de 117 a 1.750 USD. Los demás servicios, sumados, costaron lo mismo que en octubre (unos 527 USD). Los 1.750 USD se reparten así:

| Qué generó el gasto de Glue en noviembre | USD |
|---|---|
| Extracciones de PCR: Emisiones (unos 615) y Primas Cedidas (unos 285) | 900 |
| Preparación de datos de PCR Vida | 390 |
| Pruebas de PCR del 2 al 13 de noviembre, en jobs que después se borraron o se recrearon | 290 |
| Validación, remediación y Silver de PCR | 100 |
| Procesos que no son de PCR | 70 |

- **Extracciones:** en diciembre siguen siendo la causa principal, con unos 1.030 de los 1.235 USD de Glue.
- **Preparación de PCR Vida:** fueron pruebas, casi todas detenidas o fallidas. Este proceso no lee de Oracle y usa 15 máquinas.
- **Pruebas del 2 al 13 de noviembre:** 54 ejecuciones de la extracción de Emisiones y 56 pruebas cortas.

**QA**

- **Extracción de Emisiones:** unos 560 USD en noviembre, la mitad del gasto de Glue, y unos 700 USD en lo que va de diciembre, el 82 %. En octubre no se ejecutaba.
- **Jobs `datalake-qa-clientes-*`:** unos 450 USD en noviembre, frente a unos 290 en octubre.
- **[COMPLETAR ANTES DE ENVIAR, con la salida de QA: causa del alza de los jobs de Clientes, de S3 (+105 USD) y de la red VPC (+107 USD)]**

**Por qué cuestan tanto las extracciones**
- Glue cobra por el tiempo que el proceso está encendido, aunque esté esperando a Oracle. En DEV estas extracciones usan 10 máquinas.
- Más de la mitad de lo gastado en la extracción de Emisiones, sumando DEV y QA, es de ejecuciones detenidas o fallidas. La más costosa fue una de DEV del 11 de diciembre: duró casi 26 horas, hasta que se detuvo a mano, y costó unos 228 USD.
- En las pruebas de DEV podían durar hasta 48 horas antes de que AWS las cortara. Hoy el límite del job de Emisiones ya está en 4 horas.

**Qué propongo**
1. Con DevOps, llevar a los demás jobs de PCR el límite de 4 horas que ya tiene Emisiones en DEV, y revisar si se necesitan las 10 máquinas.
2. Terminar la optimización de las extracciones. En la prueba de DEV del 30 de noviembre, Emisiones bajó de 5 h 21 min a 2 h 9 min, y de unos 47 a 19 USD por ejecución. Falta medir Primas Cedidas con la versión nueva: la extracción completa que medimos en noviembre tardó 28 horas y costó unos 247 USD.

El costo total y el de Glue son los facturados. El reparto por proceso es estimado con el precio de lista de Glue (0,44 USD por DPU-hora).

Quedo atento.

Yeferson Nova Almanza
