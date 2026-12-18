**Para:** Andrés Mauricio Castañeda Castañeda
**CC:** Leidy Carolina Posada Ortegon
**Asunto:** RE: Costo proyectados a fin de Noviembre de 2026 para ALFA-DATALAKE-DEV y ALFA-DATALAKE-QA

Hola Andrés,

Revisé el consumo de los dos ambientes. **Sí: el consumo se disparó por PCR, y la causa principal son las extracciones.** En QA también subió el gasto de los jobs de Glue del dominio Clientes (`datalake-qa-clientes-*`), que por su nombre no son de NIIF.

**Costo real (USD, Cost Explorer)**

| Mes | DEV total | DEV Glue | QA total | QA Glue |
|---|---|---|---|---|
| Septiembre | 620 | 96 | 1.275 | 522 |
| Octubre | 644 | 117 | 1.627 | 586 |
| Noviembre | 2.278 | 1.750 | 2.379 | 1.173 |
| Diciembre (parcial, al 18) | 1.535 | 1.235 | 1.460 | 860 |

**Extracciones de PCR (estimado)**

| Ambiente | Noviembre | Diciembre (parcial) |
|---|---|---|
| DEV (Emisiones y Primas Cedidas) | 900 USD, la mitad de Glue | 1.030 USD, 83 % de Glue |
| QA (Emisiones) | 560 USD, la mitad de Glue | 700 USD, 82 % de Glue |

Antes de noviembre estas extracciones casi no tenían costo: solo unos 8 USD de pruebas de PCR Vida en DEV, en octubre.

**Qué más subió en noviembre**
- **DEV:** la preparación de datos de PCR Vida costó unos 390 USD, en pruebas que casi todas se detuvieron o fallaron. Este proceso no lee de Oracle. Quedan unos 320 USD sin identificar, que pueden ser de jobs de prueba ya eliminados.
- **QA:** los jobs `datalake-qa-clientes-*` costaron unos 450 USD, frente a unos 290 en octubre. Los de mayor gasto fueron `datalake-qa-clientes-bronze-acsele` (131 USD) y `datalake-qa-clientes-gold` (72 USD). Además, S3 y la red (VPC) subieron unos 105 USD cada uno; no he revisado la causa.

**Por qué cuestan tanto las extracciones**
- Glue cobra por el tiempo que el proceso está encendido, aunque esté esperando a Oracle. En DEV usan 10 máquinas y pueden durar hasta 48 horas antes de que AWS las corte.
- Más de la mitad de lo gastado en la extracción de Emisiones, sumando DEV y QA, es de ejecuciones detenidas o fallidas. La más costosa fue una de DEV del 11 de diciembre: duró casi 26 horas, hasta que se detuvo a mano, y costó unos 228 USD.

**Qué propongo**
1. Con DevOps, bajar el límite de 48 horas y revisar si se necesitan las 10 máquinas.
2. Terminar la optimización de las extracciones. En la prueba de DEV del 30 de noviembre, Emisiones bajó de 5 h 21 min a 2 h 9 min, y de unos 47 a 19 USD por ejecución. Falta medir Primas Cedidas con la versión nueva: la extracción completa que medimos en noviembre tardó 28 horas y costó unos 247 USD.

El costo por proceso es estimado con el precio de lista de Glue (0,44 USD por DPU-hora).

Quedo atento.

Yeferson Nova Almanza
