---
tipo: feature
estado: vigente
actualizado: 2026-11-30
---
# Registro de tiempos: extracción de PCR Emisiones

> Tiempos medidos por paso (job, caso y tabla) de la línea base y de cada cambio, para el gráfico de la entrega. Meta: 90 min como máximo ([[proceso-pcr]]).

## Cómo se registra (cada cambio)
1. En CloudShell de DEV: `medir-tiempos-dev.sh` (y `medir-uso-glue-dev.sh` si cambia el uso del clúster). Lee corridas existentes; no lanza el job.
2. Guardar la salida en `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\validaciones\salidas\`.
3. En el equipo: `python consolidar-tiempos.py <salida.txt> --version "<versión>" --sesiones "<sesiones Oracle>"` (en `validaciones\scripts\`). Agrega o reemplaza las filas de esa medición en `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\tiempos\registro-tiempos.csv` (niveles `job`, `caso` y `tabla`). Ese CSV es la fuente del gráfico.
4. Agregar una fila a la tabla de abajo, con la versión y el cambio.

## Historial (DEV, mismo periodo 202606)
| Fecha | Versión / cambio | Sesiones Oracle | Lote | Job (min) | Núcleo + PCR Vida | Generales | Satélites | DPU-h |
|---|---|---|---|---|---|---|---|---|
| **2026-11-30 (final)** | `2e74157` + concurrencia + 5 tablas partidas en 4 (`lectura-paralela-final.json`), sin `medir_lectura`, configuración del respaldo del 29 nov sin configuradora (`jr_d7db8fd1…`) | tope 9 | 20261130134253 | **128,8** | núcleo 21,4; PCR Vida termina en 128,0 | termina en 61,8 | termina en 79,2 | 42,9 |
| 2026-11-29 | `2e74157` + concurrencia + 3 tablas partidas (`prepolicy`, `thirdpartymovementpolicy`, Generales `stpo_policyparticipationdco`), sin `medir_lectura` (`jr_eddb10cd…`) | tope 9 | 20261129012937 | 140,4 | núcleo 17,5; PCR Vida termina en 139,7 | termina en 57,9 | termina en 71,7 | 46,8 |
| 2026-11-28 | `2e74157` + concurrencia + lectura en paralelo (7 tablas en 4 particiones) + `medir_lectura` (`jr_1c20f583…`) | tope 9 | 20261128224002 | 115,6 | núcleo 43,5; PCR Vida termina en 115,0 | termina en 71,4 | termina en 103,0 | 38,5 |
| 2026-11-27 | `2e74157` + concurrencia + sombra + `medir_lectura` (`jr_08c85300…`) | tope 9 | 20261127185730 | 199,8 | núcleo 49,5; PCR Vida termina en 199,2 | termina en 86,2 | termina en 92,4 | 66,6 |
| 2026-11-26 | Fases 1–3 (`9a4cca5`, paquete manual), sin cambios de tiempo | igual (valores de hoy) | 20261126204954 | 311 | 109,1 | 73,4 | 128,9 | 103,7 |
| 2026-11-24 | QA `2086a5a0`, **línea base** | hasta 3 + 4 particiones | 20261124060016 | 321 | 119,5 | 66,8 | 135,3 | 107,1 |
| 2026-11-20 | QA `2086a5a0`, línea base | igual | 20261120213537 | 308 | — | — | — | 102,8 |
| 2026-11-19 | QA `2086a5a0`, línea base | igual | 20261119013542 | 282 | — | — | — | 94,0 |
| 2026-11-18 | versión anterior a la QA vigente (*por confirmar*) | — | 20261118054447 | 427 | — | — | — | 142,3 |

Los minutos por caso son de reloj (los casos van en serie); solo la corrida del 24 nov tiene la hora de fin de cada caso. Suma del tiempo de tablas en el lote del 24 nov: núcleo 29,8, PCR Vida 145,8, Generales 65,9 y Satélites 133,2 min (PCR Vida corre fases en paralelo).

Desde el 27 nov los casos corren en paralelo: sus columnas dicen en qué minuto terminó cada caso, no cuánto duró. La Oracle de DEV cambia mucho entre días (el 27, de 2 a 4 veces más lenta que el 24; el 28, parecida al 24), así que la mejora por cambio se mide contra las tablas sin cambio de la misma corrida. Corridas del 2026-11-27 detenidas o fallidas (`jr_4b0a6465…` sombra, `jr_511a00ce…` diagnóstico) no van a la tabla: llevan sombra y `medir_lectura`, y dos se detuvieron. La Oracle de DEV estuvo 3 a 5 veces más lenta ese día ([[modularizacion-extraccion]]).

## Tablas más lentas de la línea base (lote 20261124060016)
`INSURANCEOBJECTDCO` 22 min y `OAVDEUDORES` 21 min (3,7 M filas), `PREAGREEMENT` de Satélites 19 min (154 filas), `THIRDPARTYMOVEMENTPOLICY` 18 min (36,7 M), `STPO_POLICYPARTICIPATIONDCO` 14 min (7,3 M). Detalle y causas en [[modularizacion-extraccion]].
