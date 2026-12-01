# Roadmap de ejecución: Primas Cedidas

Parte de la [malla 2 de PCR](README.md). Dice **qué se hace en cada fase, en qué orden y cuándo se da por cerrada**, para lograr los tres objetivos: código modular, observabilidad y reducción de tiempo. El detalle técnico está en el [plan del repo](plan-repo-pcr-cedidas.md).

## Punto de partida (2026-11-30)
| | Hoy |
|---|---|
| Tiempo de la extracción | **28,3 h** de corridas (561,9 DPU-hora), lote `20261126000946`. Meta: **1,5 h** |
| Qué pone el tiempo | 6 fases leen tablas completas de Oracle y se quedan con el 1 % al 1,5 % de las filas (97 % del tiempo) |
| Ruta crítica | `02` → `03A` → `03B` → `03C` → `04C`: 1.252 de 1.696 min, y cada fase usa las llaves de la anterior |
| Código | Un solo script, sin pruebas |
| Observabilidad | Ninguna: un `print` al final, siempre `SUCCESS`, sin `ejecucion_id` validado |

**La restricción que manda:** una corrida completa dura 28 h. Todo lo que se puede probar en local se prueba en local, y en DEV solo se corre lo que aporta algo nuevo.

```mermaid
flowchart LR
    F1["1. Modularización<br/>+ deuda técnica"] --> F2["2. Observabilidad"]
    F2 --> F3["3. Pruebas<br/>local y en DEV"]
    F3 --> F4["4. Tiempos<br/>4a parámetros · 4b llaves"]
    F4 --> F5["5. Entrega"]
```

## Fase 1. Modularización
Ramas `feature/pcr-cedidas-modular` y, a partir de ella, `feature/pcr-cedidas-deuda-tecnica`. **El resultado no cambia.**

| # | Ítem | Estado |
|---|---|---|
| 1.1 | Entorno de pruebas (local y Docker, como Jenkins) | Hecho |
| 1.2 | Paquete hexagonal `ceded_extraction` y prueba de arquitectura | Hecho |
| 1.3 | Dominio de lectura: SQL por ventana, por llaves y completa; método según las llaves; rutas; fases. Probado contra el script original | Hecho (104 pruebas, 100 %) |
| 1.4 | Decidir la versión base (`quality` o la de DEV) con la entrega de Manuel | Pendiente: espera a Manuel |
| 1.5 | Copia de referencia del job y pruebas del flujo completo (`READY`, universo con `em_*`, fases, archivo de control) | Hecho |
| 1.6 | Casos de uso: extraer fase y extraer dataset | Hecho |
| 1.7 | Adaptadores (Oracle, S3, Glue, Spark), copiados de Emisiones donde aplica, y script de entrada delgado | Hecho |
| 1.8 | Dependencias y cobertura mínima de 80 %. El `README.md` del repo se arma al final de la fase 4, con indicación explícita | Hecho (204 pruebas, 100 %) |
| 1.9 | Deuda técnica con su configuración:<br/>• `parametros_extraccion.json` para la validación;<br/>• errores clasificados y estado real;<br/>• valores fijos a la configuración;<br/>• configuración versionada en `cfg-datalake-niif-config-s3`;<br/>• claves sin efecto | Pendiente |

**Se cierra cuando:** las pruebas de equivalencia y de arquitectura están en verde, con 80 % de cobertura o más, y cada brecha tiene su prueba y su cambio de configuración.

## Fase 2. Observabilidad
Rama `feature/pcr-cedidas-observabilidad`. Se reutiliza lo de Emisiones, sin rediseñar.

| # | Ítem |
|---|---|
| 2.1 | **ID de ejecución:** `--EJECUCION_ID` opcional; si no llega o es inválido, se genera uno y queda el evento `EJECUCION_ID_RESUELTO`. El ID va en cada fila, en el archivo de control y en el `parametros_extraccion.json` |
| 2.2 | **Logs:** contrato `niif17-log/1` en cada línea; `ERROR_CLASIFICADO` una vez por error, sin trazas completas |
| 2.3 | **Trazas:** `PASO_INICIO`/`PASO_FIN` por fase y por dataset, con la lectura de Oracle y la escritura medidas por separado |
| 2.4 | **Métricas:** `NIIF17/Extraccion` con la dimensión `malla`, por `PutMetricData`. Si falta el permiso, el job sigue y deja un aviso |

**Se cierra cuando:** las pruebas del contrato están en verde en local.

## Fase 3. Pruebas
Las fases 1 y 2 no cambian cifras: se prueban juntas.

| # | Ítem |
|---|---|
| 3.1 | **Local:** toda la suite en Docker, en verde |
| 3.2 | **Verificar el despliegue en DEV** (solo lectura): el job ejecuta el código que publica Jenkins y encuentra el paquete de módulos |
| 3.3 | **Corrida de equivalencia acotada** (*propuesta*, requiere visto bueno), de unos 90 min:<br/>• completas las 9 fases rápidas (`01`, `04A`, `04B`, `04D`, `05A` a `05C`, `07`), más la ventana 0 de `02` y `03A`;<br/>• las 6 fases lentas no se repiten: su SQL ya está probado igual en local, y su primera corrida es la de la Fase 4 |
| 3.4 | **Comparar** filas por dataset contra la línea base y revisar los logs: cada línea con `ejecucion_id` y la corrida reconstruible fase por fase |

**Se cierra cuando:** las mismas filas que la línea base y los eventos clave presentes.

## Fase 4. Tiempos
Rama `feature/pcr-cedidas-tiempos`. Cada corrida prueba una sola cosa y se compara contra la línea base, fase por fase.

| # | Ítem | Estimado (*hipótesis*) |
|---|---|---|
| 4.1 | **Parámetros comunes del catálogo de PCR:**<br/>• una sola corrida con todas las fases;<br/>• fases independientes en paralelo (`05`, `06` y `07` junto a la cadena `03`);<br/>• tope de 9 sesiones;<br/>• `REINSURANCEOPERATION` leída una vez en vez de 20 | ~14 h: la ruta crítica sigue leyendo tablas completas |
| 4.2 | **Medir el reparto de llaves** en Bronce, sin lanzar el job: script de solo lectura sobre el lote de la línea base, como `analizar-rangos-llave.py` de Emisiones | — |
| 4.3 | **Lectura por llaves** en `03A`, `03B`, `03C`, `04C`, `06A` y `06B`: rangos de llave con semijoin exacto si las llaves se agrupan, o lotes de `IN` por el índice si están dispersas | Lo que falta para 1,5 h; se estima con 4.2 |
| 4.4 | **Ajustes por tabla:** lectura partida solo donde ayuda, `fetchsize` y archivos de escritura | Menor |
| 4.5 | **Recomendaciones para Oracle** (índices, planes) a Víctor. Oracle no se toca | — |

**Se cierra cuando:** la extracción completa tarda 1,5 h o menos, con las mismas filas por dataset.

## Fase 5. Entrega
| # | Ítem |
|---|---|
| 5.1 | PR por rama, en orden: modular → deuda técnica → observabilidad → tiempos |
| 5.2 | Configuración en `cfg-datalake-niif-config-s3`, `cnf-mallas` y la configuradora, en el mismo cambio |
| 5.3 | Pedidos a DevOps (abajo) |
| 5.4 | Evidencia de antes y después en `validaciones\salidas\` y `tiempos\registro-tiempos.csv` |
| 5.5 | Demostración a Víctor: la línea base y la versión optimizada, fase por fase |

## Bloqueos y pedidos
| Qué | A quién | Fase |
|---|---|---|
| Subir los componentes actualizados (jobs, configuraciones, Step Functions, lambda del caso, CNF/PRG, IAM) | Manuel | 1 |
| Código y repo de `niif-dev-preparacion-reutilizables-emisiones`, que produce las `em_*` | Manuel | 1 |
| Job y Step Function de Cedidas en la IaC; el job debe apuntar al script que publica Jenkins y llevar `--extra-py-files` con el paquete de módulos | DevOps | 3 |
| El pipeline de Jenkins de Cedidas (`glueJobsNiffPipeline`) debe publicar el paquete de módulos, como el de Emisiones | DevOps | 3 |
| `cloudwatch:PutMetricData` en el rol del job y `--EJECUCION_ID` desde la Step Function | DevOps | 2 (no bloquea) |
