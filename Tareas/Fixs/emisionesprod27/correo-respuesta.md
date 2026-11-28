**Asunto:** RE: Hallazgos en Producción – cambio 9557121 – Step Function niif-prd-emisiones

Buenas tardes, equipo:

Gracias por el reporte. Revisé la evidencia de Producción y de Desarrollo, y ya tenemos claro qué pasó.

**Qué pasó**
El despliegue quedó bien. El problema es que el schedule de Emisiones se creó apuntando a la lambda `niif-prd-configuration-emisiones`, que no existe. Anoche a las 10:00 p. m. el schedule se disparó, no encontró la lambda y no hizo nada más. La Step Function nunca arrancó, así que no se tocó ningún dato.

Una precisión sobre el punto 1: esa lambda no debe existir. La configuradora de Emisiones es `niif-prd-configuration-general`, que ya está desplegada. No faltó desplegar nada; lo que está mal es el destino del schedule.

**De dónde sale**
El destino viene de la IaC, del repositorio `iac-analytics-datalake-niif-operations-manager`, archivo `stacks/serverless/lambdas/conf_manager/parameters.tf`, línea 11. Ahí Emisiones quedó apuntando a `configuration-emisiones`, siguiendo el patrón de nombres de las otras mallas. Con el paso a `main`, ese valor pasó a la lambda que crea los schedules.

**Por qué en Desarrollo no se vio**
En Desarrollo hay una lambda antigua, `niif-dev-programador-configuraciones`, que también crea el schedule y lo deja apuntando a `configuration-general`. Las dos compiten y queda el destino de la última que escribe. Casi siempre ganaba la antigua, y por eso funcionaba. Hoy a las 11:29 a. m. ganó la otra, y Desarrollo falló igual que Producción. En Producción solo existe la nueva, por eso falla siempre. En QA todavía estoy revisando por qué funcionó, porque tiene la misma configuración.

**Qué propongo**
1. **DevOps:** corregir esa línea de la IaC a `configuration-general` y aplicarla por el pipeline, no a mano en la consola.
2. **Desarrollo:** estoy verificando un posible ajuste en la configuradora general. Valida el nombre del ambiente y espera `prod`, mientras que en Producción es `prd`. Si se confirma, lo corregimos en el mismo paso.
3. Con eso desplegado, reprogramar Emisiones en Producción.

**Para las próximas entregas**
- Retirar la lambda antigua de Desarrollo, para que los tres ambientes se comporten igual.
- Agregar al pipeline un control que avise si un schedule apunta a una lambda que no existe.
- Después de cada despliegue, confirmar que el schedule apunta bien y que la Step Function arranca.
- Activar una alerta cuando un schedule falle, para enterarnos el mismo día.

Quedo atento para coordinar con DevOps el ajuste y la nueva programación.

Saludos,
