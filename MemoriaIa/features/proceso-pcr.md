---
tipo: feature
estado: vigente
actualizado: 2026-12-20
---
# Proceso PCR: optimización, modularización y observabilidad

> Plan global de PCR (4 mallas en cadena). Objetivos por malla: extracción en 1,5 h como máximo, código modular y limpio, y observabilidad en 3 niveles. Empieza por la malla 1 (Emisiones). Humano: `Tareas\Modularizacion\PCR\README.md`.

## Qué es PCR (Víctor, 25 nov; [[reunion-extraccion-victor]])
- 4 mallas en cadena; cada una extrae, prepara y se certifica antes de la siguiente:
  1. **Emisiones** (primas emitidas; certifica Operaciones). **Existe:** `niif-snf-emisiones`, repo [[data-datalake-niif-pcr-emisiones-glue-job]], casos PCR Vida, Generales y Satélites.
  2. **Primas Cedidas** (certifica Operaciones), `M2`.
  3. **Reaseguros** (certifica el área de Reaseguros), `M3`.
  4. **Primas PCR** (certifica Actuaría), `M4`. Casi no lee Oracle: reutiliza lo de las mallas 1 a 3.
- La malla de 99 tablas para Analítica no es PCR. "PCR Vida" es un caso de la malla 1, no Primas PCR.
- **Alcance:** optimizar lo que existe. Manuel construye la versión base de cada malla; una malla entra al plan cuando está construida.

- **SQL aprobados:** M1 a M4 en `Docs\05-arquitectura\Reuniones\Extraccion\`. Datos, reglas y cifras comprobadas en [[datos-negocio-pcr]].

## Objetivos (decisión del usuario, 2026-11-25)
1. **Extracción en 1,5 h como máximo por malla.** Víctor pide de 2 a 3 h (3 a 4 h aceptable) para Emisiones. Línea base de Emisiones en DEV: 172 a 427 min ([[modularizacion-extraccion]]).
2. **Modular y limpio:** hexagonal, PEP 8, código limpio ([[est-desarrollo-hexagonal]]); la deuda técnica se cierra junto con su configuración ([[preferencias-usuario]]).
3. **Observabilidad en 3 niveles = logs, métricas y trazas** ([[roadmap-observabilidad]]).

## Reglas
- **Decisión del usuario (2026-11-25), ID de punta a punta en PCR:** el ID lo **genera la Step Function** (`$$.Execution.Name`); ese cambio es de la IaC (DevOps). **Nosotros lo recibimos de ahí en adelante** y lo pasamos en cada paso: configuradora, extracción, validación, remediación, Silver, SCD y certificación, hasta **certificar o no certificar y el cierre**. Es el mismo ID en todo el flujo y no se regenera en ningún paso. **Nunca se ejecuta sin ID y el ID nunca hace fallar un paso:** si la Step Function no lo envía o llega inválido, el paso genera uno único y lo propaga (hoy el job corre igual sin trazabilidad).
- Oracle no se toca (sin índices ni DDL; todo lo que sabemos de ella en [[oracle-acsele-pcr]]): se optimiza el lado Glue (pool de peticiones, pausa, concurrencia y recursos). Una sola conexión de servicio.
- Medir antes de cambiar, con corridas existentes. Resultados iguales (diferencia 0). No suponer.

## Carpetas (decisión del usuario, 2026-11-25)
- Global único (desde 2026-11-30): `Tareas\Modularizacion\README.md` (estándar, forma de trabajar, catálogo y §10.2 PCR); el README de `PCR\` se unificó ahí. Una carpeta por malla: `01-emisiones`, `02-primas-cedidas`, `03-reaseguros`, `04-primas-pcr`.
- Dentro de cada malla: `README.md` y `validaciones\scripts\` (scripts y SQL) y `validaciones\salidas\` (resultados, con el nombre del script y la fecha). Las salidas de PCR **sí van en Git**, sin datos personales, IDs de cuenta, IP ni claves.
- ALFAPRD sigue en `Tareas\Modularizacion\Extraccion\` (`alfaprd\validaciones\scripts\`).

## Forma de trabajar (decisión del usuario, 2026-11-30)
- Base para todo job nuevo: `Tareas\Modularizacion\README.md` §3 "Forma de trabajar". Estándar de código, ID y observabilidad en `Tareas\Modularizacion\README.md` ([[modularizacion]]).
- Orden: 0 línea base de tiempos (sin tocar código, con corridas existentes) → 1 modular → 2 deuda técnica → 3 observabilidad → 4 tiempos. Una rama encadenada por fase (`feature/pcr-<malla>-modular`, `-deuda-tecnica`, `-observabilidad`, `-tiempos`), commits cortos de un tema.
- El job tarda horas: fases 1-3 en una sola corrida de equivalencia; mientras corre se sigue con `probar-despliegue-dev.sh seguir`; scripts plantilla en `01-emisiones\validaciones\scripts\`.
- Verificado en Emisiones: son 4 ramas (no 3), cada una sale de la anterior.

## Parámetros de lectura comunes (2026-11-30)
- Catálogo único en `Tareas\Modularizacion\README.md` §8.2-8.5: los nombres de Emisiones (`max_sesiones_oracle`, `max_particiones_jdbc`, `max_concurrencia_jdbc`, `modo_fase`, `lectura_paralela`, `pausa_entre_fases_segundos`, `permitir_reanudacion`, `fetchsize`, `particiones_escritura`, `medir_lectura`, `filtro_spark`…) valen para todo job PCR que lea Oracle.
- Reglas: apagados por defecto (sin la clave, comportamiento original), mismo nombre y significado, tipos validados en `cargar_configuracion`, eventos `CONCURRENCIA_APLICADA` y `ADVERTENCIA_CLAVES_SIN_EFECTO`, y siempre en `cnf-mallas` y configuradora en el mismo cambio. Nombre nuevo solo si el catálogo no lo tiene.
- Sin librería común (librería compartida = *propuesta*): cada job copia de `emissions_extraction` `concurrency_policy`, `read_plan`, `table_tuning`, `parallel_runs`, `glue_connection` y `oracle_reader` (más `spark_filter`/`spark_contexts` solo si aplica el filtro en Spark; en Cedidas no).

## Regla: una mejora cuenta solo activa en la malla (usuario, 2026-12-09)
- Aplica a **todas** las mallas PCR (Emisiones con PCR Vida, Generales y Satélites; Cedidas; Reaseguros; Primas PCR). Estar en código o probada en DEV no basta: debe estar en modo `ACTIVO`, cargada en `cnf-mallas` y en la configuradora (sin inyección manual) y validada en una ejecución de la malla. Humano: `Tareas\Modularizacion\README.md` §8.6.
- Emisiones (2026-12-09): las 2:09 h se lograron con configuración inyectada por el script de prueba; la malla programada sigue como el original. `filtro_spark` **nunca se ha ejecutado en `ACTIVO`** (en `SOMBRA` la SQL pesada sigue yendo a Oracle: no ahorra) y **solo cubre tablas pequeñas** (Generales 17, Satélites 26, **PCR Vida 0**, que es el camino crítico). La configuradora descarta `contextos_spark` y no renderiza sus marcadores ([[cambios-cnf-mallas]] 7b). Las claves de reintento de Oracle tampoco están en `cnf-mallas`.
- **Plan de Emisiones solo con palancas propias (usuario, 2026-12-09):** `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\01-emisiones\plan-tiempos-lado-nuestro.md`. Orden: (1) reescribir 3 SQL de PCR Vida (`oavdeudores`, `insuranceobjectdco`, `urvdeudores`); (2) contexto en Spark para las tablas grandes de PCR Vida; (3) configuradora con todo el catálogo; (4) configuración ganadora en `cnf-mallas`; (5) `filtro_spark` `ACTIVO` en Generales y Satélites; (6) rangos y `hashexpression`; (7) claves de reintento. Sin DBA ni infraestructura. Se empieza por el 1.

## Estado
- Malla 1: línea base medida (tiempo por tabla y uso del clúster) y registrada en [[tiempos-pcr-emisiones]]. Pool de sesiones = 1 hoy, parametrizable; el clúster se queda igual y se usa al máximo. **Código modular listo (2026-11-25):** rama `feature/pcr-emisiones-modular` en `alfa-repos`, 155 pruebas en verde, 98 % de cobertura, mismo comportamiento que QA. Siguen: empaquetado (DevOps), equivalencia en DEV, deuda técnica, observabilidad y optimización. Detalle técnico en [[modularizacion-extraccion]].
- Malla 1: corrida final en DEV de 128,8 min (2:09), cifras iguales ([[tiempos-pcr-emisiones]]).
- Flujo completo hasta Gold por malla (2026-12-20): Emisiones 3 h 27 min sin esperas; Cedidas en curso, fase por fase contra noviembre en [[tiempos-flujo-pcr]].
- **Malla 2 (Primas Cedidas), desde 2026-11-30:** la versión base de Manuel está en `quality` (`9adb82c`). Análisis del código y plan en `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\02-primas-cedidas\`; ficha [[data-datalake-niif-pcr-cedidas-glue-job]]. Línea base medida (28,3 h). Entrega 2026-12-05. Sus parámetros propios (`ventanas`, `estrategia_llaves`) pasan al catálogo común; la lectura por llaves sin tabla completa es la única pieza nueva. **Objetivo (usuario, 2026-11-30): el mismo de Emisiones**, el estándar de `Tareas\Modularizacion\README.md` (4 objetivos, secciones 1-5 y lista de la sección 6), meta 1,5 h; el plan lo sigue punto por punto.
- Mallas 3 y 4: pendientes (Manuel).

## Flujo de punta a punta contra la arquitectura (auditoría 2026-12-18, sin ejecutar nada)
Comparado el diagrama aprobado (`Página-1` a `Página-3`, archivo sin cambios desde 2026-11-05) con las 3 Step Functions de `feature/stepfunctions-emisiones-cedidas` y el código de los repos.
- **Configuradora → Gold:** el medallón coincide (rastreadores, validación, remediación, Silver, SCD a Oro). Tres diferencias nuevas para llevar al arquitecto (sin ID todavía; asignar `ARQ-xx` al registrarlas en `Docs\06-brechas\`): (1) la lambda configuradora `niif-<env>-configuration-general` no está dibujada (lee `cnf-mallas`, publica en la Zona Recursos y arranca la Step Function, `emissions_configurator.py:46`); (2) no hay Zona Aterrizaje ni job de consolidación de Bronce: la extracción escribe directo en Bronce; (3) la dependencia Cedidas → Bronce de Satélites de Emisiones (`PrepararReutilizablesEmisiones`) no está dibujada.
- **Sin validar:** quién invoca la configuradora al inicio (EventBridge o manual) y cómo se dispara Cedidas después de Emisiones (no está encadenada en la Step Function de Emisiones).
- **ModeloTrazabilidad:** es de la arquitectura aprobada (`Página-1`, ícono DynamoDB, sin flechas, ARQ-31); no existe en código. Hoy los datos están en CloudWatch (logs `niif17-log/1` y métricas `NIIF17/*`); la tabla daría la vista por ejecución y paso. Preguntar a Víctor qué guarda y quién lo lee. X-Ray: opcional, no aporta hasta Gold (Glue no es compatible y la Step Function ya muestra los tiempos).
- **Después de Gold:** ver [[notificaciones-vs-arquitectura]] §Decisiones 2026-12-18.
