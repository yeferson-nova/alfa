---
tipo: contexto
estado: vigente
actualizado: 2026-12-30
---
# Índice de la memoria de IA

> Punto de entrada. Léelo primero, elige la nota que el tema pida y abre solo esa. Las notas son cortas y se enlazan con `[[nombre]]` (como en Obsidian); el nombre es único en toda la memoria, sin ruta ni extensión.

**Proyecto:** NIIF 17 de Seguros Alfa, todo en AWS. Nos toca el **sistema de jobs de Glue (medallón)** y las **lambdas y jobs de notificación y certificación** (pasos 2 y 3 del diagrama). Todo análisis busca brechas de seguridad, costos (Athena) y arquitectura contra los estándares del banco.

## Si necesitas…, lee
| Necesitas | Lee |
|---|---|
| Retomar el trabajo en una sesión nueva | [[traspaso-sesion]], luego [[pendientes]] |
| Entender el flujo de punta a punta | [[arquitectura-niif17]] y después [[00-mapa-repos]] |
| Tocar una pieza de la cadena de notificación o certificación (lambdas, enlaces, evaluador, orquestadora) | [[arquitectura-propuesta-niif17]]: las dos arquitecturas difieren ahí |
| Saber qué hace un repo y qué papel juega en el flujo | su ficha en `repos\` (lista en [[00-mapa-repos]]) |
| Dónde está el código y cómo se pasa al PC corporativo | [[repo-alfa-repos]] (comandos en `COMANDOS-ALFA-REPOS.md`, raíz del repo) |
| Dónde está cada archivo o carpeta | [[rutas-workspace]] (las rutas `Backend\` son históricas) |
| Estado de un cambio nuestro (SES, orquestadora, certificación, T2, T3) | `features\`: empezar por [[tareas-aws]] y [[roadmap-notificaciones]] |
| Un incidente en producción | `inprod\`: [[inprod-primas-arl-202606]] (su fix: [[fix-scd-freno-periodo]]), [[inprod-primas-rentas-202606]], [[inprod-enlaces-cognito-9411325]], [[inprod-pcr-emisiones-202606]], [[inprod-emisiones-despliegue-prd-20261126]], [[inprod-rvi-lotes-ausentes-qa-20261130]], [[inprod-emisiones-qa-20261211]], [[inprod-emisiones-firewall-oracle-20261207]], [[inprod-pcr-prd-emisiones-cedidas-20261224]], [[inprod-auxilios-lotes-ausentes-qa-20261224]], [[inprod-reserva-correo-en-espera-qa-20261224]] |
| Brechas de seguridad, costos o arquitectura (IDs `SEG`, `COS`, `ARQ`, `CUM`) | `auditorias\`: [[brechas-seguridad]], [[auditoria-pipeline-2026-11]], [[notificaciones-vs-arquitectura]], [[auditoria-repos-2026-11]] |
| Qué falta por hacer, o dudas sin resolver | [[pendientes]], [[preguntas-abiertas]] |
| Dónde van los JSON de configuración de las mallas (DynamoDB) | [[db-datalake-niif-upload-dynamo]] |
| Qué hay que cambiar en `cnf-mallas` o en la configuradora | [[cambios-cnf-mallas]] |
| Qué hay que pedirle a DevOps (un solo pedido) | [[pedido-devops-emisiones-cedidas]] |
| Cómo se programa una malla (PRG → schedule → configuradora → Step Function) o por qué no arrancó | [[programacion-mallas]] |
| Observabilidad: logs, ID de punta a punta, duraciones, tableros y alertas | [[roadmap-observabilidad]] |
| Optimizar el proceso PCR (Emisiones, Primas Cedidas, Reaseguros, Primas PCR) | [[proceso-pcr]], luego [[modularizacion-extraccion]]; tiempos de punta a punta por malla en [[tiempos-flujo-pcr]]; comandos para verificar y reparar en [[comandos-verificar-reparar-pcr]] |
| Parámetros actuariales (mortalidad, deslizamiento, prima de iliquidez), la base PRM, "PDM" o "gestor operativo" | [[parametros-actuariales-prm]] |
| La Step Function `gestor-archivos` (cargue de Campos Única Vez) | [[gestor-archivos-step-function]] |
| La tarea del gestor de parámetros actuariales (consolidación por funcionalidad, salida a FIS para Prophet) | [[gestor-parametros-actuariales]] |
| La Oracle Acsel-e de PCR: conexión, reglas, tamaños e índices, qué la hace lenta, % del tiempo en Oracle, alcance de las mejoras, solicitud al DBA, `em_1`, la regla de las 2 h (la DBA mata sesiones) y la fuente de PRD (Data Guard) | [[oracle-acsele-pcr]] |
| Modularizar un componente (extracción, remediación, validación, SCD) y cerrar su deuda técnica | [[modularizacion]], luego la nota del componente (ej. [[modularizacion-extraccion]]) |
| Cómo escribir código (estructura, errores, logs, pruebas, nombres) | [[est-desarrollo-hexagonal]] y [[est-gobierno-devops-niif]] |
| Formato de un PR (título, base, plantilla de descripción) | [[est-pull-requests]] |
| Qué exige un estándar o una historia de usuario | `estandares\` y `hu\` |
| Cómo prefiere trabajar el usuario | [[preferencias-usuario]] |
| Cifras de PCR, de dónde sale el ramo, grupos de reaseguro o empezar Reaseguros | [[datos-negocio-pcr]] |
| Crear la ficha de un repo | [[plantilla-ficha-repo]] |

## Estructura
| Carpeta | Contenido | `tipo` |
|---|---|---|
| `meta\` | Protocolo de trabajo: traspaso, rutas, preferencias, el repo del código, plantillas | contexto, referencia, preferencia |
| `contexto\` | Arquitectura, marco normativo, familia de mallas, entorno local, inventarios | contexto, referencia |
| `repos\` | Una ficha por repo de Alfa (38): qué hace, rol en el flujo, recursos, estado, brechas | repo |
| `features\` | Una nota por cambio nuestro: diseño, estado, decisiones | feature |
| `inprod\` | Incidentes en producción: síntoma, causa, evidencia, arreglo | inprod |
| `auditorias\` | Brechas y auditorías con ID único | auditoria |
| `pendientes\` | Trabajo por hacer y preguntas abiertas | pendiente |
| `estandares\` | Fichas de los lineamientos del banco y del equipo | estandar |
| `hu\` | Fichas de las historias de usuario transversales | hu |
| `reuniones\` | Notas de reuniones | tarea |
| `archivo\` | Notas obsoletas, solo para consulta | cualquiera, `estado: obsoleto` |

Cada nota empieza con `tipo`, `estado` (`vigente`, `en-pausa` u `obsoleto`) y `actualizado`; las fichas de repo agregan `repo`, `categoria`, `paso` y `malla`. El estándar completo está en `CLAUDE.md`.

## Fuera de la memoria
- `Docs\`: documentación para humanos (`Docs\00-LEEME.md`); los estándares originales del banco están en `Docs\02-estandares-banco\` y no se editan.
- `Tareas\`: tareas asignadas y sus entregables. `errores\`: documentos de incidentes.
- `EvidenciasAws\`: extracciones de las cuentas AWS (fuera de Git, con ARN y datos de cuenta).
- Repo hermano `alfa-repos`: **todo el código**, el mapa de versiones (`VERSIONES.md`) y los scripts, incluido `scripts\validar-memoria.py`, que revisa esta memoria.

## Todas las notas
**meta:** [[traspaso-sesion]] (estado al día, leer primero) · [[repo-alfa-repos]] · [[rutas-workspace]] · [[preferencias-usuario]] · [[plantilla-ficha-repo]]

**contexto:**
- [[arquitectura-niif17]]: pasos 1 a 12 del diagrama aprobado, con el detalle del paso 3 (nos competen 2 y 3)
- [[arquitectura-propuesta-niif17]]: nuestra segunda arquitectura (lambdas que faltan en la `Página-2`) y dónde difiere de la aprobada
- [[familia-mallas-alfaprd]]: las 6 mallas, jobs del diagrama frente a los desplegados
- [[inventario-lambdas]]: lambdas y Step Functions de DEV, con la evidencia de la limpieza
- [[gestor-archivos-step-function]]: Step Function de carga por archivo de Campos Única Vez (landing → Bronce → Gold), su revisión previa al desarrollo y las brechas; base para cargar los 8 parámetros actuariales
- [[datos-negocio-pcr]]: datos y reglas comprobadas de Emisiones y Cedidas y base para Reaseguros: SQL aprobados M1 a M4, universo, los tres ramos, grupos de reaseguro y cifras de control 202606
- [[oracle-acsele-pcr]]: Oracle Acsel-e común a las mallas PCR: conexión, reglas, 93 tablas con tamaños e índices, lentitud, 87 % del tiempo en Oracle, alcance, solicitud al DBA, `em_1`, sesiones de más de 2 h y Data Guard de PRD
- [[programacion-mallas]]: cómo una malla pasa de programada a corriendo, dónde se decide el destino, diferencias por ambiente y diagnóstico
- [[parametros-actuariales-prm]]: los 8 parámetros actuariales (6 CSV en Docs), Bronce `NIIF17_*`, bucket y base `niif-prm`, jobs `files-bronce-quality` y `prm-historic`; ningún job de los repos los lee
- [[repos-alfa-notificacion]]: hallazgos R-01 a R-06 de los repos de la cadena de notificación
- [[marco-normativo]]: Ley 1581, Decreto 1377 y circulares de la SFC
- [[entorno-local-localstack]]: pruebas locales con LocalStack

**repos:** [[00-mapa-repos]] (tabla de los 39 repos, con enlace a cada ficha)

**features:**
- [[tareas-aws]]: las tres tareas asignadas (T1 notificaciones, T2 configuración, T3 validaciones)
- [[roadmap-notificaciones]]: pasos 1 a 9 de la cadena de notificación y decisiones
- [[job-notificacion-ses]] · [[job-certificacion]] · [[orquestadora-notificaciones]]
- [[correo-notificacion]]: formato del correo de certificación
- [[monitoreo-grafana]]: observabilidad (Grafana fuera de alcance)
- [[roadmap-observabilidad]]: roadmap de logs, trazas y duración de punta a punta (2026-11-19, propuesta)
- [[modularizacion]]: tarea transversal de modularizar componentes, cerrar deuda y observabilidad (2026-11-20)
- [[proceso-pcr]]: plan global de PCR (4 mallas): extracción en 1,5 h como máximo, código modular y observabilidad en 3 niveles; carpetas por malla con validaciones
- [[comandos-verificar-reparar-pcr]]: comandos del script de verificación y reparación de Emisiones y Cedidas (DEV, QA y PRD)
- [[cifras-cedidas-202606]]: corrección de cifras de Cedidas 202606: causas, commits, configuración, cifra esperada del Gold y estado en DEV (2026-12-29)
- [[tiempos-flujo-pcr]]: tiempo de punta a punta (extracción a Gold) por malla y por paso: Emisiones 3 h 27 min; Cedidas por fase contra noviembre
- [[tiempos-pcr-emisiones]]: registro de tiempos (job, caso y tabla) de la línea base y de cada cambio, para el gráfico de la entrega
- [[vigilante-oracle-capas]]: diseño aprobado del vigilante por capas (sonda, vigilante por sesión, reintento con verificación de cierre, timeouts), hallazgos en el código y estado (2026-12-29)
- [[optimizacion-pcr-cedidas]]: contexto del paso de tiempo de Cedidas: por qué filtrar en Spark no ayuda, rangos de llave, qué se reutiliza de Emisiones y riesgos
- [[modularizacion-extraccion]]: modelo de ciclos de Víctor y lectura de dependencias por rangos (opción D, en diseño)
- [[productos-genericos-emisiones]]: productos como dato (catálogo, mapa de conceptos y controles), piloto Pymes; sin tocar la Oracle ni hacerle espejo (propuesta, 2026-11-25)
- [[diseno-propuesto]]: cambios propuestos en el paso 3 (sin confirmar)
- [[gestor-parametros-actuariales]]: tarea nueva (2026-12-09, 1 mes): gestor de archivos + consolidación por funcionalidad, vigentes al SFTP de FIS sin certificación; reglas de las pruebas de escritorio y brechas del Gold SCD
- [[fix-scd-freno-periodo]]: fix completo de Primas ARL (SCD por periodo, extracción, calidad del código), 33 hallazgos y plan de 7 días

**inprod:** [[inprod-primas-arl-202606]] · [[inprod-primas-rentas-202606]] · [[inprod-enlaces-cognito-9411325]] · [[inprod-pcr-emisiones-202606]] (PRD frente a QA, diagnóstico por capas) · [[inprod-emisiones-despliegue-prd-20261126]] (schedule a una lambda inexistente; riesgo ARQ-62) · [[inprod-rvi-lotes-ausentes-qa-20261130]] (remediación RVI sin lote: ruta Silver `caso_uso`, Bronce reescrito, despliegue que pisa el estado) · [[inprod-emisiones-qa-20261211]] (IVA/RRC a medias, `REUSED` sin copiar, reutilizables para Cedidas por primera vez) · [[inprod-emisiones-firewall-oracle-20261207]] (FortiGate corta a los 3600 s sin reset; latido o `EXPIRE_TIME` lo evita) · [[inprod-pcr-prd-emisiones-cedidas-20261224]] (paso a PRD 23 y 24-dic: falso positivo del vigilante, Emisiones completa hasta Gold y certificación, SES sin configuration set, Cedidas sin conexión; 7 correcciones) · [[inprod-auxilios-lotes-ausentes-qa-20261224]] (Auxilios 202602 en QA: lote de Rentas invisible en la raíz de Silver) · [[inprod-reserva-correo-en-espera-qa-20261224]] (ARP y RVI sin correo en QA: el compuesto espera a la otra malla del mismo periodo)

**auditorias:** [[brechas-seguridad]] · [[auditoria-pipeline-2026-11]] · [[notificaciones-vs-arquitectura]] · [[riesgos-glue-notificacion]] · [[auditoria-repos-2026-11]] · [[auditoria-observabilidad-2026-11]] · [[auditoria-extraccion-2026-11]]

**pendientes:** [[pendientes]] · [[preguntas-abiertas]] · [[cambios-cnf-mallas]] · [[pedido-devops-emisiones-cedidas]]

**reuniones:** [[reunion-diseno-pcr]] · [[reunion-extraccion-victor]] · [[reunion-modularizacion-optimizacion-20261201]] · [[reunion-gestor-archivos-parametros-20261209]] · [[reunion-arquitectura-oracle-20261214]] · [[reunion-traspaso-emisiones-manuel-20261215]] · [[reunion-productos-emisiones-20261221]]

**estandares:** [[est-etl]] · [[est-datastage]] · [[est-versionamiento-codigo]] · [[est-codigo-seguro]] · [[est-databrew]] · [[est-nuevos-cargues]] · [[est-gobierno-devops-niif]] · [[est-desarrollo-hexagonal]] · [[est-pull-requests]]

**hu:** [[hu-gobierno-ingestas]] · [[hu-linaje]] · [[hu-trazabilidad]] · [[hu-devops]] · [[hu-remediacion]] · [[hu-seguridad-acceso]]

**archivo:** [[estructura-repos-propuesta]] (obsoleta: los nombres no siguen el estándar de DevOps)

## Reglas de lectura
1. Ubica el tema en la tabla de arriba y abre una sola nota. Sigue los enlaces solo si hace falta.
2. Si una nota y el código discrepan, manda el código; corrige la nota y la fecha `actualizado`.
3. Lo no confirmado se marca "propuesta" o "por confirmar". Las dudas van a [[preguntas-abiertas]] y el trabajo a [[pendientes]].
4. Tema nuevo: crear la nota en la carpeta que le toque y agregarla aquí. Repo nuevo: ficha según [[plantilla-ficha-repo]] y una fila en [[00-mapa-repos]].
5. Antes de cerrar una sesión: `python alfa-repos\scripts\validar-memoria.py` debe terminar sin errores.
