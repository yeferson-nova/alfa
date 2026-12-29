---
tipo: contexto
estado: vigente
actualizado: 2026-12-29
---
# Traspaso entre sesiones (leer primero en una sesión nueva o remota)

Este es el estado al 2026-11-11 para que otra sesión de Claude (local o remota) siga sin perder contexto. **La memoria local de Claude (`~/.claude/...`) está vacía; todo vive en este repo.** Hay que leer `CLAUDE.md` (el índice), esta nota y la skill `.claude\skills\niif17-alfa\`. **Ojo:** `.claude` está en `.gitignore`, así que la skill solo existe en la máquina del usuario. Una sesión remota no la tiene y se guía por esta nota y por [[est-desarrollo-hexagonal]].

## Sesión 2026-12-29: cifras de Primas Cedidas 202606
- Código y configuración corregidos y desplegados en DEV; la malla aún no se ejecuta con el código nuevo. Todo en [[cifras-cedidas-202606]]; datos de negocio en [[datos-negocio-pcr]].

## Sesión 2026-12-21: Emisiones en QA y cierre de Cedidas en DEV
- Estado completo, comandos y respaldos en [[pendientes]] §Estado del flujo Emisiones + Cedidas (2026-12-21). Tiempos en [[tiempos-flujo-pcr]].
- QA: despliegue verificado con el `.sh` (huellas de código iguales a la rama), configuradora desplegada tras corregir SHA-1 (Sonar), Emisiones en ejecución por Julio desde las 11:00 Bogotá.
- DEV: Cedidas con Bronce propio `niif/primas_cedidas/acsele_alfa`; remediación OK; faltan Silver (en curso), crawlers, Gold y `dev flujo`.
- Riesgo abierto: alguien sobrescribe a mano `s3://niif-dev-assets/primas-cedidas/parametros_extraccion.json` con la versión vieja (sin validar quién).

## Sesión 2026-12-09: gestor de parámetros actuariales (tarea nueva)
- Reunión con Víctor, Julio y Zulmira ([[reunion-gestor-archivos-parametros-20261209]]). Tarea en [[gestor-parametros-actuariales]]: gestor de archivos + consolidación por funcionalidad; vigentes directo al SFTP de FIS para Prophet, sin certificación; salida B bajo demanda; aviso de rechazo.
- Hecho: cruce transcripción ↔ presentación ↔ pruebas de escritorio ↔ código en `Docs\05-arquitectura\Reuniones\GestorArchivos-20261209\cruce-transcripcion-ppt.md`; capturas 02 a 11 eliminadas (salían de la presentación). Corrección: el Gold SCD no alcanza solo con configuración (`cerrar_ausentes` debe ir en `false`, falta vigencia de negocio e `INACTIVAR`). Sin código.

## Sesión 2026-11-30: PCR Primas Cedidas (malla 2) entra al plan
- **Emisiones cerrada en tiempo:** corrida final en DEV de 128,8 min (2:09), PASS ([[tiempos-pcr-emisiones]]).
- **Cedidas:** repo [[data-datalake-niif-pcr-cedidas-glue-job]] (`quality` `9adb82c`). Carpeta `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\02-primas-cedidas\` con README, `plan-repo-pcr-cedidas.md` y `validaciones\scripts\medir-tiempos-cedidas-dev.sh` (solo lectura: lee corridas existentes, no lanza nada, porque una corrida completa dura casi 20 h según el usuario; sha `fa7d3b34feae`; probado en seco con `boto3` simulado). **Nada de código cambiado.**
- **Verificado en código:** una fase por corrida; con más de 5.000 llaves lee tablas completas de 400 a 6.000 M filas en 20 particiones; la validación espera `parametros_extraccion.json` que la extracción no escribe; las `em_*` de Emisiones no las produce ningún job de los repos; sin IaC ni configuración versionada. Detalle en la ficha.
- **Medido en DEV (1.ª corrida del script, 2026-11-30 19:55):** línea base 28,3 h y 561,9 DPU-h (03A→07 = 21,4 h); el job de DEV corre un script de 379 líneas que no es `quality`. Detalle en la ficha y en el README de la tarea. Se tapó en la salida un trozo de cuenta que dejó pasar el recorte de errores (el script ya oculta antes de recortar).
- **2.ª medición (20:06, `...-20261130-200625.txt`): fase 0 cerrada.** Lectura completa confirmada en las 6 fases lentas (guardan 1-1,5 % de tablas de 442 a 6.195 M filas). 03A-07 los corrió la Step Function `niif-dev-extraccion-primas-cedidas` (1.304,3 min); existe otra con la malla completa sin éxitos. `em_*` del 24 nov, escritas por `niif-dev-preparacion-reutilizables-emisiones` (por el nombre). El script de DEV (29 nov) es posterior a la línea base: versión de la línea base sin confirmar. El README de la tarea ya lo recoge (lo escribió otra sesión en paralelo; revisar cambios en disco antes de editar).
- **Fase 1 hecha sobre `quality` (orden del usuario):** rama `feature/pcr-cedidas-modular` en `alfa-repos`, 7 commits locales sin enviar (`324446e`, `937a5af`, `de3c575`, `7a9e5f8`, `8772981`, `99eda41`, `26c98bc`), 204 pruebas en Docker, 100 %. Falta el merge con la entrega de Manuel (1.4) y la deuda técnica (1.9). Reglas nuevas: sin `LEEME.txt` en el repo; el `README.md` solo al final de la fase 4 con indicación explícita; mensajes de commit sin archivos de pruebas o pipeline.
- **Roadmap de ejecución** (2026-11-30): `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\02-primas-cedidas\roadmap-ejecucion.md`, por fases con ítems (1 modularización + deuda técnica, 2 observabilidad, 3 pruebas, 4 tiempos, 5 entrega), sin calendario por días (pedido del usuario). Fases 1-2 en local; una corrida de equivalencia acotada (~1,5 h, *propuesta*: fases rápidas completas, las 6 lentas probadas por SQL en local); 4a parámetros comunes (~14 h, hipótesis); 4b lectura por llaves tras medir el reparto de llaves en Bronce. Lo seguro al 5 dic: fases 1-3 y 4a; 1,5 h puede pedir más corridas.
- **Siguiente:** cuando suban los componentes, decidir la versión base, copia de referencia y caracterización del flujo; IDs de brecha. Entrega el 2026-12-05 ([[pendientes]]).

## Sesión 2026-11-27 (tarde): incidente de Emisiones en PRD tras el cambio 9557121
- **Caso:** [[inprod-emisiones-despliegue-prd-20261126]]. Carpeta: `Tareas\Fixs\emisionesprod27\` (README, script de diagnóstico, salidas de PRD y DEV, respuesta al correo).
- **Causa confirmada con evidencia de PRD:** el schedule apuntó a `niif-prd-configuration-emisiones`, que no existe. El valor sale del mapa de la IaC (ARQ-68). En DEV no se vio porque G3 compite y corrige el destino (ARQ-69). Riesgo siguiente: ARQ-62 (`prd` frente a `prod`).
- **Decisión del usuario:** `configuration-emisiones` no debe existir; la configuradora de Emisiones es `configuration-general`. Nada de código cambiado; espera orden.
- **Fotos del corporativo:** `origin/corporativo/inprod-{main,quality,develop}` (7 repos) y `inprod-rmd-*` (`rmd-ext-estandar`, que trae el cambio de ruta Silver por `caso_uso` en `remediacion_estandar.py`).
- **Lección:** no suponer la causa. El usuario lo pidió dos veces; la causa se dio solo con la salida de PRD.

## Sesión 2026-11-26/27: PCR Emisiones, fase 4 (tiempo) en DEV
- **Objetivo:** cada malla en ~90 min, código modular y observable, cifras sin cambio. Plan y detalle en [[modularizacion-extraccion]] (§Fase 4); tiempos en [[tiempos-pcr-emisiones]].
- **Repo:** `alfa-repos\glue\data-datalake-niif-pcr-emisiones-glue-job`, rama `feature/pcr-emisiones-tiempos`. Commits de la sesión (sin coautor, todos enviados al corporativo y desplegados en DEV por Jenkins con PR): `a615713` (métricas por `PutMetricData`), `c3abe1c` (`medir_lectura`, `particiones_escritura`, `fetchsize` por tabla), `cf1538c` (`nucleo_en_paralelo`), `2e74157` (sombra sin `exceptAll` y sin tumbar la tabla; 312 pruebas).
- **En curso:** diagnóstico `jr_08c85300…` (18:57 UTC). Seguir con `bash probar-despliegue-dev.sh seguir <id>` en CloudShell; siguientes pasos en [[pendientes]] (§PCR Emisiones).
- **Hallazgos:** la Oracle de DEV varía 3-5x entre franjas (pregunta al DBA en [[preguntas-abiertas]]); >97 % del tiempo es lectura de Oracle; análisis de rangos de llave con 7 tablas candidatas ([[cambios-cnf-mallas]] 7d); `cnf-mallas` es una tabla DynamoDB sin repo conocido (preguntar).
- **Cómo se prueba en DEV:** Jenkins despliega `modulos.zip`, pero el job no tiene `--extra-py-files` (DevOps) y cada despliegue borra `pruebas-manuales/`: copiar el zip, subir `probar-despliegue-dev.sh` (verificar sha), `verificar`, `ejecutar-diagnostico` una sola vez.

## Sesión 2026-11-23: PCR Emisiones, PRD frente a QA
- **Caso:** [[inprod-pcr-emisiones-202606]]. Negocio pide que la extracción de junio cuadre con dos Excel; PRD trae cifras distintas a QA. **Decisión del usuario:** no asumir que el problema es nuestro ni que PRD y QA tienen los mismos datos; validar con código y scripts.
- **Entregado:** `Tareas\Fixs\PcrEmisiones\README.md` y `diagnostico\` (referencia, diagnóstico de solo lectura por ambiente, SQL fija de Oracle, comparador por capas, mapeo propuesto). Sin correr en AWS todavía.
- **Brechas nuevas:** ARQ-61 a ARQ-67 ([[auditoria-extraccion-2026-11]]; ARQ-66 = tomador repetido en Silver Generales; ARQ-67 = núcleo compartido extraído sin Pymes, causa de PCE-1, 2026-11-24). Código leído de `alfa-repos` `origin/main` (`3d5f623`, `quality` del 2026-11-20); la rama local de `alfa-repos` era `bugfix/scd-freno-periodo`, más vieja: leer siempre la foto vigente.
- **Cumplimiento:** los `.msg` y el RRC con nombres quedaron en `ee37aa7` (ya en el remoto). Pendiente de decisión.

## Sesión 2026-11-20: modularización de la extracción
- **Tarea nueva:** `Tareas\Modularizacion\` (transversal, abierta a más componentes) con `Extraccion\`. Memoria: [[modularizacion]] y [[modularizacion-extraccion]]. El objetivo es modularizar, cerrar la deuda técnica con su configuración y avanzar la observabilidad (fase 2a).
- **Reunión con Víctor sobre la extracción:** [[reunion-extraccion-victor]]. Consultas base `M1`-`M4` en `Docs\05-arquitectura\Reuniones\Extraccion\`: son la referencia de resultados.
- **Decisiones del usuario:** sin ODS (la Oracle actual no cambia); una conexión de servicio y el pool es nuestro; el tope de unidades se aprende midiendo; estrategia D (rangos de llave + semijoin) en refinamiento; no se usa DMS (no está en la arquitectura). No quedan preguntas para Víctor; las de Oracle van a Julio ([[preguntas-abiertas]]).
- **Brechas nuevas:** ARQ-57, COS-11, ARQ-58 y ARQ-59 ([[auditoria-extraccion-2026-11]]). Evidencia interna: `EvidenciasAws\dev-extraccion\`.
- **Repos afectados y tanda 3 en DEV** (tablas y rol IAM): en [[modularizacion-extraccion]]. El rol del proceso de extracción sí puede escribir en `ejc-ejecuciones` (política común) y lleva 13 políticas fuera de `alfa-repos`. Corregido el mismo día: primero se dijo que no tenía DynamoDB.
- **Sync de `quality` (2026-11-20, main `3d5f623`):** proceso de extracción sin cambios; el fix del SCD ya está en `quality` (rebasar la rama modular sobre main); son 6 mallas con el proceso de extracción estándar (PCR Vida pasó a Emisiones); ARQ-59 corregida (la configuradora general sí fija `MALLA_PK`). Las 13 políticas del rol no están en ninguna `quality`: **el lunes 2026-11-23 se pregunta a DevOps** (no se buscan más ni se suponen; los `iac-*` son de solo lectura).
- **Alcance y entregable (usuario, 2026-11-20):** los dos procesos de extracción son nuestros (Glue, pasos 2 y 3); el entregable es cerrar la deuda técnica y optimizar la extracción existente, no "las 99 tablas para Víctor". Error corregido: el de Emisiones se había anotado como de otro equipo (ahora ARQ-60 para sus copias).
- **Qué falta para empezar** (validado contra el código): sección en [[modularizacion-extraccion]]. El estándar solo espera la orden; Emisiones necesita antes su red de pruebas y su línea base; la llave del checkpoint sale de `conf_arl.py:530-542`.
- **Backlog y calendario:** `Tareas\Modularizacion\Extraccion\backlog.md` y `backlog-jira.csv`: épica EXT, 23 ítems, escenario Rápido, 4 sprints de 2 semanas desde el 23 nov y cierre aprobado en QA el 8 ene 2027 ([[modularizacion-extraccion]]).
- **Lección:** antes de proponer un hallazgo, buscarlo en la memoria. Esta sesión se repitieron RYC-01 y COS-05, y una hipótesis ya descartada en [[inprod-primas-rentas-202606]] §8.

## Sesión 2026-11-19/20: observabilidad y propuesta de arquitectura
- **Entregado (solo documentación, sin código):** informe técnico `Docs\06-brechas\roadmap-observabilidad.md` (fases 0 a 6, contrato de log v1, recorrido del `ejecucion_id` en Mermaid). Resumen y hechos verificados en DEV en [[roadmap-observabilidad]]; brechas ARQ-51 a ARQ-56, SEG-17 y COS-10 en [[auditoria-observabilidad-2026-11]].
- **Decisiones del usuario:** 3 niveles = logs, métricas y trazas; los tableros no son nuestro alcance (dejamos todo listo); retención por ambiente en IaC, PRD empieza en 180 días; la fase 6 reutiliza `PipelineObserver` y los SNS de plataforma. Los comandos y resultados de consola son internos (`EvidenciasAws\dev-observabilidad\`) y no van al informe.
- **Diagrama propuesta** (`NIIF17_ModeloSolucion_V1.0-propuesta.drawio`): observabilidad agregada en Página-2 (79 a 81) y Página-1 (82 a 84), en el estilo existente. Ver [[arquitectura-propuesta-niif17]].
- **Reunión con Víctor (2026-11-19):** pidió enlace corto dentro de postLogin, un Modelo de Identidades (enlaces y quién puede usarlos), corte por `id_token` y un modelo de segregación de eventos. Validado en código qué existe hoy ([[arquitectura-propuesta-niif17]]); puntos abiertos en [[preguntas-abiertas]]; redibujo de Página-2 en [[pendientes]].
- **Lecciones:** fijar `us-east-1` en todo comando de CloudShell; antes de decir "no existe", buscar en la memoria, Docs y el código.

## Memoria reorganizada (2026-11-12)
Empieza por `MemoriaIa\00-INDEX.md`. Ahora hay una carpeta por tipo (`repos`, `features`, `inprod`, `auditorias`, `pendientes`…) y una ficha por cada repo de Alfa (35, con su rol en el flujo, en `repos\`). Las rutas `Backend\...` de las notas son históricas: el código vive en el repo `alfa-repos` ([[repo-alfa-repos]]). Hallazgos nuevos del barrido de repos: [[auditoria-repos-2026-11]] (SEG-16, ARQ-45 a ARQ-49). Validar con `alfa-repos\scripts\validar-memoria.py`.

## Pausa de la migración (2026-11-11)
**Decisión del usuario:** se detiene la migración de la cadena de notificación y certificación. Mientras siga en pausa no se escribe código, no se lanza nada en DEV y no se envían solicitudes nuevas a DevOps. Solo se retoma cuando el usuario lo pida de forma explícita.

**Estado congelado:**
- Roadmap (`Tareas\T1-notificaciones\roadmap-notificaciones.md`):
  - Paso 1: hecho en código, sin envío real en DEV.
  - Paso 2: medido en DEV; falta PRD.
  - Paso 3: etapas 1 y 2 hechas; la 3 (prueba en DEV) está sin hacer.
  - Paso 4: etapas 1 y 2 hechas (orquestadora); espera a DevOps.
  - Pasos 5 a 9: sin empezar.
- Último commit propio de la migración: `f144291` "detalle indice pendientes". Después se subieron commits del caso Cognito (`24e1f19` a `df86ae8`, más el merge `527ced7`).
- **Nada del código nuevo está desplegado.** Lo único creado en DEV:
  - el job de prueba `niif-dev-notification-certification-prueba-v2`;
  - el código en `s3://niif-dev-assets/pruebas/notificacion-v2/`;
  - la política `niif-dev-notification-ses-templates`, creada por CLI y sin IaC (ver [[job-notificacion-ses]]).
- Solicitudes a DevOps **redactadas, pero sin confirmar que se enviaron**:
  - sección DevOps del README de la orquestadora (índice `status-pendingDate-index` en `niif-<amb>-notification-certification`, función, mapping, Scheduler y permisos);
  - sección "Lo que debe hacer DevOps" del README del job de certificación (job `-v2`, claves de los JSON globales, `athena:StopQueryExecution`, `--EJECUCION_ID`, rollback).
- El JSON global de DEV en Git (`EvidenciasAws\backend\S3\niif-dev-assets\configs\certification\json_global_notif_cert.json`) ya tiene los bloques `notification` y `orchestrator` y `dynamodb.pending_index`. **No se ha subido a S3.** `alert_recipients` sigue con el marcador `<CORREO_SOPORTE_NIIF>`.

**Al retomar, en este orden:**
1. Preguntar al usuario si DevOps respondió o si creó algo (índice, función, job `-v2`).
2. Revisar si cambió algo en DEV desde el 2026-11-11 (código desplegado de los jobs y las lambdas, JSON globales, tabla). Usar comandos de solo lectura para CloudShell.
3. Correr las pruebas de los 3 componentes y `verificar_copias_comunes.py`, y comprobar que siguen en verde.
4. Seguir con las pruebas en DEV (certificación etapa 3 con Primas ARL y orquestadora), confirmando cada paso. Luego el Paso 5.

**Entrega SNS → SES (1a) y HTML (1b): CERRADAS el 2026-11-18, en QA y en paso a PRD.** Queda solo llevar `--SES_SENDER` y `ses:SendEmail` a IaC ([[pendientes]]). Historial:
- Se entrega la versión actual (el script de `Tareas\paquete-release-notificaciones\`), sin la optimización. El checklist está en el historial de la sesión y se resume en [[inprod-enlaces-cognito-9411325]] y [[job-notificacion-ses]].
- **Ya hay acceso al Git de Alfa.** El usuario va a bajar los repos de los componentes afectados:
  - el job `niif-<amb>-notification-certification`;
  - las plantillas y los JSON de caso del bucket `niif-<amb>-assets`;
  - la IaC del rol, de los argumentos del job y del cliente de Cognito;
  - para leer, sin cambiar: las lambdas de la cadena.
  - Los nombres de los repos siguen el patrón `data-datalake-niif-*` / `sc-datalake-niif-*`; hay que confirmarlos en el Git.
  - **Copia de lectura en `alfa-repos\`** (ver su `LEEME.md`). En esta máquina no se puede clonar, así que el usuario clona en otra máquina y corre `sincronizar-repos.ps1`, que copia los repos sin `.git` a `lambdas\`, `glue\` y `s3\` y escribe `VERSIONES.md`. Los primeros commits (`3f44eb5`, `4f8e828`) subieron los repos como enlaces `160000` vacíos; el script los quita.
  - Pendientes: la lambda de `/post_login`, el Terraform (rol y argumentos del job, Cognito, API) y `sc-datalake-niif-certification`.

**Abierto fuera de la migración:**
- el caso en prod [[inprod-enlaces-cognito-9411325]] (espacio en el host del enlace de Auxilios);
- el incidente [[inprod-primas-arl-202606]] (paquete de release del fix de extracción);
- las decisiones del repo en [[pendientes]] (`.gitignore` sin commitear y evidencia de prod en `0c5931a`).

## Lo que no está en el repo
- `EvidenciasAws\` está en `.gitignore`: las evidencias de AWS (DEV y prod) solo existen en la máquina del usuario. Las conclusiones están resumidas en las notas y en `Docs\06-brechas\`.
- Las carpetas `dist/` (zips empaquetados) se regeneran con `scripts/package.sh`.
- Una sesión remota **no tiene acceso a AWS**. Los pasos de AWS se le entregan al usuario como comandos para CloudShell o pasos de consola, y solo para DEV.

## Estado de la cadena de notificación (detalle en [[roadmap-notificaciones]])
| Componente | Carpeta | Estado |
|---|---|---|
| Job de notificación (SES) | `alfa-repos\glue\data-datalake-niif-notification-certification-glue-job\` | 537 pruebas; configuración ya en el JSON global (bloque `notification`). En DEV el job aún tiene los argumentos viejos. Ver [[job-notificacion-ses]] |
| Job de certificación | `alfa-repos\glue\data-datalake-niif-certification-glue-job\` | 412 pruebas, no desplegado. Ver [[job-certificacion]] |
| Orquestadora | `alfa-repos\lambdas\sc-datalake-niif-notification-certification-orchestrator\` | 404 pruebas, no desplegada, espera a DevOps. Ver [[orquestadora-notificaciones]] |
| Evaluador compuesto, API de certificación, redirección de enlaces, post-login | `alfa-repos\lambdas\<recurso>\` | Solo esqueleto (carpetas y `niif_observability`) |

**Paso siguiente según el roadmap** (`Tareas\T1-notificaciones\roadmap-notificaciones.md`):
- Paso 5: transporte a FIS / Lambda SFTP.
- Paso 6: el resto de lambdas.
- En paralelo: las pruebas en DEV de la certificación y de la orquestadora, que requieren confirmación del usuario.

**Decisiones abiertas:** D2 (No certificar en `prg-programaciones`), D3, D4, D7, CER-H1 a CER-H7 y el nombre de la Lambda SFTP.

## Reglas que no se negocian (de [[preferencias-usuario]])
- Responder en español y conciso. No suponer: validar con código o evidencia y marcar las hipótesis.
- **No cambiar código sin una orden explícita** ("ejecuta", "hazlo", "aprobado, ejecuta"). Mientras tanto, solo análisis y documentación.
- Trabajamos solo en DEV; cada paso en AWS se confirma antes. QA y PRD son de DevOps.
- Configuración: un JSON en S3 por ambiente con la fuente en Git, sin valores por defecto ni duplicados. Ver `.claude\skills\niif17-alfa\references\configuracion-por-ambiente.md`.
- Código: hexagonal, PEP 8 con identificadores en inglés y logs JSON en español, sin comentarios ni docstrings. Funciones de hasta 40 líneas y hasta 8 parámetros, líneas de hasta 120 caracteres, compatible con Python 3.10. Estructura común de carpetas en inglés y un solo `README.md` por componente. Ver [[est-desarrollo-hexagonal]].
- Git: el commit y el push a `main` se hacen solo cuando el usuario lo pide, **sin línea de coautor** y con un mensaje muy corto en español.

## Cómo verificar el código
- En cada componente: `python -m pytest --cov` (o `tox`). Las pruebas incluyen arquitectura (dependencias entre capas) y calidad (sin valores quemados, largo de funciones y líneas).
- Las copias de la librería común: `python alfa-repos\scripts\verificar_copias_comunes.py`. Las 7 copias de `niif_observability` deben ser iguales; si se cambia una, se copia a todas.
