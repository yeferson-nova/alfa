# Memoria IA (estilo Obsidian)

La memoria del proyecto está en `C:\Users\rdpuser\Git\alfa\MemoriaIa\`. Este archivo solo contiene el estándar. El contenido vive en notas separadas dentro de esa carpeta y su **punto de entrada es `MemoriaIa\00-INDEX.md`**.

Al iniciar o al perder contexto: leer `MemoriaIa\00-INDEX.md` y abrir solo las notas que el tema requiera.

## Contexto de trabajo
- Todo el stack es AWS. Contexto: estándares bancarios colombianos; el marco normativo se toma de los documentos entregados ([[marco-normativo]]).
- Todo análisis busca brechas de **seguridad**, **costos** (en especial Athena) y **arquitectura**, contra los estándares de `Docs\02-estandares-banco\`.
- **No negociable:** al corregir deuda técnica se revisan y evolucionan también los archivos de configuración del componente (JSON de `cfg-datalake-niif-config-s3`, DynamoDB `cnf-mallas` y lo que publica la lambda configuradora), en el mismo cambio. Detalle en [[preferencias-usuario]].
- **Configuración de las mallas en DynamoDB (regla del usuario, 2026-12-29):** los JSON de `cnf-mallas`, `prs-estructuras` y `prg-programaciones` van solo en el repo `db-datalake-niif-upload-dynamo` (`C:\Users\rdpuser\Git\alfa-repos\s3\db-datalake-niif-upload-dynamo`), en `changes/<flujo>/` (`emisiones`, `cedidas`, `reaseguros`, `pcr` y los que vengan), un archivo por fila, con `{env}` y sin `CHANGE_ID`. No se generan filas ni zips en `Tareas\`. Detalle en [[db-datalake-niif-upload-dynamo]].
- **Conexión a Oracle por ambiente:** el JSON del repo lleva `datalake-{env}-acsele-sop-connection`. En DynamoDB `cnf-mallas` queda `datalake-dev-acsele-sop-connection` (DEV), `datalake-qa-acsele-sop-connection` (QA) y `datalake-prd-acsele-prd-connection` (PRD). En PRD el marcador `{env}` no alcanza: va el nombre real. Detalle en `Tareas\Modularizacion\README.md` (8.3) y en la skill (`configuracion-por-ambiente.md`).
- **Permisos solo por IaC (regla del usuario, 2026-12-23):** si en una ejecución de DEV o QA algo falla por permisos (`AccessDenied`, `UnauthorizedOperation`, política IAM, bucket, KMS, Lake Formation), **no se asigna el permiso por consola ni por CLI**, ni siquiera de forma temporal. Se para todo y se responde con una **ALERTA grande en texto** (rol, acción, recurso y archivo de la IaC donde falta). El permiso se corrige en la IaC (`iac-*`, por ejemplo `stacks/analytics/glue_jobs/data.tf`) y lo despliega Carolina (Leidy Carolina Posada, DevOps) por la IaC, para garantizar que llegue igual a DEV, QA y PRD. Detalle en [[preferencias-usuario]].
- **SQL aprobados de PCR (regla del usuario, 2026-12-28):** la lógica de negocio de referencia son `M1_EMISIONES.sql`, `M2_PRIMAS_CEDIDAS.sql`, `M3_REASEGUROS.sql` y `M4_PRIMAS_PCR.sql`, en `Docs\05-arquitectura\Reuniones\Extraccion\` (solo lectura). Las reglas se buscan ahí; apartarse de ellas es decisión del usuario, con evidencia. Los datos comprobados de Emisiones y Cedidas, y la base para Reaseguros, están en [[datos-negocio-pcr]]; todo dato nuevo de PCR se guarda ahí.
- **Primero Oracle, después código (regla del usuario, 2026-12-28):** en cifras de PCR se cierran todas las validaciones en Oracle antes de tocar código. Nada se asume. Cada consulta que se entrega dice dónde se ejecuta: Oracle, Athena o CloudShell.
- **Nada de comentarios en el código:** ni comentarios ni docstrings, en `src/` y en `tests/`; los nombres explican la intención. Únicas excepciones: los encabezados `# --- ... ---` de las secciones de constantes de configuración y la copia de referencia del job original en `tests/fixtures/referencia/`, que se deja idéntica. Fuera de ella, sin referencias a ambientes (QA) ni códigos de brecha en el código, ni en commits ni en PR. Se comprueba antes de hacer commit; si ya entraron, se reescriben los commits (no un commit de limpieza).

## Lenguaje
- **Nunca usar la palabra "corrida"** (en Colombia es casi una grosería). Decir **"ejecución"**, "ejecutar" o "volver a ejecutar" en respuestas, documentos, README, scripts, salidas, commits, PR y memoria. Detalle en [[preferencias-usuario]].

## Skill del proyecto (cargar al perder contexto)
- Skill `niif17-alfa` en `.claude\skills\niif17-alfa\SKILL.md`: lineamientos de arquitectura, calidad, código seguro, patrones de seguros, montos y costos (Glue/Athena) y uso de esta memoria. Sin código; las referencias se cargan por tema.
- Alcance del equipo: **sistema de jobs de Glue (medallón) y lambdas/jobs de notificación y certificación**.

## Dos formas de documentar
- **Para humanos:** `C:\Users\rdpuser\Git\Docs\`. Prosa clara, tablas y contexto completo para quien no conoce el proyecto. Mapa en `Docs\00-LEEME.md`.
- **Para IA (memoria):** `C:\Users\rdpuser\Git\MemoriaIa\`. Notas cortas y enlazadas, según el estándar de abajo.
- Si un tema tiene ambas, la nota de IA resume y apunta al documento humano (ejemplo: [[brechas-seguridad]]). No copiar el contenido completo.

## Dónde vive el código (regla del usuario, 2026-12-02)
- **El único lugar de los repos es `C:\Users\rdpuser\Git\alfa-repos`.** Adentro, una carpeta por tipo (`glue\`, `lambdas\`, `s3\`, `iac\`) y en cada una las carpetas de los repos (ejemplo: `alfa-repos\glue\data-datalake-niif-pcr-emisiones-glue-job`).
- Solo se **editan** archivos y se **crean ramas**. No se crean repos nuevos, carpetas de repo, clones ni copias de trabajo (`git worktree`). Si `alfa-repos` está en otra rama o con cambios sin commit, se pregunta antes de cambiarla.
- Commits **siempre sin coautor**. Detalle en [[repo-alfa-repos]].

## Proceso personal ↔ corporativo: solo nuestro, invisible para Alfa
- El paso de código entre el equipo personal y el equipo corporativo es **solo nuestro**. Incluye:
  - el repo `alfa-repos` (el segundo Git);
  - los scripts `exportar.ps1`, `generar-parches.ps1`, `aplicar-parches.ps1` y `sincronizar-repos.ps1`;
  - la carpeta `parches/`, `VERSIONES.md` y las etiquetas `enviado/*`.
- Para Alfa es transparente: **ningún entregable puede referenciarlo**. Esto aplica a `.md`, README, roadmaps, guías de prueba, prompts, diagramas y zips en `Tareas\`, `Docs\` o en los repos corporativos.
- En los entregables se nombra solo el repo corporativo (`data-datalake-niif-*`, `sc-datalake-niif-*`…), su ruta interna (`src\jobs\...`) y la rama o el commit **de ese repo**. Nunca `alfa-repos\...`, sus ramas, sus commits ni los dos Git.
- Ese proceso solo se documenta en `MemoriaIa\` ([[repo-alfa-repos]]) y en `alfa-repos\README.md`.

## Estructura
- `Tareas\`: tareas asignadas para humanos. `00-LEEME.md` (contexto del proyecto) y una carpeta por asignación (`T1-notificaciones`, `T2-lambdas-gestor-configuracion`, `T3-validaciones-reserva-matematica`) con `README.md` y sus entregables.
- `Docs\`: `02-estandares-banco` (solo lectura, nombres originales), `03-historias-usuario`, `04-manuales`, `05-arquitectura`, `06-brechas`, `07-entregables`, `08-estandares-desarrollo` (estándar propio de código, ver [[est-desarrollo-hexagonal]]).
- `MemoriaIa\`: `meta`, `contexto`, `repos`, `features`, `inprod`, `auditorias`, `pendientes`, `estandares`, `hu`, `reuniones`, `archivo`. Detalle en [[00-INDEX]].
- `Backend\`: ya no tiene código (desde 2026-11-12 vive en el repo `alfa-repos`, ver [[repo-alfa-repos]]); quedan maquetas HTML y documentos. La evidencia de AWS está en `EvidenciasAws\backend\` (fuera de Git).
- Detalle archivo por archivo en [[rutas-workspace]].

## Arquitectura general del proyecto
- Fuente de verdad: `Docs\05-arquitectura\diagramas\NIIF17_ModeloSolucion_V1.0.drawio` (draw.io, varias hojas; ~2,9 MB, no leerlo completo: extraer solo la hoja necesaria). Hojas: `Página-10`, `Página-3`, `Página-5`, `Página-1`, `Página-6`, `Página-2`, `Página-9`, `Copia de Página-5`.
- Resumen del flujo en [[arquitectura-niif17]]. Otros diagramas de la carpeta (`flujo-niif17-asis`, `recorrido-dato-niif17`) son derivados propios.

## Estándar (memoria IA)
- Una nota = un tema, en `MemoriaIa/<subcarpeta>/<nombre-en-kebab-case>.md`. Cada nota abre con una línea de resumen (`> ...`) para decidir si hace falta leerla. Nombres únicos en toda la memoria.
- Enlazar notas con `[[nombre-de-nota]]` (sin extensión ni subcarpeta), como en Obsidian.
- Cada nota inicia con frontmatter:
  ```
  ---
  tipo: contexto | referencia | repo | feature | inprod | auditoria | pendiente | preferencia | estandar | hu | tarea
  estado: vigente | en-pausa | obsoleto | nuevo (nuevo solo en fichas de repo)
  actualizado: AAAA-MM-DD
  ---
  ```
- Fichas de `estandares\` y `hu\`: reglas verificables (qué exige el documento), 10 a 20 líneas, con la ruta del archivo fuente.
- Brechas con ID único: `SEG-xx` (seguridad), `COS-xx` (costos), `ARQ-xx` (arquitectura), `CUM-xx` (cumplimiento). Mismo ID en la nota IA y en `Docs\06-brechas\`. Último usado: SEG-17, COS-12, ARQ-73, CUM-01.
- Un repo = una ficha en `MemoriaIa/repos/<nombre-del-repo>.md`, con la plantilla [[plantilla-ficha-repo]]. Una carpeta por tipo de nota: cambios nuestros en `features`, incidentes en `inprod`, brechas en `auditorias`.
- Validar antes de cerrar: `python C:\Users\rdpuser\Git\alfa-repos\scripts\validar-memoria.py` (frontmatter, enlaces, índice y fichas).
- Al aprender algo nuevo: actualizar la nota existente antes de crear otra. Si es un tema nuevo, crear la nota y agregarla al índice.
- No duplicar información entre notas; enlazar.
- Marcar lo no confirmado como "propuesta". Registrar dudas en [[preguntas-abiertas]] y trabajo por hacer en [[pendientes]].
- Los archivos fuente del banco no se renombran ni se editan.
- Idioma: español.

## Índice
El índice vive en `MemoriaIa\00-INDEX.md`: tabla "si necesitas X, lee Y", estructura de carpetas y lista de todas las notas. **Cada nota nueva se agrega ahí** (y cada repo nuevo, en `MemoriaIa\repos\00-mapa-repos.md`). Lectura obligatoria al iniciar:
- [[00-INDEX]] - mapa de la memoria
- [[traspaso-sesion]] - estado al día y qué no está en el repo (migración EN PAUSA desde 2026-11-11)
- [[repo-alfa-repos]] - el código vive en el repo `alfa-repos`, no aquí
- [[00-mapa-repos]] - los 35 repos de Alfa y su rol en el flujo
