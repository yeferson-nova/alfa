---
tipo: repo
estado: nuevo
actualizado: 2026-12-29
repo: db-datalake-niif-upload-dynamo
categoria: s3
paso: 2 y 3 · Configuración de mallas (DynamoDB)
malla: transversal
---
# db-datalake-niif-upload-dynamo
> Repo de solo JSON (ítems de DynamoDB) que DevOps carga bajo demanda con Jenkins, por flujo. Es el único lugar de los JSON de configuración de las mallas (usuario, 2026-12-29). Lo creó Carolina (DevOps) el 2026-12-24.

## Rol en el flujo
- **Nuestro alcance (usuario, 2026-12-24): solo entregar los JSON de los ítems** (`changes/<flujo>/`) para que se actualicen en DynamoDB y la configuradora los tome. La carga y su programa (`.dynamo_upload.py`) son de DevOps; no se revisan ni se discuten. Según el usuario, no se despliega por Jenkins (el README dice lo contrario; por confirmar, no es nuestro).
- Reemplaza la carga manual de `cnf-mallas`, `prg-programaciones` y `prs-estructuras` (antes, `cargar-cnf-mallas.py` en CloudShell; ver [[cambios-cnf-mallas]]).
- Ejecución manual en Jenkins (`dynamoUploadNiifPipeline`, `Jenkinsfile`) con `DOMAIN` (el `CHANGE_ID` se eliminó; falta confirmar que el pipeline ya no lo pida). No corre al hacer merge. Etapas: Validate, credenciales (solo prd), Plan (simulación), Approval y Apply.
- Promoción: rama `feature/*` → PR a `develop` → `quality` → `main`, y ejecutar el job en cada rama.

## Entradas y salidas
- Entra: `changes/<flujo>/niif-{env}-<tabla>_<PK sin #>_<SK sin #>.json`, un ítem por archivo en formato DynamoDB (el README también acepta un archivo por tabla, como lista o salida de `scan`).
- Sale: escritura en `niif-{env}-cnf-mallas`, `niif-{env}-prg-programaciones` y `niif-{env}-prs-estructuras`; reportes `reporte_plan.json` y `reporte_apply.json`.

## Recursos AWS que toca
- Tablas `niif-{env}-cnf-mallas`, `niif-{env}-prg-programaciones` y `niif-{env}-prs-estructuras`.
- Cargar `PROGRAMACION#<malla>` dispara el stream, pero el manager solo programa con `activo=true` y `scheduleEstado=PENDIENTE` (`scheduler_configurators.py:406-470`). Los JSON del repo vienen en `PROGRAMADO`: no arrancan la malla, pero **sí pisan `periodoNegocio`**, que es de donde la configuradora toma el periodo (el de ARL trae `202601`).

## Código
- No hay código en el repo: la lógica vive en la librería de Jenkins (`analitica-library`, `.dynamo_upload.py` montado al ejecutar). `Dockerfile` con `python:3.12-slim` y `boto3==1.36.3`.
- Reglas de reemplazo del README: `{env}` → dev, qa o prd; en `main`, `datalake-{env}-acsele-sop-connection` → `datalake-prd-acsele-prd-connection`; en dev y qa, `datalake-{env}-alfaprd-{env}-connection` → `datalake-<env>-alfaniif-pre-connection`.
- Carga por ajuste: inserta lo que no existe, escribe solo los atributos de primer nivel nuevos o distintos (un mapa que cambia se reemplaza completo), conserva el resto y no borra ítems ni atributos.

## Estado
- Ejemplos: `changes/emisiones/9689837` (30 ítems de Emisiones, Cedidas y programaciones) y `changes/reaseguros/980000`. Son exportes viejos (fechas de nov y hasta el 10-dic; Cedidas `EXTRACCION` aún con `conexion`, no con `fuente` 4.0): no corresponden a lo cargado en PRD el 2026-12-23.
- Código nuevo nuestro: ninguno. La carpeta aún no tiene commit en `alfa-repos`: está excluida en `.git/info/exclude`.
- **No volver a cargar `emisiones/9689837`:** el `config` de Cedidas `EXTRACCION` y el `controlExtraccion` de Emisiones se reemplazan completos y vuelven a la versión vieja.

## Estructura (2026-12-29): Emisiones, Cedidas y README en el commit `cb64084` de `feature/pcr-optimizacion`, sin push
- Hecho con aprobación del usuario: `emisiones` (18 `cnf-mallas` + 3 `prs-estructuras`), `cedidas` (6) y README sin `CHANGE_ID`. `reaseguros` y `pcr` sin tocar. Vigilante de Emisiones y de Cedidas apagado en los 3 ambientes por ahora (usuario); en PRD el de Cedidas estaba encendido el 28-dic.
- **Cedidas al día con los cambios de cifras y Gold del 29-dic: commit `7d4a831`, sin push** (`EXTRACCION`, `SILVER`, `VALIDACION`, `SCD`; vigilante apagado también en `cfg-datalake-niif-config-s3`, commit `c18f1e8`, sin push). La configuradora simulada publica bien en dev, qa y prd. Cargar junto con los jobs nuevos. Desde hoy `cnf-mallas` se edita solo aquí; no más filas ni zips en `Tareas` (usuario).
- Nombres como en Emisiones, sin caracteres especiales: `niif-{env}-<tabla>_<PK sin #>_<SK sin #>.json`; el `#` va solo dentro del JSON.
- **Ojo:** la carpeta sigue excluida en `.git/info/exclude`; en esa rama solo están en Git esos 28 archivos (`reaseguros`, `pcr` y `Jenkinsfile` están en `main`). Al integrar con `main` habrá conflicto y reaparecen 9 archivos viejos de `changes/emisiones` (6 de Cedidas y 3 `prg-programaciones`): hay que borrarlos (8 borrados en `2d60e55`; queda el de ARL).
- `develop` del 29-dic (`c700dc1`, Carolina) ya quitó `<CHANGE_ID>`: `changes/<dominio>/*.json`, con `emisiones` (30), `pcr` (12) y `reaseguros` (9). El README de `develop` aún habla de `CHANGE_ID`; el pipeline nuevo no se ha visto.
- El contenido de `emisiones` en `develop` sigue siendo el viejo: cargarlo devuelve Emisiones y Cedidas a la versión anterior y falta `PREPARACION_REUTILIZABLES`.
- Origen de los JSON: la copia de PRD `val-prd-20261228T210459Z`, sin `fechaActualizacion`, `origenActualizacion` ni `filtrosEfectivos`. Simulado: contra PRD solo cambia la conexión de Cedidas a `acsele-prd` (corrección 1 de [[inprod-pcr-prd-emisiones-cedidas-20261224]]); contra los paquetes de DEV y QA difieren el vigilante de Emisiones (apagado en PRD) y 4 filas de Cedidas sin desplegar.
- `PROGRAMACION#*` fuera: recargarla pisa `periodoNegocio` (ARL trae `202601`).
- Reaseguros (7 filas) y Primas PCR (8) están completas para la configuradora de `develop` (`CONFIG_ROWS`). En `pcr`, los archivos `SCD_SILVER` y `SCD_VALIDACION` contienen `SILVER` y `VALIDACION`: solo está mal el nombre.
- Faltan ARL, Rentas, Endosos, Auxilios, ARP y RVI (`scan` de PRD de `cnf-mallas` y `prs-estructuras`).
- Reaseguros y Primas PCR escriben Bronce en `niif/ACSELE/acsele_alfa`, la ruta de Emisiones: mismo riesgo que tuvo Cedidas (`Conflicting directory structures`). Por validar.
- **Un dominio por flujo, al primer nivel (usuario, 2026-12-29): Primas PCR es un flujo independiente, como Emisiones.** `changes/{emisiones,cedidas,reaseguros,pcr}/`. Cada uno tiene su `PROGRAMACION#`, su `MALLA#` y su Step Function; entre ellos solo hay dependencia de datos (Primas PCR lee lo que dejan Emisiones, Cedidas y Reaseguros), sin Step Function que los encadene.

## Carga en DEV (2026-12-29)
- En el `develop` corporativo desde las 14:24 (PR 7 y 8, hora de Bogotá). La primera comprobación en DEV mostró 4 filas viejas de Cedidas (`EXTRACCION` 3.0) porque los archivos nuevos y los viejos convivían en `changes/cedidas` y `changes/emisiones`; qué `DOMAIN` se usó, sin validar. Tras volver a cargar, las 6 filas quedaron iguales al repo.
- **Un PR no borra lo que la rama nunca tuvo:** el borrado va en un commit propio. `2d60e55` quita 8 archivos (`1641bc1` los trae antes); se envía con `generar-parches.ps1 -Desde 1641bc1`. Integración en `develop` sin validar: hasta entonces no cargar `emisiones`.
- `PROGRAMACIONPRIMAS_ARL.json` (periodo `202601`) sigue en `changes/emisiones`: falta confirmarlo con su responsable. `PROGRAMACION#PRIMAS_ARL` de DEV está en `202601`; no se sabe si ya estaba así.
- `fechaActualizacion` de la fila no cambia con el pipeline: no sirve para saber si se cargó; se compara el contenido.

## Brechas y relacionadas
- [[cambios-cnf-mallas]] (cómo se entregaban los cambios), [[preguntas-abiertas]] §`cnf-mallas`, [[cfg-datalake-niif-config-s3]].
