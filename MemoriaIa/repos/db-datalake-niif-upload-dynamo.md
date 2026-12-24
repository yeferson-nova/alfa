---
tipo: repo
estado: nuevo
actualizado: 2026-12-24
repo: db-datalake-niif-upload-dynamo
categoria: s3
paso: 2 y 3 · Configuración de mallas (DynamoDB)
malla: transversal
---
# db-datalake-niif-upload-dynamo
> Repo de solo JSON (ítems de DynamoDB) que DevOps carga bajo demanda con Jenkins, por dominio y número de cambio. Lo creó Carolina (DevOps) el 2026-12-24.

## Rol en el flujo
- **Nuestro alcance (usuario, 2026-12-24): solo entregar los JSON de los ítems** (`changes/<dominio>/<CHANGE_ID>/`) para que se actualicen en DynamoDB y la configuradora los tome. La carga y su programa (`.dynamo_upload.py`) son de DevOps; no se revisan ni se discuten. Según el usuario, no se despliega por Jenkins (el README dice lo contrario; por confirmar, no es nuestro).
- Reemplaza la carga manual de `cnf-mallas`, `prg-programaciones` y `prs-estructuras` (antes, `cargar-cnf-mallas.py` en CloudShell; ver [[cambios-cnf-mallas]]).
- Ejecución manual en Jenkins (`dynamoUploadNiifPipeline`, `Jenkinsfile`) con `CHANGE_ID` y `DOMAIN`. No corre al hacer merge. Etapas: Validate, credenciales (solo prd), Plan (simulación), Approval y Apply.
- Promoción: rama `feature/<CHANGE_ID>` → PR a `develop` → `quality` → `main`, y ejecutar el job en cada rama.

## Entradas y salidas
- Entra: `changes/<dominio>/<CHANGE_ID>/niif-{env}-<tabla>_<PK sin #>_<SK sin #>.json`, un ítem por archivo en formato DynamoDB (el README también acepta un archivo por tabla, como lista o salida de `scan`).
- Sale: escritura en `niif-{env}-cnf-mallas`, `niif-{env}-prg-programaciones` y `niif-{env}-prs-estructuras`; reportes `reporte_plan.json` y `reporte_apply.json`.

## Recursos AWS que toca
- Tablas `niif-{env}-cnf-mallas`, `niif-{env}-prg-programaciones` y `niif-{env}-prs-estructuras`.
- Cargar `PROGRAMACION#<malla>` dispara el stream: el manager crea el horario y la malla arranca sola.

## Código
- No hay código en el repo: la lógica vive en la librería de Jenkins (`analitica-library`, `.dynamo_upload.py` montado al ejecutar). `Dockerfile` con `python:3.12-slim` y `boto3==1.36.3`.
- Reglas de reemplazo del README: `{env}` → dev, qa o prd; en `main`, `datalake-{env}-acsele-sop-connection` → `datalake-prd-acsele-prd-connection`; en dev y qa, `datalake-{env}-alfaprd-{env}-connection` → `datalake-<env>-alfaniif-pre-connection`.
- Carga por ajuste: inserta lo que no existe, escribe solo los atributos de primer nivel nuevos o distintos (un mapa que cambia se reemplaza completo), conserva el resto y no borra ítems ni atributos.

## Estado
- Ejemplos: `changes/emisiones/9689837` (30 ítems de Emisiones, Cedidas y programaciones) y `changes/reaseguros/980000`. Son exportes viejos (fechas de nov y hasta el 10-dic; Cedidas `EXTRACCION` aún con `conexion`, no con `fuente` 4.0): no corresponden a lo cargado en PRD el 2026-12-23.
- Código nuevo nuestro: ninguno. La carpeta aún no tiene commit en `alfa-repos`.

## Brechas y relacionadas
- [[cambios-cnf-mallas]] (cómo se entregaban los cambios), [[preguntas-abiertas]] §`cnf-mallas`, [[cfg-datalake-niif-config-s3]].
