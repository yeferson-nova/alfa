---
tipo: referencia
estado: vigente
actualizado: 2026-12-21
---
# Comandos del script de verificación y reparación de Emisiones y Cedidas

> Comandos listos para copiar del único script de validación del flujo PCR (Emisiones + Primas Cedidas), en DEV, QA o PRD. Sirve para verificar el despliegue y reparar lo que falló en DEV sin cambiar el script en PRD.

Script: `Tareas\Modularizacion\PCR\01-emisiones\validaciones\scripts\verificar-despliegue-emisiones-cedidas.sh` (se sube a CloudShell del ambiente; en QA y PRD lo ejecuta DevOps). Salidas en `...\validaciones\salidas\`. Estado y contexto en [[pendientes]] §Estado del flujo Emisiones + Cedidas.

## Encabezado de cada bloque en CloudShell
```bash
export AWS_PAGER="" AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1 && cd ~
```

## Comandos para PRD (guardados por pedido del usuario, 2026-12-21)
```bash
bash verificar-despliegue-emisiones-cedidas.sh prd verificar
bash verificar-despliegue-emisiones-cedidas.sh prd reparar contrato-emisiones            # simula
bash verificar-despliegue-emisiones-cedidas.sh prd reparar contrato-emisiones aplicar    # respaldo en ~ y escribe
bash verificar-despliegue-emisiones-cedidas.sh prd reparar cedidas datos                 # muestra la ejecucion y los argumentos
bash verificar-despliegue-emisiones-cedidas.sh prd reparar cedidas remediacion aplicar
```
Para DEV o QA, cambiar `prd` por `dev` o `qa`.

## Modos de solo lectura
- `verificar`: código desplegado (huellas de 11 paquetes, 12 scripts y la configuradora), Step Functions, `cnf-mallas` igual a lo entregado, timeout de extracción ≥ 2880, conexiones, horarios del manager, permisos, Bronce separado, contratos de Emisiones del mismo lote, Pymes.
- `estado`: cómo van las últimas ejecuciones. `flujo`: después de ejecutar, datos del periodo en Bronce, Silver y Gold.

## Reparar (`reparar <accion> [simular|aplicar]`, simula por defecto; `aplicar` guarda respaldo en `~` antes de escribir)
| Acción | Qué arregla |
|---|---|
| `lote-cedidas` | Lotes de Cedidas en `niif/ACSELE/acsele_alfa` → ruta de `cnf-mallas` (copia, compara y borra con inventario) |
| `parametros-cedidas` | Rutas de Bronce viejas en `primas-cedidas/parametros_extraccion.json` |
| `contrato-emisiones` | `parametros_extraccion.json` de Emisiones sobrescrito con un lote viejo (restaura por versionado) |
| `pymes` | Quita 55139 de `PROGRAMACION#EMISIONES` |
| `cedidas <paso>` | Completa la última ejecución fallida de Cedidas: `datos`, `crawler-bronze`, `validacion`, `remediacion`, `silver`, `crawler-silver`, `gold`, `crawler-gold`, en ese orden |

## Regla: llegar a PRD sin cambios (decisión del usuario, 2026-12-21)
- En PRD no se permite cambiar scripts durante la ejecución: si algo hay que cambiar, se cancela el paso a PRD y hay multa. Por eso el `.sh` debe llegar listo para validar y reparar.
- **Condición:** las huellas son del código del 2026-12-21 (`FECHA_HUELLAS`). Si cambia cualquier archivo de los jobs, de la configuradora o de las filas de `cnf-mallas` antes de PRD, hay que recalcularlas y volver a probar el `.sh` en DEV y QA.
- **Obligación del agente:** todo cambio a lo que ya está hecho (código de los 11 jobs, configuradora, `cfg`, filas `cnf-mallas-<amb>`, rutas, Step Functions) se ajusta en el `.sh` en el mismo cambio: `HUELLAS_PAQUETES`, `HUELLAS_SCRIPTS`, `HUELLAS_CONFIGURADORA`, `HUELLAS_CNF`, `FECHA_HUELLAS` y las revisiones o reparaciones afectadas. Sin eso, el cambio no está terminado.
- **Cómo se calculan:** SHA-256 (16 primeros caracteres) sobre los `.py` del paquete ordenados por ruta relativa (`<paquete>/...`), con CRLF pasado a LF, en el formato `ruta\0contenido\0`; scripts: SHA-256 del archivo con LF. `cnf-mallas`: SHA-256 del JSON de cada campo de `asignar` con llaves ordenadas, números normalizados y el ambiente cambiado por `ENV`. El código de referencia es el de la rama `feature/pcr-optimizacion` (rama única de PCR); las mismas funciones (`huella`, `huella_campo`) están en el `.sh`.

## Antes de usarlo en PRD
- Los modos nuevos (`reparar`, conexiones, horarios, `cnf-mallas` entregado) se probaron sin AWS (sintaxis, pyflakes, huellas con números de DynamoDB); falta la prueba en DEV.
