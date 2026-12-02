---
tipo: auditoria
estado: vigente
actualizado: 2026-12-02
---
# Auditoría de la extracción frente al modelo de ciclos (2026-11-20)

> Cinco brechas nuevas de los procesos de extracción (estándar y Emisiones), contrastado con el lineamiento de Víctor y medido en DEV. Las previas siguen: RYC-01 (una conexión, tablas en secuencia) y COS-05 (`ReadTimeout` de 30 s).

Humano: `Docs\06-brechas\auditoria-extraccion-2026-11.md`. Plan: [[modularizacion-extraccion]].

- **ARQ-57 (alta):** no hay pausa entre ciclos; solo cascada; unidades por tabla, después de leer, con un tope que solo avisa (lo superan 8 tablas).
- **COS-11 (alta):** las dependencias son solo metadata; las hijas se leen completas (`acu_personas_naturales` 1,2 millones de filas para 7.002 afiliaciones; pivote de Rentas sin filtro, 22,6 millones).
- **ARQ-58 (media):** la duración de la lectura está mal medida (Spark lee en el conteo) y la duración total excluye la reconciliación final (*hipótesis*).
- **ARQ-59 (media):** el configurador exige un número fijo de ciclos y de registros (`conf_*.py`). Corregido 2026-11-20: `MALLA_PK` no cae al valor por defecto en la configuradora general, que lo fija por malla antes de importar el módulo (`lambda_function.py:264-266`); el defecto `MALLA#PRIMAS_ARL` sigue en el módulo y aplica si corre en una lambda por malla. Además el ambiente cae a `"dev"` si falta el contexto AWS (`lambda_function.py:248`).
- **ARQ-60 (media):** en DEV hay 8 jobs y al menos 4 copias del proceso de extracción de Emisiones en rutas distintas de S3, con corridas de hasta 8 horas (162 DPU-hora). Es nuestro alcance (corregido 2026-11-20: antes se anotó "de otro equipo").
- **Revisión 2026-11-23 (caso [[inprod-pcr-emisiones-202606]]), código de `quality` del 2026-11-20:**
  - **ARQ-61 (alta):** rutas quemadas por ambiente en la extracción de Emisiones: Silver derivada con `replace("alfa-datalake-qa-bronce", ...)` (`:581`, solo sirve en QA), Bronce común por defecto de PRD (`:52-53`); los JSON de `pcr_vida` de val/rem/SCD apuntan a DEV.
  - **ARQ-62 (alta):** la configuradora general solo acepta `dev|qa|prod` (`lambda_function.py:21`, `conf_emisiones.py:35`) y PRD se llama `niif-prd-*` → PRD corre otro código (ARQ-50). Por confirmar con la huella de PRD. **2026-11-27:** sigue en `main`. Solo actúa `conf_emisiones.py:26-35` (al importarse); `_AMBIENTES_VALIDOS` de `lambda_function.py` no se usa. En PRD no se ha visto porque la configuradora nunca se invocó ([[inprod-emisiones-despliegue-prd-20261126]]).
  - **ARQ-63 (alta):** checkpoint `_control/_SUCCESS.json` del mismo periodo y lote → `REUSED` sin leer Oracle (`:607-611`); lote fijo en PRG (`conf_emisiones.py:172`); `SUCCESS` con `calidad_fuentes=INCOMPLETA` (`:768-776`).
  - **ARQ-64 (descartada en QA 2026-11-23, filas = llaves):** Silver Generales repite montos por fila (movimientos por operación-póliza, base unida a unidades de riesgo solo por operación: `silver_generales.py:184`, `:804`).
  - **ARQ-65 (media):** Silver con productos/compañía fijos (`silver_generales.py:20-21`), `status` 2 por defecto (`:146`); exige `--RUTA_CONFIG_SCD`: la IaC `77de48cb` no lo pasa, pero la SF desplegada en DEV y QA sí (2026-11-23); confirmar en PRD.
  - **ARQ-66 (media):** el Silver de Generales arma `tomador`, `identificacion_tomador`, teléfono, email y pagadores con `concat_ws(",", collect_list(...))` por póliza sin `DISTINCT` ni versión vigente (`silver_generales.py:323-349`, desplegado DEV 2026-11-24): el mismo nombre se repite N veces (99,99 % de filas de 52897 con coma; hasta 46 repeticiones en 55059). Campo inservible para reportes y multiplica datos personales. Cuantificar con la sección `terceros` v2026-11-24.1 ([[inprod-pcr-emisiones-202606]]).
  - **ARQ-67 (alta, 2026-11-24):** tablas del núcleo con alcance `COMUN` se extraen una vez por lote y las usan los 3 casos de Emisiones, pero cada `config_extraccion_<caso>.json` trae otra consulta: `AGREGATEDPOLICY`, `PREPOLICY`, `EVENTDCO`, `RISKUNITDCO` y `PRODUCT` tienen 55139 solo en Generales (sha `71f8f1…` frente a `d42fcf…` en Vida/Satélites). La copia compartida quedó sin Pymes → 468 movimientos de Generales sin póliza en Bronce, perdidos en el Silver sin error (PCE-1). Corregir: núcleo con la unión de productos generada por la configuradora, falla si una tabla `COMUN` difiere entre casos y control de movimientos sin póliza ([[inprod-pcr-emisiones-202606]]).
- **Revisión 2026-11-27 (caso [[inprod-emisiones-despliegue-prd-20261126]]):**
  - **ARQ-68 (alta):** el mapa `configuradores` de la IaC (`conf_manager/parameters.tf:11`) lleva `EMISIONES` a `niif-<amb>-configuration-emisiones`, que no existe en ningún ambiente. Desde `main` del 26 nov el mapa se pasa como `CONFIGURADORES_JSON` y define el destino de los schedules. `CONFIGURADOR_GENERAL` y `CODIGOS_MALLA` no tienen efecto: el código no las lee. Ningún control valida que el destino exista. Causa del incidente de PRD.
  - **ARQ-69 (alta):** DEV no está homologado. `niif-dev-programador-configuraciones` (G3, sin IaC) volvió a leer el stream de `prg-programaciones` junto al manager. Las dos escriben el mismo schedule y queda el destino del último que escribe; eso ocultó ARQ-68 en DEV. Corrige la nota de [[inventario-lambdas]] que lo daba por apagado.
- **Revisión 2026-11-30 (caso [[inprod-rvi-lotes-ausentes-qa-20261130]]), `quality` del 27 nov:**
  - **ARQ-70 (alta):** remediación lee/escribe Silver en `caso_uso=<caso>` (`construir_ruta_destino_silver`, `:142-200`) y la exclusión de la extracción revisa la ruta Silver de siempre (`:619-770`): lotes anteriores al cambio quedan invisibles para la remediación. Causa del fallo de RVI.
  - **ARQ-71 (alta):** Bronce de tabla segmentada en `overwrite` sin partición por lote cuando no hay exclusión (`:1500-1520`): borra lotes que las llaves del segmento siguen usando. `anp_movimientos_pago` la comparten Rentas y RVI.
  - **ARQ-72 (alta):** `cfg-datalake-niif-config-s3` versiona `parametros_extraccion.json` (estado de ejecución) y `s3StaticDeployPipeline` publica todo `src/`: un despliegue pisa el estado de las corridas (QA 30 nov 19:41 UTC, 103 archivos).
  - **ARQ-73 (alta, 2026-12-02):** `validacion_tecnica_emisiones.py` (`val-tecnica-emisiones`) no aplica las reglas a las tablas con datos: `fallos_tabla` solo se suma dentro del caso sin filas (`:871-886`). Comprobado leyendo el código, sin ejecutar. Plan en [[pendientes]].
  - **COS-12 (media):** Silver de `anp_movimientos_pago` acumula la tabla completa por lote (6 × 22,9 M filas).
- Descartado con evidencia (no repetir): "la exclusión relee Oracle tres veces", ver [[inprod-primas-rentas-202606]] §8.
