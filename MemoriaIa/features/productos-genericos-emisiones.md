---
tipo: feature
estado: vigente
actualizado: 2026-12-15
---
# Productos genéricos en Emisiones (piloto Pymes)

> **Propuesta (2026-11-25), sin aprobar:** que un producto nuevo o retirado entre y salga de Emisiones como dato (catálogo y mapa de conceptos en AWS), sin editar consultas ni código. Pymes (55139) es el piloto que definió negocio.

## Origen
- Reunión del 2026-11-24 (Manuel Machado): Pymes se dejó por fuera a propósito como caso piloto, decisión de Víctor y Jorge. El objetivo es una extracción que tome los productos nuevos o retirados de forma automática; los productos nuevos pueden traer tablas o atributos nuevos.
- Falta una reunión para definir quién mantiene la lista de productos. Detalle en [[inprod-pcr-emisiones-202606]].

## Restricciones (usuario, 2026-11-25)
- **No se toca la Oracle ACSELE**: nada se crea ni se cambia ahí.
- **No hay base espejo de la Oracle.** El Bronce sigue siendo lo de hoy: tablas configuradas, filas del periodo y de la compañía, en archivos por corrida.

## Problema: el producto está escrito a mano en tres lugares
| Dónde | Efecto |
|---|---|
| `IN (...)` en ~40 consultas, repetido por malla (`config_extraccion_<caso>.json`, `cnf-mallas`) | Listas distintas entre casos en tablas `COMUN` → Pymes sin póliza ([[auditoria-extraccion-2026-11]], ARQ-67) |
| `PRODUCTS` en `silver_generales.py` | Hay que editar código por producto (ARQ-65) |
| Listas de conceptos en `silver_generales.py` | Conceptos nuevos se pierden (PCE-1b, PCE-2) |

Regla del usuario (2026-12-01): los IDs de producto varían; no son constantes ([[preferencias-usuario]]).

## Propuesta (4 piezas)
1. **Catálogo de productos en AWS** (DynamoDB o JSON en S3 versionado en Git), mantenido por el área:
   - código, nombre, compañía y caso;
   - estado: `detectado`, `piloto`, `activo` o `retirado`;
   - vigencia.
2. **Lista de productos desde el catálogo.** La configuradora la arma una vez para todas las mallas y todas las consultas. La Oracle se sigue leyendo igual que hoy: periodo, compañía y productos. Base existente: el bloque `clasificacion_caso` de la configuración.
3. **Mapa de conceptos en AWS:** concepto → métrica (prima, comisión, recaudo, IVA) y signo. Por defecto aplica la regla por sufijo del Silver actual (`DEV` y `ANU` restan, `REHAB` suma; `silver_generales.py:739`). El Silver lee el mapa en lugar de listas en el código.
4. **Controles que avisan, nunca pierden en silencio:**
   - producto con movimientos que no está en el catálogo (se compara contra `PRODUCT`/`PREPRODUCT`, que ya se extraen);
   - concepto con monto sin mapear;
   - movimientos sin póliza;
   - columna o tabla nueva frente a la corrida anterior;
   - cuadre Oracle frente a Bronce por producto y concepto.

## Tablas propias de producto
- Son tablas de la Oracle que solo usa un producto: `PO*`, `UR*` y `OA*`. Ejemplos: `POMIHOGARSEGURO`, `URMASCOTAS`, `OAINCTERRDEUDORES`; ya se extraen en Generales.
- La lectura de los prefijos (póliza, unidad de riesgo, objeto asegurado) es **deducción por el nombre**.
- Propuesta: un **perfil de producto** en AWS que diga qué tabla y columna de origen alimenta cada campo del modelo común del Silver.
- Pymes no tiene tablas propias en la configuración. No se sabe si existen en la Oracle: se puede averiguar con una consulta de solo lectura a `ALL_TABLES`, si se permite; si no, las declara el área en el catálogo.

## Piloto Pymes
1. Catálogo y mapa de conceptos solo con Pymes (69 conceptos de Q5).
2. Extracción sin `IN` escrito a mano.
3. El Silver toma productos y conceptos de las tablas.
4. Criterio de éxito, igual al RRC: prima 56.404.532,99, comisión de recaudo 11.280.902,12, IVA de recaudo 2.143.371,37.
5. Probar los controles quitando un concepto del mapa.

Si sale bien, se migran los demás productos y se eliminan las listas del código. Debe ir junto con su configuración (`cnf-mallas`, `cfg-datalake-niif-config-s3`, configuradora). Ver [[modularizacion-extraccion]] y [[preferencias-usuario]].

## Tabla producto-concepto de Jorge Rodríguez (vista el 2026-12-15)
- Excel `producto_concepto_ramo_v2 (003).xlsx` (captura del usuario; archivo no está en el workspace). Columnas: `PRODUCT_NAME`, `CONCEPT_NAME`, `TECNICO` y `NOMBRE TECNICO` (ramo técnico), `CONTABLE` y `NOMBRE CONTABLE` (ramo contable), `TIPO_CONCEPTO` (`IvaPrima`, `CostoRecaudo`…), `TIPO_MOVIMIENTO` (Débito/Crédito) y `ACCION` (`SUMA`/`RESTA`). Ejemplos: Pymes `IvaPrimaEEyE` → ramo 3, Débito, SUMA; `IvaPrimaEEyEDev` → Crédito, RESTA.
- **Es la pieza 3 de esta propuesta (mapa de conceptos), hecha por el negocio**, y usa el nombre del producto, no el ID. Pymes no se ha entregado porque falta que Jorge agregue esta tabla (dato del usuario).
- Por definir: dónde vive (tabla en Oracle `ACSELE_ALFA_BI` mantenida por Jorge, que la extracción leería como una tabla más, o JSON/DynamoDB en AWS) y quién la aprueba. Fila 16 (`IvaSustraccion`, Débito) marcada en amarillo en el Excel: sin explicación.

## Silver genérico (propuesta, 2026-12-15)
- **Decisión del usuario:** las SQL de `cnf-mallas` son configuración; editarlas a mano está bien (sin desplegar). Lo que hay que volver genérico es el **Silver**, que es código.
- Hechos (`data-datalake-emisiones-vida-glue-job`, `src/jobs/silver_generales.py`, `3d5f623` del 20 nov):
  - `PRODUCTS` (`:20`, 6 IDs) filtra en `:162` y `:167`: un producto agregado solo en las mallas llega a Bronce y el Silver lo descarta sin avisar.
  - Listas de conceptos `cost` y `categories` (`:720-783`): un concepto que no está en ninguna no suma y no avisa.
  - Signo por terminación `DEV`/`ANU`/`ANUDEV` (`:739`, `:788`): un concepto que resta sin esa terminación suma.
- Propuesta:
  1. JSON en `cfg-datalake-niif-config-s3` con `productos` y `conceptos` (`concepto`, `columna`, `accion` SUMA/RESTA), armado desde la tabla de Jorge; el Silver lo lee en lugar de las listas.
  2. Alerta o detención (lo decide negocio) si en Bronce llega un producto o concepto fuera del JSON.
  3. Prueba de igualdad: primero el JSON con las listas actuales y mismas cifras; después Pymes.
- Por validar: si las SQL de `cnf-mallas` usan `${PRODUCTOS}` (la configuradora lo reemplaza, `conf_emisiones.py:256-261` en `origin/main` `a1238a4`; las configs vistas en Git tienen listas escritas), si el Silver de Git es el desplegado, y qué trae la rama de Manuel en este archivo.

## Bloqueo de productos no habilitados (pedido de Víctor, 2026-12-17)
- Hoy no hay bloqueo: `conf_emisiones.py` (`normalize_list`, `:125`) acepta cualquier producto de `PROGRAMACION#EMISIONES.filtros.<caso>.productos` y lo pone en `${PRODUCTOS}` (`:276-285`).
- El Silver modular filtra con su propia lista (`config_silver_generales.json` → `generales.py:55,59`, join interno): un producto que no está ahí se pierde sin aviso.
- Listas distintas hoy: la programación de DEV de Generales trae `54999` y no `55139`; `config_silver_generales.json` (`feature/config-emisiones-iva`) y el `silver_generales.py` de `main` traen `55139` y no `54999`. Por confirmar con negocio.
- Propuesta: lista de productos habilitados por caso en `cnf-mallas` (o tomada de la config del Silver); la configuradora rechaza el producto que no esté, y el Silver avisa si en Bronce llega un producto fuera de su lista.
- **Diseño del usuario en la reunión con Andrés y Manuel (2026-12-17), sin aprobar:** (1) la configuradora **rechaza** la ejecución con un producto no habilitado; (2) validación técnica y Silver **no detienen**: WARN en CloudWatch (`motivo`/`efecto`) y omiten lo que no tiene reglas. Objeción de Andrés: Pymes trae tablas propias y eso es lógica (código del Silver, `generales.py`, `required(frames, ...)`), no solo configuración. Hecho: la remediación copia a Silver todas las tablas de `datasets_extraidos` (`remediate.py:63`), validadas o no.

## Decisiones de negocio pendientes
- Quién mantiene el catálogo: el área, o se arma desde ACSELE con aprobación del área.
- Quién aprueba el mapa de conceptos.
- Ver [[preguntas-abiertas]].
