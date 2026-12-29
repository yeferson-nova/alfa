# Primas Cedidas 202606: cifras certificadas contra el flujo

Este documento saca de los Excel las cifras certificadas de Primas Cedidas del periodo 202606. Las compara con lo que entregó el flujo nuevo y registra la investigación de la diferencia. Lo que no está comprobado con datos está marcado como **hipótesis** o **sin validar**.

## 1. Fuentes

**Si hay dudas, mandan los Excel.** Este documento copia sus cifras para tenerlas fuera de Excel, pero la fuente son los archivos originales. Cualquier cifra de aquí se valida contra ellos.

Rutas base:

| Qué | Ruta |
|---|---|
| Carpeta de los Excel certificados (y de este documento) | `C:\Users\rdpuser\Git\alfa\Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\Cifras\` |
| Excel de Generales | `C:\Users\rdpuser\Git\alfa\Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\Cifras\RPT_ACS_PRIMAS_CEDIDAS_AGRUPADO_POLMATRIZ_001Grles 1 1.xlsx` |
| Excel de Vida | `C:\Users\rdpuser\Git\alfa\Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\Cifras\RPT_ACS_PRIMAS_CEDIDAS_AGRUPADO_POLMATRIZ_001Vida 1 (version 1).xlsx` |
| Gold de Cedidas en S3 (`{env}` = `dev`, `qa` o `prd`) | `s3://alfa-datalake-{env}-gold/niif/scd_primas_cedidas/` |
| Gold de Cedidas en Athena | `"niif-{env}-gold-catalog-db"."scd_primas_cedidas"` (filtro `periodo_negocio = '202606'` y `act_reg = 1`) |
| Silver de Cedidas en S3 | `s3://alfa-datalake-{env}-silver/niif/t_data_domain/primas_cedidas/silver_preparado_primas_cedidas/periodo_negocio=202606/lote_cargue_id=<lote>/` |
| Reutilizables de Emisiones que usa Cedidas (`em_opr`, `em_3`, `em_pub_acu`, `em_st_cob`) | `s3://alfa-datalake-{env}-silver/niif/emisiones/reutilizables/periodo_negocio=202606/` |
| SQL M2 entregado por Alfa | `C:\Users\rdpuser\Git\alfa\Docs\05-arquitectura\Reuniones\Extraccion\M2_PRIMAS_CEDIDAS.sql` |

Las rutas de S3 salen de `config_silver_primas_cedidas.json` y `config_scd_primas_cedidas.json` (repo `cfg-datalake-niif-config-s3`, carpeta `src/primas-cedidas/`).

| Archivo | Compañía | Hojas |
|---|---|---|
| `RPT_ACS_PRIMAS_CEDIDAS_AGRUPADO_POLMATRIZ_001Grles 1 1.xlsx` | Seguros Alfa S.A. (Generales) | `Hoja1` (resúmenes y comparaciones), `SOPORTE TÉCNICO DE PRIMAS CEDID` (detalle certificado, 1.156 filas) |
| `RPT_ACS_PRIMAS_CEDIDAS_AGRUPADO_POLMATRIZ_001Vida 1 (version 1).xlsx` | Seguros de Vida Alfa S.A. | `Hoja1`, `Hoja2` (comparación por contrato y por póliza matriz), `SOPORTE TÉCNICO DE PRIMAS CEDID` (detalle certificado, 522 filas) |

Todo el detalle certificado es del periodo de operación `202606` y de tipo de producción `Directa`.

Ejecuciones del flujo que se comparan, de la más reciente a la más antigua:

| Ambiente | Ejecución | Lote | Extracción |
|---|---|---|---|
| QA | `PRIMAS-CEDIDAS-202606-20261222015641` | `20261222015641` | 21-dic 20:56 a 22-dic 23:01 |
| DEV | `PRIMAS-CEDIDAS-202606-20261220034612` | `20261220034612` | 19-dic 22:46 a 20-dic 20:18; Gold cargado el 21-dic |

## 2. Cifras certificadas por producto

Valores en pesos. Salen del resumen `Negocio` de cada Excel, y cuadran con la suma del detalle certificado.

### 2.1 Generales (Seguros Alfa S.A.)

| Producto | Prima cedida | Comisión reaseguro | Depósito retenido | Interés depósito | Retención fuente |
|---|---:|---:|---:|---:|---:|
| INCENDIO Y TERREMOTO DEUDORES | 2.564.128.969,39 | 960.044.339,00 | 512.825.796,37 | 23.157.683,99 | 23.060.798,17 |
| Mascotas | 1.070.945,19 | 299.864,62 | 214.189,97 | 10.709,31 | 9.103,15 |
| MI HOGAR SEGURO | 5.261.279,01 | 2.015.095,84 | 1.052.256,88 | 52.614,26 | 45.220,42 |
| Protección Financiera | 1.339.096.617,72 | 562.898.652,72 | 0,00 | 0,00 | 0,00 |
| **Total** | **3.909.557.811,31** | **1.525.257.952,18** | **514.092.243,22** | **23.221.007,56** | **23.115.121,74** |

El resumen se llama "Con Pymes", pero no trae la fila de Pymes. El detalle certificado sí la tiene: 150 filas, prima cedida 33.371.483,37, todas con fecha 2026-06-30. Comprobado el 28-dic: la tabla dinámica de `Hoja1` (`A3:F8`) tiene Pymes desmarcado en el filtro de producto; el título no corresponde a lo que muestra. Con Pymes, el total de Generales es 3.942.929.294,68 (celda Y1159 del detalle).

### 2.2 Vida (Seguros de Vida Alfa S.A.)

| Producto | Prima cedida | Comisión reaseguro | Depósito retenido | Interés depósito | Retención fuente |
|---|---:|---:|---:|---:|---:|
| Proteccion Salud | 230.334.814,68 | 78.165.380,90 | 0,00 | 0,00 | 0,00 |
| Proteccion Vida | 411.502.130,99 | 183.008.584,19 | 0,00 | 0,00 | 0,00 |
| SalvaFactura | -6.555.256,56 | -1.310.147,96 | -1.311.051,23 | -32.776,52 | -65.457,58 |
| VIDA DEUDORES | 33.630.075.833,62 | 10.770.469.093,41 | 5.760.090.095,25 | 38.072.772,57 | 288.004.471,78 |
| Vida y Accidentes Personales | 5.543.597,40 | 3.880.518,18 | 1.108.719,48 | 33.261,62 | 55.435,88 |
| **Total** | **34.270.901.120,13** | **11.034.213.428,72** | **5.759.887.763,50** | **38.073.257,67** | **287.994.450,08** |

En el total de depósito y de retención, el Excel suma algo distinto a las filas: 5.760.090.095,25 − 1.311.051,23 + 1.108.719,48 = 5.759.887.763,50.

## 3. Lo que comparan los Excel

Cada Excel trae dos comparaciones contra lo certificado. Los nombres de columna indican de dónde sale cada una:
- **Bloque "Extraccion".** Columnas `producto`, `suma_prima_cedida`. En Generales cuadra al centavo y en Vida casi.
- **Bloque "extraccion" / "diferencia".** Columnas `nom_producto`, `prima_cedida`, `valor_deposito_interes`. Son los nombres del Silver y del Gold de Cedidas (`config_silver_primas_cedidas.json`, `config_scd_primas_cedidas.json`). Aquí está la diferencia que reporta Julio.

Pendiente confirmar con Julio: que el primer bloque sea la ejecución anterior y el segundo, la de DEV o QA.

### 3.1 Primer bloque: cuadra salvo el 1 de junio

| Compañía | Producto | Diferencia en prima | Explicación (según el detalle certificado) |
|---|---|---:|---|
| Generales | todos | 0,00 | — |
| Vida | VIDA DEUDORES | 129.570,20 | Contrato 383884 (`Hoja2`) |
| Vida | Vida y Accidentes Personales | 116.243,40 | Son exactamente las 2 filas certificadas con fecha 2026-06-01 (36.780 + 79.463,40) |

A esa ejecución le faltaron las operaciones del 1 de junio, es decir, el primer día de la ventana. Para VIDA DEUDORES está **sin validar** que los 129.570,20 sean también del 1 de junio: el detalle certificado no tiene filas de VIDA DEUDORES con esa fecha, así que puede ser otra causa.

### 3.2 Segundo bloque (flujo nuevo): la diferencia de Julio

Prima cedida, en pesos:

| Compañía | Producto | Certificado | Flujo | Flujo − certificado |
|---|---|---:|---:|---:|
| Generales | INCENDIO Y TERREMOTO DEUDORES | 2.564.128.969,39 | 5.402.073.958,81 | 2.837.944.989,42 |
| Generales | Mascotas | 1.070.945,19 | 1.070.945,19 | 0,00 |
| Generales | MI HOGAR SEGURO | 5.261.279,01 | (no aparece) | −5.261.279,01 |
| Generales | Protección Financiera | 1.339.096.617,72 | 3.472.109.548,21 | 2.133.012.930,49 |
| Vida | Proteccion Salud | 230.334.814,68 | 230.334.814,68 | 0,00 |
| Vida | Proteccion Vida | 411.502.130,99 | 1.234.506.392,97 | 823.004.261,98 |
| Vida | SalvaFactura | -6.555.256,56 | 1.057.224.965,80 | 1.063.780.222,36 |
| Vida | VIDA DEUDORES | 33.630.075.833,62 | 36.601.867.954,99 | 2.971.792.121,37 |
| Vida | Vida y Accidentes Personales | 5.543.597,40 | 6.916.898,40 | 1.373.301,00 |

En VIDA DEUDORES y en Vida y Accidentes Personales, la hoja `diferencia` del Excel resta el primer bloque y no lo certificado. Por eso ahí dice 2.971.921.691,57 y 1.489.544,40. Aquí todo se resta contra lo certificado.

Hechos que se leen en la tabla:
- **Siempre sobra, nunca falta,** salvo MI HOGAR SEGURO, que no aparece. Todas las demás diferencias son positivas.
- **Proteccion Vida es exactamente el triple:** 3 × 411.502.130,99 = 1.234.506.392,97.
- **Los productos sin diferencia** (Mascotas y Proteccion Salud) tienen todas sus filas certificadas en una o dos fechas, y su prima no se repite en meses anteriores. Esto es **sin validar**.
- **En VIDA DEUDORES, lo que sobra tiene proporciones fijas.** Respecto de la prima que sobra, la comisión y el depósito son el 20 %, el interés el 0,5 % y la retención el 1 %. Son filas completas de contratos con esas tasas, no un error de redondeo.

## 4. Investigación

### 4.1 Cómo arma el flujo el universo de Cedidas

1. **El Silver de Cedidas parte de las operaciones de Emisiones.** Cruza `em_opr` con `em_3`. `em_opr` es la unión de las operaciones de los tres Silver de Emisiones: PCR Vida, Generales y Satélites.
   - Lo arma `data-datalake-niif-pcr-cedidas-glue-job`, en `src/reusables_preparation/application/prepare_reusables.py:69-70` y `src/reusables_preparation/domain/contract.py:102-105`.
   - Lo usa `data-datalake-niif-cedidas-glue-job`, en `src/ceded_silver/transformations.py:66-68`.
2. **Cada fila lleva un universo.** Es `VIGENTE` si la operación de Emisiones es anterior al inicio del periodo, y `MES` en los demás casos (`src/ceded_silver/transformations.py:88-89`). La columna `universo` llega hasta el Gold (`config_scd_primas_cedidas.json`, columna `UNIVERSO`).
3. **El M2 entregado por Alfa incluye las dos cosas a propósito.** Lo dice en `Docs\05-arquitectura\Reuniones\Extraccion\M2_PRIMAS_CEDIDAS.sql`:
   - líneas 20-23: "EMISIONES ya trae las operaciones del periodo (MES) y las pólizas no mensuales vigentes al corte (VIGENTE)";
   - líneas 1405-1406: "El SP solo toma operaciones del periodo: comparar contra universo = MES; lo VIGENTE es adicional".
4. **La consulta de certificación del Gold no filtra por universo.** Suma `scd_primas_cedidas` con `periodo_negocio` y `act_reg = 1` (`primas_cedidas.json`, `queries/summary`).
5. **Desde el 19-dic, Emisiones trae las pólizas vigentes.** El commit `17c10ac` ("Emisiones: pólizas vigentes y Silver alineado con M1"), junto con `1769ea5` y `160209c`, agregó el universo de vigentes a la extracción y a los Silver de Emisiones (`src/emissions_extraction/domain/current_universe.py`). Desde ese día, `em_opr` trae también las operaciones de pólizas vigentes. Las dos ejecuciones de la sección 1 son posteriores.

### 4.2 Hipótesis (sin validar con datos)

La diferencia es el universo `VIGENTE`. El certificado (el SP) solo toma las operaciones del periodo, que en el flujo son `universo = MES`. Desde el 19-dic, el flujo publica y certifica `MES + VIGENTE`, y la consulta de certificación no las separa. Por eso la ejecución anterior cuadraba y las de DEV y QA no, aunque DEV y QA cuadran entre sí.

La apoyan tres cosas:
- la diferencia siempre suma;
- Proteccion Vida es el triple exacto, lo que cuadra con una prima mensual igual en abril, mayo y junio;
- M2 dice explícitamente que se compare con `MES`.

No explica dos cosas, que se investigan aparte:
- **MI HOGAR SEGURO no aparece en el flujo.** Tiene 204 filas certificadas, todas del 2026-06-16.
- **El 1 de junio del primer bloque** (sección 3.1).

### 4.3 Cómo se confirma

Con una consulta de solo lectura en Athena sobre el Gold de DEV (`niif-dev-gold-catalog-db.scd_primas_cedidas`, `periodo_negocio = '202606'`, `act_reg = 1`), agrupando por compañía, producto y universo:
- **Hipótesis confirmada** si `MES` da las cifras de la sección 2 por producto y `VIGENTE` da las diferencias de la sección 3.2.
- **Hipótesis descartada** si no, y se sigue por otro lado.

La misma consulta muestra:
- si las operaciones del 1 de junio están en `MES`;
- si en `MES` hay periodos de operación distintos de `202606`;
- si MI HOGAR SEGURO está en el Gold con otro nombre o no está.

## 5. Resultados

### 5.1 Primera consulta en el Gold de DEV (23-dic)

Datos: lote `20261220034612`, 75.130.217 filas. Las fechas de operación van del 2021-08-18 al 2026-06-30.

1. **Por producto, el Gold da exactamente el bloque "extraccion" del Excel.** Eso confirma que ese bloque sale del flujo nuevo.
2. **El 100 % de las filas tiene `universo = VIGENTE`.** No hay ninguna `MES`, ni siquiera entre las operaciones de junio de 2026. Por eso las consultas 3 y 4 salieron vacías.
3. **Por qué todo queda como `VIGENTE`:**
   - El Silver marca `VIGENTE` cuando la operación de Emisiones es anterior a `--FECHA_INICIO` (`data-datalake-niif-cedidas-glue-job`, `src/ceded_silver/transformations.py:74` y `:88-89`).
   - La Step Function le pasa a ese argumento el `fechaInicio` de la configuradora (`niif-snf-primas-cedidas.json:306`).
   - La configuradora pone ahí la **hora en que arranca la ejecución**, no el primer día del periodo (`sc-datalake-niif-configuration-general`, `src/niif_configuration/domain/ceded.py:56` y `:73`, con `started_at = clock.now()` en `src/niif_configuration/application/ceded_configurator.py:27`). Esa hora es el 20-dic de 2026, así que toda operación de junio queda antes y se marca `VIGENTE`.
   - El Silver original de Cedidas hace lo mismo (`tests/fixtures/referencia/silver_primas_cedidas_referencia.py:47` y `:51`), así que el defecto ya estaba antes de la modularización.
   - Este error solo cambia la etiqueta. Los montos no cambian por eso.
4. **El Gold trae operaciones de reaseguro de periodos anteriores** (`pr_operacion` de 202108 a 202605): suman 4.383.473.226,57 de prima.
5. **Aun contando solo `pr_operacion = 202606`, sobra plata.**
   - El flujo da 43.622.632.252,48 y lo certificado suma 38.180.458.931,44 (Generales sin Pymes + Vida): una diferencia de **5.442.173.321,04**.
   - Con Pymes (33.371.483,37), la diferencia es 5.408.801.837,67.
6. **MI HOGAR SEGURO y Pymes no están en el Gold** con ningún nombre que contenga HOGAR o PYME.

Resumen de la prima del flujo:

| Corte | Prima cedida |
|---|---:|
| Total del Gold | 48.006.105.479,05 |
| Operaciones de reaseguro de periodos anteriores (`pr_operacion` < 202606) | 4.383.473.226,57 |
| Operaciones de reaseguro de junio (`pr_operacion` = 202606) | 43.622.632.252,48 |
| Certificado (Generales sin Pymes + Vida) | 38.180.458.931,44 |
| Sobrante de junio contra lo certificado | 5.442.173.321,04 |

**Hipótesis nueva (sin validar).** La diferencia sigue siendo el universo de pólizas vigentes que Emisiones agrega desde el 19-dic, pero no se puede separar con la columna `universo`, porque la fecha de corte está mal. Lo que sobra son de dos tipos:
- operaciones de reaseguro viejas de esas pólizas;
- operaciones de junio de pólizas que el SP no toma.

La próxima consulta separa `pr_operacion` por producto y compara, fila por fila, los productos con pocas filas certificadas (Proteccion Vida y Protección Financiera).

### 5.2 Segunda consulta: junio contra periodos anteriores (23-dic)

Prima cedida por producto, separando las operaciones de reaseguro de junio (`pr_operacion = 202606`) de las de periodos anteriores:

| Producto | Certificado | Flujo, junio | Flujo, periodos anteriores | Junio − certificado |
|---|---:|---:|---:|---:|
| INCENDIO Y TERREMOTO DEUDORES | 2.564.128.969,39 | 5.055.675.947,17 | 346.398.011,64 | 2.491.546.977,78 |
| Mascotas | 1.070.945,19 | 1.070.945,19 | — | 0,00 |
| Protección Financiera | 1.339.096.617,72 | 3.472.109.548,21 | — | 2.133.012.930,49 |
| Proteccion Salud | 230.334.814,68 | 230.334.814,68 | — | 0,00 |
| Proteccion Vida | 411.502.130,99 | 1.234.506.392,97 | — | 823.004.261,98 |
| SalvaFactura | -6.555.256,56 | -6.555.256,56 | 1.063.780.222,36 | 0,00 |
| VIDA DEUDORES | 33.630.075.833,62 | 33.629.946.263,42 | 2.971.921.691,57 | -129.570,20 |
| Vida y Accidentes Personales | 5.543.597,40 | 5.543.597,40 | 1.373.301,00 | 0,00 |

Hechos:
1. **Hay dos causas distintas.**
   - **Causa A, operaciones de periodos anteriores.** Explica toda la diferencia de SalvaFactura, VIDA DEUDORES y Vida y Accidentes Personales, y 346.398.011,64 de INCENDIO. Con solo junio, esos productos cuadran con lo certificado, salvo los −129.570,20 de VIDA DEUDORES.
   - **Causa B, filas multiplicadas dentro de junio.** Afecta a Proteccion Vida, a Protección Financiera y, por la diferencia que queda, a INCENDIO (**sin validar** en este último).
2. **El 1 de junio ya entra.** Vida y Accidentes Personales trae las filas del 2026-06-01 (116.243,40). El problema de la sección 3.1 era de la ejecución anterior.
3. **Los −129.570,20 de VIDA DEUDORES son del 2026-06-25.** El flujo da 1.276.705.432,97 y el certificado 1.276.835.003,17. Esa fecha tiene 23 filas certificadas del contrato 383884. Falta ubicar la póliza matriz.
4. **La causa B es una multiplicación exacta por póliza matriz.** Con cada póliza matriz, contrato y fecha, el flujo da exactamente un múltiplo de la fila certificada:

| Producto | Póliza matriz | Contratos | Factor | Filas del Gold por operación |
|---|---|---|---:|---:|
| Proteccion Vida | BSVida-7106 | 383902, 383906, 383910 | ×3 | 6 |
| Protección Financiera | BSFinanciera-7066 | 383903, 383907, 383909 | ×3 | 6 |
| Protección Financiera | BSFinanciera-7112 | 383903, 383909 | ×2 | 4 |
| Protección Financiera | BSFinanciera-7120 | 383903, 383909 | ×2 | 4 |
| Protección Financiera | BSFinanciera-7121 | 383903, 383909 | ×2 | 4 |

   Ejemplo: `BSVida-7106` / 383910 / 2026-06-30 da 1.446.884.942,46 en el flujo y 482.294.980,82 certificado, exactamente ×3. Lo mismo pasa con las 24 combinaciones, positivas y negativas.

   La multiplicación pasa al cruzar con algún dato que, para esas pólizas, tiene 2 o 3 valores por operación. Por el código del Silver (`src/ceded_silver/transformations.py`), los candidatos son:
   - las versiones del acuerdo (`pc_10` y su cruce por `initialdate` en `pc_12`);
   - las unidades de riesgo (`pc_1r` y `pc_4`);
   - el ramo contable (`pc_8`);
   - los datos estáticos del acuerdo (`pc_acu`).

   La tercera consulta (sección 5.3) dice cuál es.
5. **La ejecución anterior no tenía la causa B:** el primer bloque del Excel cuadra en Proteccion Vida y en Protección Financiera. Así que algo que cambió en los datos de entrada la introdujo. Lo más probable es lo que Emisiones entrega desde el 19-dic (**sin validar**).

### 5.3 Tercera consulta: qué columna multiplica (23-dic)

Se contaron, operación por operación, los valores distintos de 20 columnas, en Proteccion Vida y Protección Financiera de junio. **La única columna con más de un valor por operación es `cod_ramo_contable`.** Las demás dan 1, y `cod_linea_credito` da 0 porque viene vacía.

| Póliza matriz | Operaciones | Ramos contables en el flujo | Cada ramo repite la prima completa | Ramo certificado por contrato |
|---|---:|---|---:|---|
| BSFinanciera-7066 | 125 | 12, 18, 24 | 793.916.312,77 | 383903 → 18 Accidentes Personales; 383907 → 24 Desempleo; 383909 → 12 Sustracción |
| BSFinanciera-7112 | 116 | 12, 18 | 373.117.193,45 | 383903 → 18; 383909 → 12 |
| BSFinanciera-7120 | 42 | 12, 18 | 158.798.935,36 | 383903 → 18; 383909 → 12 |
| BSFinanciera-7121 | 16 | 12, 18 | 13.264.176,14 | 383903 → 18; 383909 → 12 |
| BSVida-7106 | 88 | 18, 20, 30 | 411.502.130,99 | 383902 → 18 Accidentes Personales; 383910 → 20 Vida Grupo; 383906 → 30 Exequias |

Con un solo ramo, la prima de `BSVida-7106` es 411.502.130,99, exactamente lo certificado de Proteccion Vida. Lo mismo pasa en Protección Financiera: 793.916.312,77 + 373.117.193,45 + 158.798.935,36 + 13.264.176,14 = 1.339.096.617,72, que es lo certificado.

**Causa B confirmada.**
- El certificado asigna **un ramo por contrato** (columna `COD_RAMO_TEC` del soporte).
- El flujo asigna **todos los ramos de las coberturas de la operación** y los cruza con cada contrato. Por eso cada contrato sale una vez por ramo:
  - `pc_8` saca los ramos de la operación (`coveragedco` → `cobertura` → `stri_reinsurancekind`, o `em_st_cob` para Satélite);
  - `pc_12` cruza solo por operación (`src/ceded_silver/transformations.py:235-260` y `:318`).
- Es la traducción literal del paso 8 de M2: `M2_PRIMAS_CEDIDAS.sql:758-803` arma `pc_8` por operación, y `:1024-1025` cruza `e1.operacion = e5.operationpk`. **El M2 entregado también multiplica.**
- Con lo que se extrae hoy no hay ningún dato que una el contrato o el componente de reaseguro con su cobertura o ramo:
  - de `RI_REINSURANCECONTRACT` solo se lee `RCID` y `DESCRIPTION`;
  - de `REINSURANCEOPERATIONCOMPONENT`, sin columna de cobertura (`config_extraccion_primas_cedidas.json`, `fuentes`).

  Para corregirlo hace falta saber cómo lo hace el SP certificado (`sp_prima_cedida_alfa`): de qué tabla y columna saca el ramo de cada contrato.

**Sin validar:**
- **Por qué el primer bloque del Excel cuadraba** en estos productos, si el M2 multiplica. Puede que ese bloque no salga del flujo (por ejemplo, una consulta en Oracle). Hay que confirmarlo con Julio.
- **Si los 2.491.546.977,78 que sobran en INCENDIO de junio son la misma causa B.** En el certificado todo INCENDIO va con ramo 5.

### 5.4 Conclusión hasta ahora

| Causa | Qué es | Productos | Comprobado | Corrección propuesta (sin aprobar) |
|---|---|---|---|---|
| A | Entran operaciones de reaseguro de periodos anteriores (`pr_operacion` < periodo) de pólizas del universo de Emisiones | SalvaFactura, VIDA DEUDORES, Vida y Accidentes Personales, parte de INCENDIO | Sí, con datos del Gold | Tomar solo las operaciones de reaseguro del periodo, como el SP. Con ese corte, los tres primeros productos cuadran |
| B | El ramo contable se asigna por operación y no por contrato, así que cada contrato se repite una vez por ramo | Proteccion Vida, Protección Financiera; INCENDIO sin validar | Sí, con datos del Gold | Asignar el ramo por contrato. Falta la regla del SP |
| C | La marca `universo` sale siempre `VIGENTE`, porque `--FECHA_INICIO` es la hora de la ejecución | Todos (solo la etiqueta) | Sí, en el código | Pasar el primer día del periodo |
| D | VIDA DEUDORES, 2026-06-25, contrato 383884: faltan 129.570,20 | VIDA DEUDORES | Sí (fecha y monto) | Ubicar la póliza matriz |
| E | MI HOGAR SEGURO (204 filas) y Pymes (150) no llegan al Gold | Generales | Sí | Revisar si están en el universo de Emisiones de DEV |

### 5.5 Consultas del 28-dic en el Gold de DEV: Incendio y Vida Deudores

Mismo lote (`20261220034612`), solo `pr_operacion = 202606`. "Sin repetir" es la prima de cada operación dividida por su número de ramos.

| Producto | Certificado | DEV sin repetir | Diferencia |
|---|---:|---:|---:|
| Proteccion Vida, Protección Financiera, Proteccion Salud, Mascotas, SalvaFactura, Vida y Accidentes Personales | — | — | 0,00 en los seis |
| VIDA DEUDORES | 33.630.075.833,62 | 33.629.946.263,42 | −129.570,20 |
| INCENDIO Y TERREMOTO DEUDORES | 2.564.128.969,39 | 2.431.835.950,15 | −132.293.019,24 |
| MI HOGAR SEGURO | 5.261.279,01 | no aparece | −5.261.279,01 |

1. **La causa B también está en INCENDIO.** Cada operación sale 2 o 3 veces, una por ramo, y eso infla 2.623.839.997,02.
2. **Causa F, nueva: el Silver borra primas legítimas de igual valor.** Compensaba en parte a la causa B.
   - `ceded_premiums` (`data-datalake-niif-cedidas-glue-job`, `src/ceded_silver/transformations.py:362-381`) no conserva `reinsuranceoperationdetailid` y aplica `distinct`. Dos detalles con el mismo valor quedan en uno. El paso 14 de M2 hace lo mismo con su `group by`.
   - De 99 combinaciones de póliza matriz, fecha y contrato, 82 coinciden con el Excel (tolerancia de 5 centavos). Las otras 17 son de los contratos 383843 y 383405 (Incendio y Aliadas Deudores).
   - En esas pólizas, la prima de las filas con un solo valor es igual a lo que falta, con diferencias de centavos. Ejemplo: `INC-25334`, 93.801.109,22.
3. **Causa D ubicada.** Son dos pólizas matriz del 2026-06-25, contrato 383884: `GRD-487C` (−132.542,80) y `GRD-487M` (+2.972,60). Que sea la causa F está **sin validar**.
4. **"Un ramo por contrato" no es la regla.** En el detalle certificado, el contrato 383822 tiene ramo 5 en INCENDIO y 25 en MI HOGAR SEGURO, y el 383842 tiene cinco ramos en Pymes.
5. **Pista para la regla del ramo (hipótesis).** En `Docs\05-arquitectura\ddl-db\DDL_ACSELE_ALFA.sql`:
   - `V_PRIMAS_CEDIDAS` (línea 10409) filtra `CONTEXTOPERATION` por rango de fechas y `STATUS = 2`, sin vigentes anteriores, y no cruza con coberturas;
   - otras vistas (por ejemplo, líneas 8906 y 10914) sacan el ramo del grupo de reaseguro: `REINSURANCEOPERATIONGROUPINFO.GROUPID` → `RI_REINSURANCEGROUP.REKIND_ID` → `STRI_REINSURANCEKIND`. `GROUPID` ya se extrae; faltan `RI_REINSURANCEGROUP` y `REKIND_ID`.

**B y F se corrigen juntas.** Con solo B, INCENDIO queda 132.293.019,24 por debajo de lo certificado. La llave del Gold (`config_scd_primas_cedidas.json`) tampoco tiene el ID del detalle y hay que revisarla. Propuesta, sin aprobar.

6. **QA da igual que DEV en junio (28-dic).** La consulta por producto y número de ramos sobre `niif-qa-gold-catalog-db.scd_primas_cedidas` da las mismas 10 filas, al centavo. Los periodos anteriores también son iguales: 4.383.473.226,57 (356.585 filas en QA). Total del Gold de QA: 48.006.105.479,05, el mismo de DEV. La causa A queda confirmada en los dos ambientes.
7. **MI HOGAR SEGURO se pierde en Cedidas, no en Emisiones.** En `scd_generales` de DEV están `HGR-001M`, `HGR-003M` y `HGR-004M` con 6.253.494,50 de prima, igual al RRC (6.253.495). Comprobado con el rastreo en DEV (28-dic, lote `20261220034612`, producto 54959): llega completo hasta `pc_6` (150 operaciones, 1.512 filas, todas con contrato) y queda en 0 filas en `pc_8`. Sus coberturas tienen ramo 25 y el catálogo `STRI_REINSURANCEKIND` del Bronce (17 ramos) no tiene el 25; el cruce es obligatorio (`transformations.py:255`) y descarta la operación. El SQL original `M2_PRIMAS_CEDIDAS.sql` (paso `pc_8`, línea 795) hace el mismo cruce.

8. **Los periodos anteriores no son un error según el propio M2.** `M2_PRIMAS_CEDIDAS.sql`, validación 2 (líneas 1405 y 1406): "El SP solo toma operaciones del periodo: comparar contra universo = MES; lo VIGENTE es adicional". La diferencia comparable es la de junio: 43.622.632.252,48 − 38.180.458.931,44 = **5.442.173.321,04**. Como `universo` sale siempre `VIGENTE` (causa C), hoy se separa con `pr_operacion = '202606'`. Falta que negocio confirme que los Excel salen del SP.
9. **Las causas B, E y F están en el M2.** El `group by` final de `primas_cedidas` tampoco incluye `reinsuranceoperationdetailid` (causa F). El encabezado dice "Misma logica del SP sp_prima_cedida_alfa", pero no da la cifra certificada.
10. **Origen de los Excel (usuario, 28-dic):** los entregan Javier y Jorge (apellido por confirmar), que también usan los SQL M1 a M4.

11. **La regla del ramo por contrato está en `M3_REASEGUROS.sql`, paso 3C (líneas 511 a 530).** Usa el grupo de reaseguro: `pc_6.groupid` → `RI_REINSURANCEGROUP.REKIND_ID` → `STRI_REINSURANCEKIND`. Cada componente tiene un grupo, así que daría un solo ramo y no repetiría la prima. Es coherente con el Excel en Protección Financiera (383903 ramo 18, 383907 ramo 24, 383909 ramo 12) y Protección Vida (383902 ramo 18, 383906 ramo 30, 383910 ramo 20). Falta probarla con datos.
12. **El ramo del Excel es el técnico (`COD_RAMO_TEC`), no el contable.** En INCENDIO es 5 y en MI HOGAR SEGURO 25 para todos los contratos; en los productos Cardif cambia por contrato.
13. **Decisión del usuario (28-dic):** no se envían preguntas a Javier, Jorge ni Julio; ya entregaron los SQL y las cifras. Se resuelve con ese material.

14. **Corte, respondido por Javier (reunión del 23-dic, `transcripcion-alineacion-entregas-pcr-20261223.txt`, líneas 103, 121 a 125, 145 a 148 y 240 a 244).** La base final lleva todo el mes de corte más los movimientos de meses anteriores con frecuencia de pago Anual y fin de cobertura posterior al corte. Los certificados solo traen el mes; lo anterior se valida contra el RRC.
15. **Los periodos anteriores tampoco cuadran en INCENDIO.** El RRC de 202606 (hoja `Data`, solo Seguros Alfa S.A., meses 202507 a 202605, todo Anual) da 185.843.357,73 y el Gold 346.398.011,64: sobran 160.554.653,91, causa sin validar. En el RRC, MI HOGAR SEGURO tiene 20.068.051,21 de meses anteriores que tampoco están en el Gold, y Pymes 69.356.419,81. No tenemos el RRC de Vida, donde están 4.037.075.214,93 de los 4.383.473.226,57.
16. **Emisiones de MI HOGAR SEGURO cuadra al centavo con el RRC, junio y meses anteriores (DEV).** Prima: `HGR-001M` 1.297.561,59, `HGR-003M` 61.501,52, `HGR-004M` 4.894.431,39 (junio, Mensual) y `HGR-001A` 22.852.940,04 (202507 a 202605, Anual). Para este producto, el universo de vigentes de Emisiones cumple la regla de Javier. A Cedidas le faltan 5.261.279,01 de junio y 20.068.051,21 de anteriores.
17. **Los periodos anteriores no traen pólizas marcadas como Mensual (DEV, 28-dic).** INCENDIO (202508 a 202602), SalvaFactura (202108 a 202605) y Vida y Accidentes Personales (202507 a 202605) son Anual. VIDA DEUDORES (2.971.921.691,57, 9.831 filas) tiene `des_frecuencia_pago` vacía. Esa columna sale de la póliza (`PREPOLICY`), pero el filtro de vigentes usa la frecuencia del acuerdo (`PREAGREEMENT`, `M1_EMISIONES.sql:103`; `reusables_preparation/transformations.py:46`), así que su acuerdo no es Mensual.
18. **INCENDIO anterior en el RRC es una sola póliza matriz, `INC-25336`:** 202508 113.124.560,77; 202511 73.457.996,64; 202602 −739.199,68. El Gold cubre el mismo rango de meses. Comprobado en DEV (28-dic): cada operación sale con 2 ramos (causa B, +173.199.005,82). Sin repetir, el Gold da 173.199.005,82 y faltan 12.644.351,91 contra el RRC (202508 −7.244.191,86; 202511 −5.422.297,90; 202602 +22.137,85); mismo patrón de la causa F, sin validar en estos meses. SalvaFactura, VIDA DEUDORES y Vida y Accidentes Personales tienen un solo ramo por operación: no se repiten.

19. **Total esperado del Gold tras corregir (sin Pymes): 42.423.445.555,31.** Certificado de junio 38.180.458.931,44 + INCENDIO anterior 185.843.357,73 + MI HOGAR SEGURO anterior 20.068.051,21 + Vida anterior 4.037.075.214,93 (este último es lo que da el Gold hoy, sin comparar). Sobran hoy 5.582.659.923,74.

20. **Vida de periodos anteriores: las operaciones cumplen la regla de Javier (DEV, 28-dic).** Cruce del Gold de Cedidas con el de Emisiones: el 100 % de las operaciones está en Emisiones y su unidad de riesgo termina después del 2026-06-30. SalvaFactura 40.366 operaciones, VIDA DEUDORES 1.517, Vida y Accidentes Personales 29; suman 4.037.075.214,93. Falta comprobar el monto contra el Bronce.
21. **La prima emitida de INCENDIO anterior en Emisiones es 204.776.073,68, igual al RRC al centavo.** La cedida del Gold (346.398.011,64) es mayor que la emitida, lo que confirma la repetición.
22. **Por revisar: 42.165 operaciones vigentes de SalvaFactura (prima emitida 10.691.238.555,00) no tienen prima cedida.** Por mes de emisión: de 202108 a 202506 no falta ninguna; las que faltan empiezan en 202507 (65) y siguen todos los meses. En junio también hay 6.503 sin cedida y aun así SalvaFactura cuadra al centavo con el certificado, así que no es una pérdida del flujo; es coherente con que las pólizas nuevas ya no se cedan desde finales de julio de 2025 (el certificado solo trae contratos hasta 2024-2025). PetLover y Practiseguro tampoco tienen cedida, y no están en el certificado de junio.

23. **Suma directa del Bronce, cada detalle de reaseguro una sola vez (DEV, lote `20261220034612`, 28-dic, `sumar-bronce-cedidas.py`).** Periodos anteriores: INCENDIO 185.843.357,79 (RRC +0,06), MI HOGAR SEGURO 20.068.051,06 (RRC −0,15), VIDA DEUDORES 2.971.921.691,57 y Vida y Accidentes Personales 1.373.301,00 (iguales al Gold), SalvaFactura 1.063.759.086,83 (el Gold tiene 21.135,53 más). MI HOGAR SEGURO de junio: 5.261.279,01, igual al certificado. Esto prueba que sumar por `reinsuranceoperationdetailid`, sin cruzar el ramo, corrige B, E y F en esos casos.
24. **Los −129.570,20 de VIDA DEUDORES (25-jun) no son la causa F.** El Bronce da 1.276.705.432,97, lo mismo que el Gold: la prima ya falta en lo extraído. Hay 28 operaciones de ese día sin prima cedida; sin validar si son la causa. En periodos anteriores, 95 de 1.517 operaciones de VIDA DEUDORES con contrato cuota parte tampoco traen prima.
25. **Operaciones sin cedida:** PetLover, Practiseguro y SalvaFactura desde julio de 2025 solo tienen componente `Retention` (4 de SalvaFactura también tienen cuota parte). No se ceden.

26. **SalvaFactura, 21.135,53: es la causa F.** Está en una sola operación, `929631371`: el Bronce suma −42.271,06 (dos veces −21.135,53) y el Silver dejó una fila de −21.135,53. Valor correcto de periodos anteriores: 1.063.759.086,83. Con eso, Vida anterior es 4.037.054.079,40 y el total esperado del Gold, sin Pymes, es 42.423.424.419,78 (reemplaza el del punto 19).
27. **VIDA DEUDORES, −129.570,20:** es la misma diferencia, al centavo, que ya traía el primer bloque del Excel (otra ejecución). El Bronce, el Gold y ese bloque coinciden; el certificado es el distinto. Sin validar el motivo.

28. **Junio desde el Bronce cuadra al centavo con el certificado (DEV, lote `20261220034612`, 28-dic, `sumar-junio-cedidas.py`).** INCENDIO 2.564.128.969,39 (4.422.328 detalles), Protección Financiera 1.339.096.617,72 (299) y Proteccion Vida 411.502.130,99 (88), los tres con diferencia 0,00. Queda probado que sumar cada `reinsuranceoperationdetailid` una sola vez, sin cruzar el ramo, corrige B, E y F. El dato extraído está completo; el fallo está en el Silver.

Falta: el motivo de los −129.570,20 de VIDA DEUDORES; y probar con datos la regla del ramo por grupo.
29. **Comparativo del Silver de DEV por fecha (28-dic, `comparar-ejecuciones-cedidas.py`).** Precisa los puntos anteriores sobre el origen de las causas B, E y F.

    | Ejecución (Bogotá) | Prima cedida total | Contra el certificado sin Pymes |
    |---|---:|---:|
    | 2026-12-02 23:45 | 43.627.777.288,09 | +5.447.318.356,65 |
    | 2026-12-03 00:54 | 43.892.363.326,57 | +5.711.904.395,13 |
    | 2026-12-04 08:43 (`VAP`) | 43.892.479.569,97 | +5.712.020.638,53 |
    | 2026-12-21 12:38 | 48.006.105.479,05 | +9.825.646.547,61 |

    - **B (prima repetida por ramo)** ya estaba el 2026-12-01, con los mismos valores por ramo; no la causó la modularización ni el cambio de entradas del 16-dic.
    - **F** estuvo corregida en DEV el 3 y 4 de diciembre: con el mismo `pc_13` (14.330.078 filas), la salida pasó de 74.795.890 a 88.297.323 filas e Incendio quedó en 2.564.128.969,39, igual al certificado. El script de DEV se reemplazó el 2026-12-07, antes de la modularización, y la versión del repositorio no trae ese arreglo.
    - **E:** Mi Hogar Seguro salía con 5.261.279,01 desde el 2026-12-02 07:53 (`AJUSTE-HOGAR-02`, `pc_8` con 95 filas más) y hoy no sale. Sin validar si el ajuste fue en el código o en los datos.
    - Cuadre exacto: 5.712.020.638,53 − 5.261.279,01 (Hogar) − 264.586.038,48 (F en Incendio y Terremoto) + 4.383.473.226,57 (meses anteriores, desde el 19-dic) = 9.825.646.547,61.
    - La diferencia de 116.243,40 en Vida y Accidentes Personales es exactamente lo que agregó la ejecución `VAP`; la validación del Excel corresponde a una ejecución anterior a ella.
30. **Origen de E y F, comprobado con las versiones del script en S3 de DEV (28-dic).** Precisa el punto 29: el ajuste de Hogar fue en el código.
    - **Hogar (2-dic 07:30, Bogotá):** agregaba a mano el ramo 25 `Hogar` a `STRI_REINSURANCEKIND` si faltaba. Su comentario decía que era una prueba y que el catálogo extraído de ACSSOP no trae el ramo 25, que sí existe en ACSDES.
    - **Incendio (3-dic 00:33):** la salida final quitaba repetidos incluyendo `reinsuranceoperationdetailid`, y así no borraba primas de igual valor.
    - **7-dic 10:23:** se publicó otra versión sin los dos ajustes (20.861 bytes, MD5 `fde8a1f2d66a5f1c776b6bd6b8541052`), idéntica a la del repositorio en `quality` el 16-dic. La primera publicación modular fue el 18-dic 10:23.
    - Ninguno de los dos ajustes corregía la prima repetida por ramo (B).
31. **Los ajustes de Hogar e Incendio no están en Git (historial de `data-datalake-niif-cedidas-glue-job`, 28-dic).** No aparecen en ninguna rama descargada de los repositorios de Glue.
    - El Silver solo tuvo dos versiones antes de la modular: `0f7a7a2` (28-nov, 20.385 bytes) y `0ec8a84` (30-nov 16:41, 20.861 bytes), esta última anterior a los ajustes.
    - `0ec8a84` entró a `develop` el 7-dic 10:22:21 (PR #3, `29f02b4`) y DEV se publicó a las 10:23:02: esa publicación pisó los ajustes hechos en S3. A `quality` pasó a las 10:23:58 (PR #4, `3daff31`).
    - El repositorio se clonó el 16-dic 15:27 y la versión modular partió de `3daff31`, lo último de `quality`. CloudTrail: el usuario `mmachado` lanzó el Silver 19 segundos después de subir el ajuste de Hogar y 10 segundos después de subir el de Incendio; indica quién lanzó el job, no prueba quién subió el archivo.
32. **VIDA DEUDORES, −129.570,20, contrastado con Oracle (`ACSELE_SOPORTE`, 28-dic).** El 2026-06-25, contrato 383884, Oracle da lo mismo que el Gold; el certificado es el distinto.

    | Póliza | Certificado | Oracle | Diferencia |
    |---|---:|---:|---:|
    | `GRD-487C` | 73.131.541,58 | 72.998.998,78 | −132.542,80 |
    | `GRD-487M` | 16.544.350,12 | 16.547.322,72 | +2.972,60 |

    - Todas las operaciones están en `STATUS` 2, son de junio y no tienen `AUDITDATE` desde el 2026-07-03 (el Excel de Vida se creó ese día).
    - `PREMIUM` del detalle da lo mismo que la prima cedida registrada, y los 19 detalles sin prima registrada valen 0: no falta prima en Oracle.
    - El motivo no se puede determinar con la base actual ni con el Excel, que solo trae el total por póliza; haría falta el detalle por operación con que se generó el certificado. Descarta la pista de las operaciones sin prima (punto 24).

33. **Ramo por grupo de reaseguro: catálogo comprobado en Oracle (28-dic, `1 1.xlsx`).** Los 45 grupos tienen ramo. Ninguno tiene el 25: los grupos de Hogar van a 03, 05, 10, 12 y 13. El 25 del certificado es el ramo técnico del producto. Falta comprobar con montos que la regla por grupo da los valores certificados por ramo (Protección Financiera y Proteccion Vida tienen tres ramos cada uno).
34. **Ajuste del total esperado (precisa el punto 26):** con los −129.570,20 de VIDA DEUDORES, el Gold corregido sin Pymes debe dar 42.423.294.849,49 (junio 38.180.329.361,24 y anteriores 4.242.965.488,25).

35. **Regla del ramo por grupo, probada con montos en Oracle (28-dic, `Libro1.xlsx`; junio, `STATUS` 2, sin INCENDIO ni VIDA DEUDORES).**
    - Igual al certificado por ramo, al centavo: Protección Financiera (12, 18 y 24), Proteccion Vida (18, 20 y 30), Proteccion Salud, SalvaFactura y Mascotas.
    - Igual en el total del producto, con otro ramo: MI HOGAR SEGURO (certificado 25; por grupo 05, 10, 12 y 13) y Vida y Accidentes Personales (certificado 18; por grupo 18 y 40). En esos dos el certificado muestra el ramo técnico del producto.
    - Pymes, fuera del alcance: el total coincide (33.371.483,37), pero el reparto por ramo no; el certificado trae además el ramo 12. La regla con que el certificado reparte Pymes no se conoce.
    - Falta INCENDIO y VIDA DEUDORES.

36. **INCENDIO y VIDA DEUDORES por grupo, tres días de junio (Oracle, 28-dic).** Cuadra al centavo por producto, día y contrato con el valor esperado del flujo.

| Producto | Día | Contrato | Ramo del grupo | Detalles | Prima cedida |
|---|---|---|---|---:|---:|
| INCENDIO | 25-jun | 383822 | 13 Terremoto | 490 | 984.184,32 |
| INCENDIO | 25-jun | 383843 | 05 Incendio | 980 | 46.662,11 |
| INCENDIO | 26-jun | 383822 | 13 Terremoto | 42.903 | 72.560.251,42 |
| INCENDIO | 26-jun | 383843 | 05 Incendio | 85.806 | 3.440.196,87 |
| INCENDIO | 28-jun | 383822 | 13 Terremoto | 46.347 | 74.792.361,77 |
| INCENDIO | 28-jun | 383843 | 05 Incendio | 92.694 | 3.546.047,38 |
| VIDA DEUDORES | 25-jun | 383884 | 22 Grupo Deudores | 340.943 | 1.276.705.432,97 |
| VIDA DEUDORES | 26-jun | 382723 | 22 Grupo Deudores | 55.675 | −83.912.170,00 |
| VIDA DEUDORES | 26-jun | 383884 | 22 Grupo Deudores | 11.502 | 95.041.680,38 |

    El certificado muestra todo INCENDIO en el ramo 05 (el del producto).

37. **Meses anteriores en Oracle, Generales (validación 5A, 28-dic; regla `VIGENTE` de M1).** Cuadra al centavo con el Bronce.

| Producto | Ramo del grupo | Operaciones | Detalles | Prima cedida |
|---|---|---:|---:|---:|
| INCENDIO | 05 Incendio | 262 | 3.668 | 32.739.450,99 |
| INCENDIO | 13 Terremoto | 262 | 1.834 | 153.103.906,80 |
| **INCENDIO** | **Total** | | | **185.843.357,79** |
| MI HOGAR SEGURO | 05 Incendio | 55 | 588 | 2.979.530,53 |
| MI HOGAR SEGURO | 10 Responsabilidad Civil | 55 | 385 | 1.377.608,34 |
| MI HOGAR SEGURO | 12 Sustracción | 37 | 200 | 2.559.169,14 |
| MI HOGAR SEGURO | 13 Terremoto | 55 | 588 | 13.151.743,05 |
| **MI HOGAR SEGURO** | **Total** | | | **20.068.051,06** |

38. **Meses anteriores en Oracle, Vida (validación 5B, 29-dic; regla `VIGENTE` de M1).** Cuadra al centavo con lo esperado. La consulta tardó 493 segundos.

| Producto | Ramo del grupo | Operaciones | Detalles | Prima cedida |
|---|---|---:|---:|---:|
| SalvaFactura | 18 Accidentes Personales | 40.362 | 42.503 | 1.063.759.086,83 |
| VIDA DEUDORES | 22 Grupo Deudores | 1.422 | 1.422 | 2.971.921.691,57 |
| Vida y Accidentes Personales | 18 Accidentes Personales | 1 | 1 | 182.880,00 |
| Vida y Accidentes Personales | 40 Vida Individual | 28 | 28 | 1.190.421,00 |
| **Vida y Accidentes Personales** | **Total** | | | **1.373.301,00** |

39. **Junio completo en Oracle, INCENDIO y VIDA DEUDORES (29-dic; `STATUS` 2, `TIME_STAMP` de junio).** Antes solo se habían consultado algunos días.

| Producto | Detalles | Oracle | Certificado | Diferencia |
|---|---:|---:|---:|---:|
| INCENDIO | 4.422.328 | 2.564.128.969,39 | 2.564.128.969,39 | 0,00 |
| VIDA DEUDORES | 3.630.110 | 33.629.946.263,42 | 33.630.075.833,62 | −129.570,20 |

    Con esto quedan cerradas en Oracle las validaciones de prima cedida, sin Pymes. Comisión y retención siguen sin comprobar.

## 6. Plan para cerrar (propuesta, sin aprobar)

El despliegue en PRD del 23 y 24 de diciembre es para que las áreas usuarias prueben los pasos. Estas funcionalidades no salen al aire con él, así que la corrección puede entrar después.

| Paso | Qué | Necesita | Quién |
|---|---|---|---|
| 1 | Confirmar el corte por periodo (causa A): ¿el SP toma solo las operaciones de reaseguro con `RO_DATE` dentro del periodo? | Respuesta de Julio | Julio |
| 2 | Conseguir la regla del ramo por contrato (causa B): de qué tabla y columna saca el SP certificado (`sp_prima_cedida_alfa`) el ramo de cada contrato | El SP o su lógica | Julio o quien entregó el M2 |
| 3 | Confirmar de dónde salió el primer bloque del Excel | Respuesta de Julio | Julio |
| 4 | Ubicar la póliza de los −129.570,20 (causa D) | Consulta en el Gold de DEV por póliza matriz | Desarrollo |
| 5 | Ver por qué MI HOGAR SEGURO y Pymes no llegan (causa E) | Revisar si están en el Silver de Generales de Emisiones y en `em_opr` en DEV | Desarrollo |
| 6 | Corregir el Silver de Cedidas: corte por periodo (A), ramo por contrato (B), inicio del periodo calculado desde `PERIODO_NEGOCIO` (C). Si B necesita una columna nueva de Oracle, se agrega a la extracción. Todo cambio va con su configuración: `config_silver_primas_cedidas.json`, `config_extraccion_primas_cedidas.json`, `cnf-mallas` y lo que publica la configuradora | Pasos 1 y 2 | Desarrollo |
| 7 | Probar en DEV sin volver a extraer: volver a ejecutar solo el Silver y el Gold sobre el lote `20261220034612` (salvo que B pida una columna nueva, en cuyo caso hay que extraer de nuevo) | Paso 6 | Desarrollo |
| 8 | Cuadrar con las mismas consultas de este documento: por producto, diferencia 0 contra la sección 2 | Paso 7 | Desarrollo y Julio |
| 9 | Ajustar el `.sh` (huellas), probar en QA y armar el paquete para PRD | Paso 8 | Desarrollo y DevOps |

## 7. Pendientes

- Confirmar con Julio qué ejecución es cada bloque del Excel y por qué falta Pymes en el resumen de Generales.
- Ejecutar la consulta de la sección 4.3 en DEV y registrar aquí el resultado.
- Si se confirma, decidir con el negocio qué se certifica:
  - solo `MES`, como el SP;
  - `MES + VIGENTE` con las dos cifras separadas.

  Cualquiera de las dos cambia la consulta de certificación (`primas_cedidas.json`) y no los jobs. Esta decisión no le toca al equipo técnico.
- Investigar MI HOGAR SEGURO.
