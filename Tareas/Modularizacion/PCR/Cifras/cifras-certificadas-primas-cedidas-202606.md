# Primas Cedidas 202606: cifras certificadas contra el flujo

Este documento saca de los Excel las cifras certificadas de Primas Cedidas del periodo 202606. Las compara con lo que entregó el flujo nuevo y registra la investigación de la diferencia. Lo que no está comprobado con datos está marcado como **hipótesis** o **sin validar**.

## 1. Fuentes

**Si hay dudas, mandan los Excel.** Este documento copia sus cifras para tenerlas fuera de Excel, pero la fuente son los archivos originales. Cualquier cifra de aquí se valida contra ellos.

Rutas base:

| Qué | Ruta |
|---|---|
| Carpeta de los Excel certificados (y de este documento) | `C:\Users\rdpuser\Git\alfa\Tareas\Modularizacion\PCR\Cifras\` |
| Excel de Generales | `C:\Users\rdpuser\Git\alfa\Tareas\Modularizacion\PCR\Cifras\RPT_ACS_PRIMAS_CEDIDAS_AGRUPADO_POLMATRIZ_001Grles 1 1.xlsx` |
| Excel de Vida | `C:\Users\rdpuser\Git\alfa\Tareas\Modularizacion\PCR\Cifras\RPT_ACS_PRIMAS_CEDIDAS_AGRUPADO_POLMATRIZ_001Vida 1 (version 1).xlsx` |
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

El resumen se llama "Con Pymes", pero no trae la fila de Pymes. El detalle certificado sí la tiene: 150 filas, prima cedida 33.371.483,37, todas con fecha 2026-06-30. Hay que aclararlo con Julio.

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
