---
tipo: contexto
estado: vigente
actualizado: 2026-12-29
---
# Datos y reglas de negocio de PCR (Emisiones, Cedidas y base para Reaseguros)

> Lo comprobado con datos en Oracle, AWS y los Excel certificados del periodo 202606: SQL aprobados, universo, de dónde sale el ramo, catálogo de grupos de reaseguro, cifras de control y trampas. Leer antes de empezar Reaseguros (malla 3) o de tocar cifras de Cedidas.

## SQL aprobados (usuario, 2026-12-28)
- Son la referencia de la lógica: `M1_EMISIONES.sql`, `M2_PRIMAS_CEDIDAS.sql`, `M3_REASEGUROS.sql` y `M4_PRIMAS_PCR.sql`, versión 2026-11-09, en `Docs\05-arquitectura\Reuniones\Extraccion\`. Solo lectura. Una regla se busca primero ahí; no se inventa ni se pregunta otra vez.
- Las cifras certificadas y los SQL ya fueron entregados. Todo cambio de lógica que se aparte de ellos se presenta como decisión del usuario, con evidencia.
- **Orden de trabajo (usuario, 2026-12-28):** primero se cierran en Oracle todas las validaciones; después se toca código. Nada se asume.

## Universo
- `MES`: operaciones con `CONTEXTOPERATION.TIME_STAMP` en el mes y `STATUS = 2`. `VIGENTE`: de meses anteriores, pago no mensual y unidad de riesgo que termina después del corte (`M1_EMISIONES.sql:84-107`).
- El certificado de Cedidas solo trae `MES` (`M2`, validación 2). La extracción de Emisiones trae `VIGENTE` desde el 2026-12-19.

## Tres ramos distintos (no confundirlos)
| Ramo | De dónde sale | Quién lo usa |
|---|---|---|
| Técnico | `PREPRODUCT.RAMOVALUE` | `V_PRIMAS_CEDIDAS` (`DDL_ACSELE_ALFA.sql:10409`) |
| Contable de la cobertura | `COBERTURA.COBRAMOCONTABLEVALUE` por operación (`pc_8`) | M2 y Silver de Cedidas; M3 solo si la operación tiene uno solo (paso 17) |
| Del grupo de reaseguro | `REINSURANCEOPERATIONGROUPINFO.GROUPID` → `RI_REINSURANCEGROUP.REKIND_ID` → `STRI_REINSURANCEKIND` | M3, paso 3C (`:498-530`) y llave del BRUTO (paso 5) |

- `pc_8` da varios ramos por operación y M2 los cruza solo por operación: **la prima se repite completa en cada ramo**. Está en el M2 aprobado; el usuario aprobó corregirlo en Cedidas con el ramo por grupo ([[cifras-cedidas-202606]]).
- **Regla por grupo probada en Oracle (junio 202606):** da el certificado por ramo, al centavo, en Protección Financiera, Proteccion Vida, Proteccion Salud, SalvaFactura y Mascotas. En MI HOGAR SEGURO y Vida y Accidentes Personales cuadra el total, pero el certificado muestra el ramo técnico (25 y 18) y el grupo da 05/10/12/13 y 18/40. INCENDIO y VIDA DEUDORES comprobados el 25, 26 y 28-jun: VIDA DEUDORES va al 22; INCENDIO se reparte en 13 Terremoto (contrato 383822) y 05 Incendio (383843), y el certificado lo muestra todo en 05.
- Pymes: cuadra el total, no el reparto por ramo; regla desconocida.
- `V_PRIMAS_CEDIDAS` usa solo el ramo técnico. No es la fuente exacta del certificado: Protección Financiera tiene ramo técnico 24 y el certificado la reparte en 12, 18 y 24.

## Grupos de reaseguro (Oracle `ACSELE_SOPORTE`, 2026-12-28: 45 grupos, todos con ramo)
Compañía 0 = Generales, 50 = Vida. Archivo: `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\Cifras\1 1.xlsx`.

| Cía. | Ramo | Códigos de grupo |
|---|---|---|
| 0 | 01 Asistencias | 11 |
| 0 | 03 Equipo Eléctrico y Electrónico | 31, 32 (Hogar) |
| 0 | 05 Incendio | 51, 52, 53, 54 (Hogar), 55 (Costo StopLoss Cardif), 56 |
| 0 | 08 Rotura de Maquinaria | 81 |
| 0 | 10 Responsabilidad Civil | 101 (Hogar), 102 |
| 0 | 12 Sustracción | 121 (Hogar), 122, 123 |
| 0 | 13 Terremoto | 131, 132, 133 (Hogar), 134, 135 |
| 0 | 16 Lucro Cesante | 16 |
| 0 | 18 Accidentes Personales | 186 |
| 0 | 24 Desempleo | 241, 242 |
| 0 | 26 Decenal | 261 |
| 50 | 18 Accidentes Personales | 181 a 185, 187 |
| 50 | 20 Vida Grupo | 201, 202 |
| 50 | 22 Grupo Deudores | 22, 221, 222, 223, 224, 22464 |
| 50 | 30 Exequias | 301, 302 |
| 50 | 34 Salud | 341, 342 |
| 50 | 40 Vida Individual | 401, 402 |

- **No hay grupo con ramo 25 (Hogar).** Los grupos de Hogar van a 03, 05, 10, 12 y 13. El 25 es el ramo técnico del producto. Si el ramo se toma del grupo, no hace falta agregar el 25 al catálogo.

## Certificado 202606, solo junio (prima cedida por producto y ramo técnico)
| Producto | Ramo | Prima cedida |
|---|---|---:|
| INCENDIO Y TERREMOTO DEUDORES | 5 | 2.564.128.969,39 |
| Protección Financiera | 12 / 18 / 24 | 149.487.708,43 / 485.330.014,44 / 704.278.894,85 |
| MI HOGAR SEGURO | 25 | 5.261.279,01 |
| Mascotas | 10 | 1.070.945,19 |
| VIDA DEUDORES | 22 | 33.630.075.833,62 |
| Proteccion Vida | 18 / 20 / 30 | 6.956.908,31 / 401.888.536,10 / 2.656.686,58 |
| Proteccion Salud | 34 | 230.334.814,68 |
| Vida y Accidentes Personales | 18 | 5.543.597,40 |
| SalvaFactura | 18 | −6.555.256,56 |

Pymes aparte: 33.371.483,37. Total sin Pymes 38.180.458.931,44.

## Cifras de control
- Sumar cada `REINSURANCEOPERATIONDETAILID` una sola vez da el certificado de junio, salvo VIDA DEUDORES: −129.570,20 (`GRD-487C` y `GRD-487M`, 25-jun). Oracle da lo mismo que el flujo; el certificado es el distinto, motivo desconocido.
- Meses anteriores correctos: 4.242.965.488,25. Total esperado del Gold sin Pymes: 42.423.294.849,49 (48.006.105.479,05 antes del cambio; el código corregido aún no se ejecuta, ver [[cifras-cedidas-202606]]).
- Meses anteriores comprobados en Oracle con la regla `VIGENTE` de M1: INCENDIO 185.843.357,79 (05: 32.739.450,99; 13: 153.103.906,80) y MI HOGAR SEGURO 20.068.051,06 (05: 2.979.530,53; 10: 1.377.608,34; 12: 2.559.169,14; 13: 13.151.743,05). Vida (29-dic): SalvaFactura 1.063.759.086,83 (18), VIDA DEUDORES 2.971.921.691,57 (22) y Vida y Accidentes Personales 1.373.301,00 (18: 182.880,00; 40: 1.190.421,00). Junio completo (29-dic): INCENDIO 2.564.128.969,39 (igual al certificado) y VIDA DEUDORES 33.629.946.263,42. Prima cedida cerrada en Oracle, sin Pymes; comisión y retención, sin comprobar.
- PRD 202606 (ejecución del 24-dic): filas de Silver de Emisiones: PCR Vida 3.704.665, Generales 204.006 y Satélites 206.954. Gold sin contar. Cedidas sin datos en PRD. Detalle en [[inprod-pcr-prd-emisiones-cedidas-20261224]].
- RRC (`Tareas\Fixs\PcrEmisiones\RRC SIN CONTABILIDAD ALFA 202606.xlsx`): solo Seguros Alfa S.A.; es la referencia de Reaseguros para Generales. No hay RRC de Vida.

## Trampas ya encontradas
- El M2 saca una fila por propiedad (`M2:1262-1292`): prima y comisión del mismo detalle en filas distintas. Sirve porque recrea la tabla; en un Gold SCD duplica. Decisión del usuario (29-dic): una fila por detalle, con llave `REINSURANCEOPERATIONDETAILID`. Se aparta del M2 en la forma; `valor_asegurado_*` deja de repetirse por propiedad.
- La prima cedida es una propiedad del detalle (`REINSURANCEOPERATIONPROPERTY`, `PRICEDIDA` o `PRICEDIDAIND`). Dos detalles pueden tener el mismo valor: un `distinct` sin el identificador del detalle borra prima real.
- PetLover, Practiseguro y SalvaFactura desde julio de 2025 solo tienen componente `Retention`: no se ceden.
- Los arreglos hechos directo en S3 se pierden con la siguiente publicación: pasó el 2026-12-07 con Hogar e Incendio. Todo ajuste va a Git.
- En las SQL grandes, partir por producto o por día: la DBA corta sesiones de más de 2 h ([[oracle-acsele-pcr]]).

## Para Reaseguros (malla 3)
- Hereda el universo y reutiliza de M2 `pc_1`, `pc_1r`, `pc_2`, `pc_3`, `pc_6`, `pc_7d`, `pc_7p`, `pc_7r` (todos los roles), `pc_8`, `pc_9`, `pc_10`, `pc_11`, `pc_opacu` y `pc_acu`; de M1, `em_tpb` y `em_tmb`.
- Necesita `RI_REINSURANCEGROUP` y `REKIND_ID` de `STRI_REINSURANCEKIND`. Cedidas los extrae desde el commit `78b4d23` (fase `07_CATALOGOS`); el usuario de la conexión de DEV ya los lee (comprobado el 2026-12-29).
- La llave del BRUTO es operación, unidad de riesgo y ramo de reaseguro; no usa el ramo de la cobertura para repartir prima.
- Validaciones de Oracle en curso y detalle: `Tareas\Modularizacion\PCR\01-Emisiones-Cedidas\Cifras\cifras-certificadas-primas-cedidas-202606.md`.

Relacionado: [[cifras-cedidas-202606]] · [[proceso-pcr]] · [[oracle-acsele-pcr]] · [[optimizacion-pcr-cedidas]] · [[pendientes]]
