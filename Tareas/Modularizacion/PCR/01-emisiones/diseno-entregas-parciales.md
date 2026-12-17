# Entregas parciales: ninguna lectura de Oracle pasa de 1,5 horas

Fecha: 2026-12-14. **Estado: propuesta, retomada el 2026-12-17** con el DDL de `ACSELE_ALFA` de soporte y de producción (Data Guard). La forma de corte quedó elegida (sección 3.1); falta probar el tope de tiempo en DEV (sección 5).

Aplica a todo job de Glue que lea Oracle. Se diseña sobre el job de extracción de Emisiones (`data-datalake-niif-pcr-emisiones-glue-job`).

## 1. Por qué
En la reunión de arquitectura del 2026-12-14, Víctor informó una regla de las bases Oracle de Alfa:
- **Hay un script de la DBA que mata las sesiones de más de 2 horas.** Las clasifica como "parasitarias" cuando no son prioritarias, sobre todo cuando arrancan los procesos batch después de las 7 p. m.
- **Glue no se entera del corte** y queda esperando, como si la conexión siguiera viva.
- **Recomendación:** a la hora y media, guardar lo recibido, cerrar la conexión y continuar en una sesión nueva.

La sonda TCP que se agregó al job el mismo día evita el corte del firewall a los 60 minutos, pero no evita este.

**Por eso hay que traer los datos por partes:** ninguna consulta puede quedar expuesta al corte de las 2 horas. Hoy en DEV las tablas más lentas tardaron entre 46 y 49 minutos sin partir (`INSURANCEOBJECTDCO` y `THIRDPARTYMOVEMENTPOLICY`), pero la base de DEV varía de 2 a 4 veces entre días y en producción la extracción compite con los procesos batch de la noche. Una tabla que hoy cabe puede pasar de 2 horas un día de carga.

## 2. El límite técnico
**Una consulta de Oracle no se puede pausar y seguir en otra sesión.** El cursor vive dentro de la sesión: si la sesión muere, se pierde lo que faltaba por traer. Tampoco sirve paginar con `OFFSET` y `FETCH`, porque cada página repite la consulta completa.

Por eso no se guarda "a mitad de camino". **El trabajo se parte antes de empezar**, en consultas que terminan en menos de 1,5 horas, y cada una se guarda apenas termina.

**`fetchsize`** (filas por viaje) ya es un parámetro del job, pero solo actúa cuando Oracle empieza a mandar filas. Hay consultas, como `INSURANCEOBJECTDCO`, en las que Oracle pasa más de una hora leyendo y cruzando antes de mandar la primera fila. Ahí no hay nada que guardar: solo ayuda partir la consulta.

## 3. Diseño

```
 Tabla INSURANCEOBJECTDCO, periodo 202606, corte por OPERATIONPK
 ┌──────────────────────────────────────────────────────────────┐
 │ Plan de partes (configuración): columna de corte y tamaño     │
 └──────────────────────────────────────────────────────────────┘
   parte 1 (rango 1 de 4) ── sesión nueva ──▶ Oracle ──▶ S3 _partes/1 ──▶ checkpoint de la parte
   parte 2 (rango 2 de 4) ── sesión nueva ──▶ Oracle ──▶ S3 _partes/2 ──▶ checkpoint de la parte
   parte 3 (rango 3 de 4) ── sesión nueva ──▶ Oracle ── pasa el tope ──▶ el job la cancela
        └─▶ se divide en dos mitades del rango y se vuelve a pedir
   parte 4 (rango 4 de 4) ── sesión nueva ──▶ Oracle ──▶ S3 _partes/4 ──▶ checkpoint de la parte
   Todas las partes listas ──▶ se consolidan en la ruta de la tabla ──▶ checkpoint de la tabla
```

### 3.1 Plan de partes, por configuración
Cada tabla larga declara por qué columna se parte y en cuántas partes. La columna debe ser una que **Oracle pueda filtrar barato**, porque si no cada parte cuesta lo mismo que la tabla entera:

Decisión con el DDL (2026-12-17). Soporte y producción tienen las mismas particiones y los mismos índices en las tablas que leemos, así que la decisión vale para los dos.

| Forma de partir | Decisión | Por qué (DDL) |
|---|---|---|
| **Por rango de llave numérica** (`LLAVE`) | **Principal** | Es la que ya se probó con `lectura_paralela` y bajó el tiempo de cada tabla (27 a 30 nov). Cada tabla lenta tiene índice con la llave en primera posición (tabla de abajo). |
| Por fecha: `TIME_STAMP` de `CONTEXTOPERATION`, en ventanas de días (`FECHA`) | Segunda opción, **sin validar**: medir antes de usarla | `CONTEXTOPERATION` no está particionada por fecha. El filtro usa `IX_CONTEXTOPERATION_1` (`TIME_STAMP`) o `IX_TIMESTAMP_STATUS` (`TIME_STAMP`, `STATUS`), los dos globales particionados por hash: cada ventana de días se busca en sus 128 partes. Además, cada parte repite el resto del contexto (pólizas, productos, eventos), así que puede costar casi lo mismo que el mes entero. |
| Por la partición de Oracle (`PARTICION`) | **Descartada** | Las 6 tablas particionadas que leemos (`CONTEXTOPERATION`, `THIRDPARTYMOVEMENTPOLICY`, `OPENITEM`, `OPENITEMREFERENCE`, `PRERISKUNITS` y `STPS_RELATIONAGREEMENTPOLICY`) son `HASH` de su llave en 128 particiones. No tienen relación con el mes y sus nombres (por ejemplo `SYS_P25499`) los genera Oracle. |

Columna de corte por tabla lenta (llave ya medida en DEV, índices del DDL de producción):

| Tabla | Caso | Columna de corte | Índice que la sirve | Rango medido 202606 |
|---|---|---|---|---|
| `INSURANCEOBJECTDCO` | PCR Vida | `OPERATIONPK` | `FK_IOD_COR` (normal) | 1058383073 a 1062367824 |
| `THIRDPARTYMOVEMENTPOLICY` | PCR Vida | `OPERATIONPK` | `IX_THIRDPARTYMOVEMENTPOLICY_2` (global por hash) | 1058383073 a 1062367824 |
| `URVDEUDORES` | PCR Vida | `PK` | llave primaria (única) | 64597840901 a 64758387847 |
| `PREPOLICY` | Núcleo común | `PK` | `IX_PREPOL_PK` (no único) | 64595937022 a 64758441334 |
| `STPO_POLICYPARTICIPATIONDCO` | Generales | `DCOID` | `IX_PPADCO_DCO` | 47371898044 a 65268227147 |
| `STPO_POLICYPARTICIPATIONDCO` | PCR Vida | `OPERATIONPK` | `IX_PPADCO_OPK` | por medir: con el rango viejo todo caía en una parte |
| `OPENITEM` | Generales | `OPERATIONPK` | `FK_OPM_COR` (global por hash) | por medir |

Notas:
- `OAVDEUDORES` no se parte: partida no mejoró. Su arreglo es leerla liviana y cruzarla en Spark (`optimizaciones-oracle.md`, punto 3.1).
- Las tablas pequeñas con consulta cara (`PREAGREEMENT`, `STPS_AGREEMENTSTATICDAT`, `STTS_ROLE`) no se parten: cada parte repetiría el contexto completo.
- Un índice global por hash sirve para un rango de llave, pero Oracle lo recorre en sus 128 partes. Que el plan lo use así es **sin validar** hasta tener los planes reales (`optimizaciones-oracle.md`, sección 6).
- Los rangos se sacan de los datos ya extraídos y se desbalancean con el crecimiento. Se recalculan antes de cada cierre o el job los calcula (propuesta, sección 5).

### 3.2 Una sesión y un checkpoint por parte
- Cada parte es una lectura JDBC propia, con su propia sesión, dentro del tope de sesiones (`max_sesiones_oracle`).
- Cada parte escribe en una carpeta temporal de la tabla (`_partes/<n>/`). El prefijo `_` hace que Spark la ignore cuando otro proceso lee la ruta de la tabla.
- Al terminar, cada parte deja su checkpoint. Con `permitir_reanudacion`, una ejecución nueva salta las partes que ya lo tienen.
- Cuando todas las partes están listas, se consolidan en la ruta final de la tabla y se escribe el checkpoint de la tabla (`_control/_SUCCESS.json`, el de hoy). Para la validación, la remediación y los demás que leen Bronce, la salida queda igual que hoy.

**Diferencia con lo que existe:**
- `permitir_reanudacion` hoy retoma **por tabla** (`application/extract_table.py`): si la tabla no terminó, se lee entera otra vez.
- `lectura_paralela` hoy lanza todas las partes en **una sola lectura de Spark** (`partitionColumn`, `numPartitions` en `domain/read_plan.py`): si una parte falla, se repite la tabla completa y no queda nada guardado.

### 3.3 Tope de tiempo nuestro, antes que el de la DBA
- Cada consulta lleva un tope configurable, de unos 85 minutos, con la opción `queryTimeout` de Spark JDBC.
- Si una parte se pasa, **la cancela el job**: sabe que se cortó, no queda colgado y lo registra en un evento.
- La parte cortada se divide en dos (la mitad de su rango de llave) y se vuelve a pedir, hasta un mínimo configurable. Si ni la parte mínima cabe en el tope, el job falla con un error clasificado que dice cuál tabla y cuál rango.
- **Sin validar:** que el driver de Oracle respete `queryTimeout` también mientras trae filas, y no solo al ejecutar la consulta. Es lo primero que se prueba (sección 5).

### 3.4 Lo que se mantiene
- La sonda TCP (corte del firewall a los 60 minutos).
- El reintento por conexión perdida (`intentos_conexion_oracle`), ahora por parte y no por tabla.
- Las cifras: la suma de las partes debe dar las mismas filas que la lectura completa. Se compara con la ejecución de referencia antes de activarlo.

## 4. Parámetros nuevos (propuesta de nombres)

| Parámetro | Dónde | Qué hace |
|---|---|---|
| `entrega_parcial.columna_corte` | Tabla | Columna de llave por la que se parte (`OPERATIONPK`, `PK`, `DCOID`) |
| `entrega_parcial.tipo_corte` | Tabla | `LLAVE` por ahora. `FECHA` solo si la medición lo justifica. `PARTICION` no se implementa |
| `entrega_parcial.limite_inferior` y `limite_superior` | Tabla | Rango de la llave, como hoy en `lectura_paralela` |
| `entrega_parcial.partes` | Tabla | Número inicial de partes |
| `entrega_parcial.ancho_minimo` | Tabla | Hasta dónde se divide una parte que no cabe en el tope |
| `minutos_maximos_consulta_oracle` | `control_extraccion` | Tope por consulta. Debe quedar por debajo de los 120 minutos de la DBA (propuesta: 85) |

Como toda clave nueva, va en `cnf-mallas` y en la configuradora en el mismo cambio. Sin la clave, la tabla se lee como hoy.

## 5. Orden de trabajo
1. ~~**Con el DDL:** elegir la columna de corte de las tablas lentas.~~ **Hecho el 2026-12-17** (sección 3.1).
2. **Probar `queryTimeout`** en una sesión de Glue en DEV: una consulta larga con tope de 5 minutos debe cancelarse y dar un error claro, tanto antes de la primera fila como mientras trae filas.
3. **Medir una parte** (por ejemplo, un cuarto del rango de llave), y el rango de `OPERATIONPK` de `OPENITEM` y de `STPO_POLICYPARTICIPATIONDCO` de PCR Vida, con el medidor de la carpeta `validaciones\scripts\`, para dimensionar cuántas partes necesita cada tabla.
4. **Implementar en el job:** el plan de partes, el checkpoint por parte, la consolidación y el tope con división. Con pruebas.
5. **Comparar en DEV** contra la ejecución de referencia: mismas filas por tabla y ninguna consulta por encima del tope.

## 6. Preguntas abiertas para la DBA o Víctor
- ¿Las 2 horas se cuentan desde que se abre la conexión, desde que empieza la consulta o desde que la sesión queda inactiva?
- ¿Cómo se mata la sesión y qué error recibe el cliente (`ORA-00028`, `ORA-03113`)?
- ¿Aplica igual en DEV, en soporte y en el Data Guard de producción?
- ¿Cuenta la sesión completa o cada consulta? Si cuenta la sesión, cada parte debe abrir una conexión nueva (así está en el diseño).
- ¿Cuántas conexiones puede abrir y cerrar el job en una ejecución, si lee por partes?
