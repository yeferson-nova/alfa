# Entregas parciales: ninguna lectura de Oracle pasa de 1,5 horas

Fecha: 2026-12-14. **Estado: propuesta, EN PAUSA hasta tener el DDL** de las tablas en el Data Guard de producción y en soporte.

Aplica a todo job de Glue que lea Oracle. Se diseña sobre el job de extracción de Emisiones (`data-datalake-niif-pcr-emisiones-glue-job`).

## 1. Por qué
En la reunión de arquitectura del 2026-12-14, Víctor informó una regla de las bases Oracle de Alfa:
- **Hay un script de la DBA que mata las sesiones de más de 2 horas.** Las clasifica como "parasitarias" cuando no son prioritarias, sobre todo cuando arrancan los procesos batch después de las 7 p. m.
- **Glue no se entera del corte** y queda esperando, como si la conexión siguiera viva.
- **Recomendación:** a la hora y media, guardar lo recibido, cerrar la conexión y continuar en una sesión nueva.

La sonda TCP que se agregó al job el mismo día evita el corte del firewall a los 60 minutos, pero no evita este.

## 2. El límite técnico
**Una consulta de Oracle no se puede pausar y seguir en otra sesión.** El cursor vive dentro de la sesión: si la sesión muere, se pierde lo que faltaba por traer. Tampoco sirve paginar con `OFFSET … FETCH`, porque cada página repite la consulta completa.

Por eso no se guarda "a mitad de camino". **El trabajo se parte antes de empezar**, en consultas que terminan en menos de 1,5 horas, y cada una se guarda apenas termina.

**`fetchsize`** (filas por viaje) ya es un parámetro del job, pero solo actúa cuando Oracle empieza a mandar filas. Hay consultas, como `INSURANCEOBJECTDCO`, en las que Oracle pasa más de una hora leyendo y cruzando antes de mandar la primera fila. Ahí no hay nada que guardar: solo ayuda partir la consulta.

## 3. Diseño

```
 Tabla INSURANCEOBJECTDCO, periodo 202606
 ┌──────────────────────────────────────────────────────────────┐
 │ Plan de partes (configuración): columna de corte y tamaño     │
 └──────────────────────────────────────────────────────────────┘
   parte 1 (días 1-7)   ── sesión nueva ──▶ Oracle ──▶ S3 _partes/1 ──▶ checkpoint de la parte
   parte 2 (días 8-14)  ── sesión nueva ──▶ Oracle ──▶ S3 _partes/2 ──▶ checkpoint de la parte
   parte 3 (días 15-21) ── sesión nueva ──▶ Oracle ── pasa el tope ──▶ el job la cancela
        └─▶ se divide (días 15-18 y 19-21) y se vuelve a pedir
   parte 4 (días 22-31) ── sesión nueva ──▶ Oracle ──▶ S3 _partes/4 ──▶ checkpoint de la parte
   Todas las partes listas ──▶ se consolidan en la ruta de la tabla ──▶ checkpoint de la tabla
```

### 3.1 Plan de partes, por configuración
Cada tabla larga declara por qué columna se parte y en cuántas partes. La columna debe ser una que **Oracle pueda filtrar barato**, porque si no cada parte cuesta lo mismo que la tabla entera:

| Forma de partir | Cuándo sirve | Qué falta saber |
|---|---|---|
| Por fecha: `TIME_STAMP` de `CONTEXTOPERATION`, en ventanas de días del mes | Casi todas las consultas de Emisiones cuelgan del contexto del mes, y `TIME_STAMP` tiene índice | Si `CONTEXTOPERATION` está particionada por esa columna (DDL) |
| Por la partición de Oracle | Tablas particionadas (`THIRDPARTYMOVEMENTPOLICY`, `OPENITEM`, `OPENITEMREFERENCE`, `CONTEXTOPERATION`, `PRERISKUNITS`, `STPS_RELATIONAGREEMENTPOLICY`) | La columna y el tipo de partición (DDL) |
| Por rango de llave numérica | Tablas con llave repartida de forma pareja (hoy `lectura_paralela`) | Si la llave tiene índice y cómo se reparte |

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
- La parte cortada se divide en dos (por ejemplo, la mitad de los días) y se vuelve a pedir, hasta un mínimo configurable. Si ni la parte mínima cabe en el tope, el job falla con un error clasificado que dice cuál tabla y cuál rango.
- **Sin validar:** que el driver de Oracle respete `queryTimeout` también mientras trae filas, y no solo al ejecutar la consulta. Es lo primero que se prueba (sección 5).

### 3.4 Lo que se mantiene
- La sonda TCP (corte del firewall a los 60 minutos).
- El reintento por conexión perdida (`intentos_conexion_oracle`), ahora por parte y no por tabla.
- Las cifras: la suma de las partes debe dar las mismas filas que la lectura completa. Se compara con la ejecución de referencia antes de activarlo.

## 4. Parámetros nuevos (propuesta de nombres)

| Parámetro | Dónde | Qué hace |
|---|---|---|
| `entrega_parcial.columna_corte` | Tabla | Columna por la que se parte (fecha, partición o llave) |
| `entrega_parcial.tipo_corte` | Tabla | `FECHA`, `PARTICION` o `LLAVE` |
| `entrega_parcial.partes` | Tabla | Número inicial de partes |
| `minutos_maximos_consulta_oracle` | `control_extraccion` | Tope por consulta. Debe quedar por debajo de los 120 minutos de la DBA |
| `partes_minimas_dias` (o el rango mínimo según el tipo) | Tabla | Hasta dónde se divide una parte que no cabe |

Como toda clave nueva, va en `cnf-mallas` y en la configuradora en el mismo cambio. Sin la clave, la tabla se lee como hoy.

## 5. Orden de trabajo (cuando llegue el DDL)
1. **Con el DDL:** elegir la columna de corte de las tablas lentas: `INSURANCEOBJECTDCO`, `OAVDEUDORES`, `URVDEUDORES` y `STPO_POLICYPARTICIPATIONDCO` (PCR Vida), y `THIRDPARTYMOVEMENTPOLICY` y `OPENITEM` (Generales fase 8).
2. **Probar `queryTimeout`** en una sesión de Glue en DEV: una consulta larga con tope de 5 minutos debe cancelarse y dar un error claro, tanto antes de la primera fila como mientras trae filas.
3. **Medir una parte** (por ejemplo, una semana del mes) con el medidor de la carpeta `validaciones\scripts\`, para dimensionar cuántas partes necesita cada tabla.
4. **Implementar en el job:** el plan de partes, el checkpoint por parte, la consolidación y el tope con división. Con pruebas.
5. **Comparar en DEV** contra la ejecución de referencia: mismas filas por tabla y ninguna consulta por encima del tope.

## 6. Preguntas abiertas para la DBA o Víctor
- ¿Las 2 horas se cuentan desde que se abre la conexión, desde que empieza la consulta o desde que la sesión queda inactiva?
- ¿Cómo se mata la sesión y qué error recibe el cliente (`ORA-00028`, `ORA-03113`)?
- ¿Aplica igual en DEV, en soporte y en el Data Guard de producción?
- ¿Cuántas conexiones puede abrir y cerrar el job en una ejecución, si lee por partes?
