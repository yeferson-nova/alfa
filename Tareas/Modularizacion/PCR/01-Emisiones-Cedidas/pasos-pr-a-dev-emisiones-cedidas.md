# De PR a DEV: flujo completo Emisiones → Primas Cedidas

Fecha: 2026-12-17. Ambiente: DEV. Qué hacer, en orden, para llevar a DEV el código modular de Emisiones, Primas Cedidas y los jobs estándar, y probar el flujo completo. El paso 0 no depende del despliegue: se puede ejecutar hoy.

```
 0. Prueba del tope por consulta (queryTimeout)        ── independiente, hoy
 1. PR a develop: configuración (cfg) y configuradora
 2. Cambios de IaC (DevOps)                             ── bloquea los pasos 4 a 7
 3. PR a develop: repos de Glue
 4. modulos.zip de cada repo en S3
 5. cnf-mallas de DEV con las configuraciones nuevas
 6. Verificación previa (solo lectura)
 7. Ejecución completa de Emisiones ──▶ 8. Ejecución completa de Primas Cedidas
 9. Verificación del flujo (rutas y contrato con datos)
10. Si DEV pasa: PR develop → quality
```

## 0. Prueba del tope por consulta (`queryTimeout`)

**Para qué:** la DBA mata las sesiones de Oracle de más de 2 horas (Víctor, reunión del 2026-12-14). El diseño de entregas parciales (`01-emisiones/diseno-entregas-parciales.md`) se apoya en que el job corte antes cada consulta con `queryTimeout`. Si el driver no la corta mientras trae filas, el diseño cambia. Por eso se prueba antes de escribir el código.

**Script:** `01-emisiones/validaciones/scripts/verificar-despliegue-emisiones-cedidas.sh`, modo `querytimeout`. Es el mismo script de los pasos 6 y 9. Sirve para DEV y QA: el primer argumento es el ambiente. En CloudShell de DEV:

```bash
bash verificar-despliegue-emisiones-cedidas.sh dev querytimeout        # tope de 60 segundos
```

- Abre una sesión interactiva de Glue con el rol, la conexión y la versión de Glue del job `niif-<ambiente>-extraccion-estandar-emisiones`, y la borra al terminar.
- Solo consulta `DUAL`: no lee tablas de Acsel-e ni escribe en S3 ni en Oracle. No muestra la clave ni la URL de la conexión.
- Dura unos 10 minutos si el tope corta. Si no corta, el script espera hasta 60 minutos y cancela.
- Guarda la salida en `verificar-despliegue-<ambiente>-querytimeout-<fecha>.txt`; llevarla a `01-emisiones/validaciones/salidas/`.

| Caso | Qué hace | Resultado esperado |
|---|---|---|
| `A_ANTES_DE_LA_PRIMERA_FILA` | Consulta que solo calcula (un conteo grande), como `INSURANCEOBJECTDCO` antes de mandar filas | `CORTA_A_TIEMPO`, error `ORA-01013`, total cerca de 60 s |
| `B_MIENTRAS_TRAE_FILAS` | Un millón de filas, una por viaje: Oracle ya está mandando filas cuando vence el tope | Es la incógnita. `CORTA_A_TIEMPO` confirma el diseño. `NO_CORTA` obliga a cambiarlo |
| `C_SPARK_ANTES_DE_LA_PRIMERA_FILA` | El caso A leído con Spark JDBC, como lo lee el job | `CORTA_A_TIEMPO`. Muestra cuántas veces reintenta Spark la tarea cortada (`intentos_de_spark`) |

Cómo leer el veredicto de cada línea que empieza con `PRUEBA|`:
- `CORTA_A_TIEMPO`: el tope cortó, con `ORA-01013`, a menos de 30 s del tope.
- `CORTA_TARDE`: cortó, pero mucho después del tope.
- `NO_CORTA`: la consulta pasó el tope y terminó sin corte.
- `INVALIDA_TERMINO_ANTES_DEL_TOPE`: la consulta fue muy rápida para probar; volver a ejecutar con un tope menor (`bash verificar-despliegue-emisiones-cedidas.sh dev querytimeout 30`).
- `ERROR_DISTINTO`: otro error; mirar la línea `DETALLE`.
- `conexion_sigue_viva`: si la conexión sirve después del corte. El diseño abre una conexión nueva por parte, así que no bloquea.
- Si `intentos_de_spark` es mayor que 1, una parte cortada se repite varias veces: el job tendrá que manejar el corte por fuera de los reintentos de Spark.

## 1. PR a develop: configuración y configuradora

Base `develop`, con la plantilla de PR del equipo. Se despliegan antes que el código, porque el código nuevo lee estas claves.

| Repo | Rama | Qué trae |
|---|---|---|
| `cfg-datalake-niif-config-s3` | `feature/pcr-cedidas-modular` | `src/primas-cedidas/`: extracción con contrato 4.0 y tope de 9 sesiones, reutilizables que leen el contrato de Emisiones, configuración del Silver de Primas Cedidas |
| `sc-datalake-niif-configuration-general` | `feature/pcr-cedidas-modular` | La configuradora de Primas Cedidas usa el ID de la ejecución de la Step Function |

La configuración de Emisiones (`feature/config-emisiones-iva`) ya está en DEV (verificación del 2026-12-16).

## 2. Cambios de IaC (DevOps)

Repo `iac-analytics-datalake-niif-operations-manager`. Nosotros no tocamos la IaC: se le pide a DevOps. Sin estos cambios, los jobs con código modular fallan al arrancar con `ModuleNotFoundError`.

| # | Cambio | Dónde |
|---|---|---|
| 1 | `--extra-py-files` con el `modulos.zip` del repo | Jobs `niif-{env}-extraccion-estandar-emisiones`, `val-tecnica-emisiones`, `silver-vida`, `silver-generales`, `silver-satelites`, `preparacion-reutilizables-emisiones`, `extraccion-estandar-primas-cedidas`, `silver-primas-cedidas`, `remediacion-estandar`, `scd` y `val-tecnica` (`stacks/analytics/glue_jobs/parameters.tf`) |
| 2 | Que `glueJobsNiffPipeline` arme y publique `modulos.zip` (hoy solo sube `src/jobs/*.py`) | Pipeline de Jenkins |
| 3 | `--RUTA_CONFIG_SILVER` en las 3 tareas `PreparacionSilver_*` | `niif-snf-emisiones.json` (detalle en `01-emisiones/pedido-devops-cierre-emisiones.md`) |
| 4 | `"idEjecucion.$": "$$.Execution.Name"` en `ConfigurarEmisiones` | `niif-snf-emisiones.json` |
| 5 | `"ejecucionId.$": "$$.Execution.Name"` en el Payload de `ConfigurarPrimasCedidas` | `niif-snf-primas-cedidas.json` |
| 6 | Dejar un solo `job_val_tecnica` (está dos veces, `:349` y `:377`) | `parameters.tf` |
| 7 | Publicar la rama de `cfg-datalake-niif-config-s3` del paso 1 | Pipeline de `cfg` |

**Ojo:** `niif-{env}-remediacion-estandar` y `niif-{env}-scd` los usan 8 Step Functions, y `niif-{env}-val-tecnica` 6. Si el código del paso 3 llega a DEV antes del cambio 1, se rompen también ARL, ARP, Auxilios Funerarios, Endosos, Rentas y RVI en DEV.

## 3. PR a develop: repos de Glue

Solo después del paso 2.

| Repo | Rama | Jobs que cambia | Ruta de publicación |
|---|---|---|---|
| `data-datalake-niif-pcr-emisiones-glue-job` | `feature/pcr-emisiones-optimizacion` | Extracción y validación técnica de Emisiones, reutilizables | `glue-resources/pcr-emisiones/` |
| `data-datalake-emisiones-vida-glue-job` | `feature/silver-emisiones-modular` | Los 3 Silver de Emisiones | `glue-resources/emisiones-vida/` |
| `data-datalake-niif-pcr-cedidas-glue-job` | `feature/pcr-cedidas-modular` | Extracción de Primas Cedidas, preparación de reutilizables | `glue-resources/pcr-cedidas/` |
| `data-datalake-niif-cedidas-glue-job` | `feature/pcr-cedidas-modular` | Silver de Primas Cedidas | `glue-resources/primas-cedidas/` |
| `data-datalake-niif-rmd-ext-estandar-glue-job` | `feature/pcr-cedidas-modular` | Remediación estándar, SCD de Gold, validación técnica estándar | `glue-resources/estandar/` |

Todos llevan el paquete común de observabilidad `niif_glue_common` idéntico: con nivel ERROR y código, acción y detalle en el cierre de los pasos fallidos, y con motivo y efecto en los avisos.

## 4. `modulos.zip` en S3

Mientras el pipeline no lo arme (paso 2, cambio 2), se sube a mano en DEV, uno por repo, desde la rama ya integrada en `develop`:

```bash
cd src
python3 - <<'PY'
import os, zipfile
with zipfile.ZipFile("../modulos.zip", "w", zipfile.ZIP_DEFLATED) as z:
    for paquete in sorted(os.listdir(".")):
        if paquete == "jobs" or not os.path.isfile(os.path.join(paquete, "__init__.py")):
            continue
        for raiz, carpetas, archivos in os.walk(paquete):
            carpetas[:] = [c for c in carpetas if c != "__pycache__"]
            for archivo in archivos:
                if archivo.endswith(".py"):
                    z.write(os.path.join(raiz, archivo))
PY
aws s3 cp ../modulos.zip s3://niif-dev-assets/glue-resources/<ruta de publicación del repo>/modulos.zip
```

La ruta final depende de lo que DevOps ponga en `--extra-py-files` (cambio 1). Un despliegue con `sync --delete` puede borrar el zip: revisarlo antes de cada ejecución.

## 5. `cnf-mallas` de DEV

La configuradora sobrescribe los JSON de S3 con lo que hay en DynamoDB `cnf-mallas`. Una clave que no esté ahí se pierde en la siguiente ejecución.

| Fila | Versión que debe quedar | Si no se carga |
|---|---|---|
| Extracción de Primas Cedidas | Contrato 4.0 (`fuente` en lugar de `conexion`) | El job falla en `cargar_configuracion` |
| `MALLA#PRIMAS_CEDIDAS` / `PREPARACION_REUTILIZABLES` | 2.0 | La configuradora vuelve a publicar la 1.0 |
| Silver de Primas Cedidas | 3.0 | La configuradora vuelve a publicar la versión anterior |

Se carga cuando llegue el repo que versiona `cnf-mallas` (esperado el 2026-12-17).

## 6. Verificación previa (solo lectura)

```bash
bash verificar-despliegue-emisiones-cedidas.sh dev            # en QA: qa (lo ejecuta DevOps)
```

Debe salir sin `FALTA`. Los `AVISO` no bloquean. Revisa, en solo lectura:

| Sección | Qué revisa |
|---|---|
| 1. Jobs de Glue | Los 11 jobs de Emisiones, Cedidas y estándar: existen, su script importa su paquete, tienen `--extra-py-files`, el zip trae el paquete y `niif_glue_common` nuevo, y las marcas de los cambios de hoy |
| 2. Step Functions | `niif-<amb>-emisiones`, `niif-<amb>-primas-cedidas` y `niif-<amb>-extraccion-primas-cedidas`: cada job, lambda, crawler y Step Function hija existe, y los JSON fijos de los argumentos existen. `idEjecucion`/`ejecucionId` en las configuradoras, `--RUTA_CONFIG_SILVER`, `--EJECUCION_ID`. Lista las mallas que usan los jobs estándar |
| 3. Config de Emisiones | Silver de los 3 casos, resumen del correo, IVA en fase 8 (S3 y `cnf-mallas`) |
| 4. Config de Cedidas | Las filas de `MALLA#PRIMAS_CEDIDAS` en `cnf-mallas`, activas, con versión 4.0, 2.0 y 3.0, y lo publicado en S3 igual a `cnf-mallas` |
| 5. Configuradora | Usa el ID que manda la Step Function en Emisiones y en Cedidas, sin `prod` |
| 6. Contrato y rutas | Reutilizables lee el `parametros_extraccion.json` de los 3 casos de Emisiones y espera `SUCCESS`; extracción y Silver de Cedidas leen donde escribe reutilizables; Bronce de la extracción = Bronce del Silver; la remediación lee la salida de la validación; el SCD lee la salida del Silver |
| 7. Métricas | `PutMetricData` con `NIIF17/*` en los roles |
| 8. Programaciones | `PROGRAMACION#EMISIONES` y `PROGRAMACION#PRIMAS_CEDIDAS` sin ID ni lote fijos |

## 7. Ejecución completa de Emisiones

- Reprogramar `PROGRAMACION#EMISIONES` (`scheduleEstado=PENDIENTE` y fecha nueva; periodo 202606, 3 casos).
- Medir: tiempo frente a la línea base de 321 min (meta 90), IVA de Generales 420.723,26, correo sin decimales y un solo `ejecucion_id` en logs y datos.
- Revisar que el Silver de Emisiones deje `estado_preparacion_silver` y `ruta_silver_preparada`: los lee la preparación de reutilizables de Cedidas.

## 8. Ejecución completa de Primas Cedidas

Step Function `niif-dev-primas-cedidas`: configuradora → reutilizables → extracción → validación técnica (`niif-dev-val-tecnica-emisiones`) → remediación estándar → Silver de Primas Cedidas → SCD → notificación → certificación. Cómo se programa en DEV: **sin validar**.

Revisar:
- Que reutilizables lea la salida de la ejecución del paso 7 (no la del 11 dic).
- Que no se repita el error de QA (`duplicate column` en el Silver).
- Que todo aviso traiga `motivo` y `efecto`, y todo error `error_codigo`, `error_accion` y `error_detalle`.
- Que el `ejecucion_id` sea el mismo de punta a punta.

## 9. Verificación del flujo (después de los pasos 7 y 8)

```bash
bash verificar-despliegue-emisiones-cedidas.sh dev flujo
```

Revisa la última ejecución de las 3 Step Functions (con el error si falló) y la de cada job. Revisa también el contrato de cada caso de Emisiones: periodo, lote e ID iguales, `estado_preparacion_silver = SUCCESS`, `ruta_silver_preparada` con datos y las tablas que lee reutilizables con datos. Después, en Cedidas: el `READY.json` de reutilizables del mismo periodo, los parámetros y el Bronce, el Silver con datos y Gold escrito por la última ejecución. `bash verificar-despliegue-emisiones-cedidas.sh dev todo` ejecuta los tres modos seguidos.

## 10. Promoción

Solo si los pasos 7 a 9 pasan: PR `develop` → `quality` en cada repo, en el mismo orden (configuración, IaC, Glue). QA y PRD los opera DevOps.
