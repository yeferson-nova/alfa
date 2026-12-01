# Entregable: Step Function de Emisiones con el ID de ejecución

**Para:** DevOps. **Repo:** `iac-analytics-datalake-niif-operations-manager`.
**Archivo que se reemplaza:** `stacks/app-integration/step_functions/datafiles/niif-snf-emisiones.json`.

## Qué contiene esta carpeta
| Archivo | Qué es |
|---|---|
| `niif-snf-emisiones.json` | La definición completa, tal como debe quedar en el repo |
| `cambios.diff` | La diferencia exacta contra la versión actual del repo |

**Versión base:** la que tenían `develop`, `quality` y `main` al 27 nov 2026. Las tres eran iguales: 22 estados y 901 líneas, sin salto de línea al final, y el archivo nuevo respeta ese formato. **Si el archivo del repo cambió después de esa fecha, no se reemplaza:** se aplica `cambios.diff` encima.

## Qué cambia
Se agrega **un solo argumento** a las 14 tareas de Glue de la malla:

```json
"--EJECUCION_ID.$": "$$.Execution.Name"
```

| Tarea | Job |
|---|---|
| `ExtraccionConsolidada` | `niif-${env}-extraccion-estandar-emisiones` |
| `ValidacionTecnica_PCR_VIDA`, `_GENERALES`, `_SATELITES` | `niif-${env}-val-tecnica-emisiones` |
| `Remediacion_PCR_VIDA`, `_GENERALES`, `_SATELITES` | `niif-${env}-remediacion-estandar` |
| `PreparacionSilver_PCR_VIDA` | `niif-${env}-silver-vida` |
| `PreparacionSilver_GENERALES` | `niif-${env}-silver-generales` |
| `PreparacionSilver_SATELITES` | `niif-${env}-silver-satelites` |
| `GoldSCD_PCR_VIDA`, `_GENERALES`, `_SATELITES` | `niif-${env}-scd` |
| `CertificarEmisiones` | `niif-${env}-certification` |

**Nada más cambia.** Son los mismos estados, transiciones, reintentos, capturas de error, rutas y argumentos. La diferencia tiene 14 líneas nuevas, una por tarea, y una coma agregada al final de la línea anterior a cada una. Se comprobó leyendo los dos JSON.

## Por qué
- **Un solo ID por corrida.** El ID de la corrida pasa a ser el nombre de la ejecución de la Step Function, y cada job lo recibe con el mismo valor. Así una corrida se sigue de punta a punta en los logs, en el dato y en el archivo de parámetros.
- **Quién lo usa hoy:** solo el job de extracción de Emisiones, en su versión modular. Si el argumento no llega, el job genera un ID propio y la corrida queda sin enlace con la Step Function.
- **Los otros 13 jobs:** hoy no lo leen, así que no les cambia nada. Glue ya les pasa argumentos que no usan (`--TempDir`, `--job-bookmark-option`…) y los ignoran sin fallar. El argumento queda listo para cuando esos jobs lo usen.
- **El paso de la configuradora (`ConfigurarEmisiones`) no se toca.** La configuradora toma su ID del registro de programación, no del evento, así que pasárselo no tendría efecto.

## Riesgo y compatibilidad
- **Formato del nombre:** el nombre de la ejecución cumple lo que valida el job (1 a 80 caracteres; letras, números, `_` y `-`), sea el que pone la configuradora (`EMISIONES-<periodo>-<fecha UTC>`) o el que genera la consola al lanzarla a mano.
- **Orden de despliegue:** se puede desplegar antes o después del código del job. Si el job aún tiene la versión anterior, ignora el argumento.
- **Terraform:** `$$.Execution.Name` no choca con `templatefile`. El mismo archivo ya usa `$$.Execution.Id` en `ResolverNotificacion`.

## Cómo comprobarlo después de desplegar
1. **`terraform plan`** solo debe mostrar el cambio de `definition` de `niif-<amb>-emisiones`.
2. **Al correr la malla,** en la consola de Glue la corrida de `niif-<amb>-extraccion-estandar-emisiones` debe mostrar el argumento `--EJECUCION_ID` con el mismo valor que el nombre de la ejecución de la Step Function.
3. **En el log del job** (`/aws-glue/jobs/output`), el evento `EJECUCION_ID_RESUELTO` debe traer `origen: STEP_FUNCTION`. Antes salía `GENERADO_EN_EXTRACCION`.

**Para revertir:** se vuelve a la versión anterior del archivo. No toca datos ni otros recursos.

## Cambio relacionado, en otro archivo del mismo repo (necesario para que la malla arranque)
Esto no está en la Step Function: es un argumento por defecto del job, en `stacks/analytics/glue_jobs/parameters.tf`, job `job_extraccion_estandar_emisiones`, dentro de `default_arguments`.

```hcl
"--extra-py-files" = "s3://${var.project}-${terraform.workspace}-assets/glue-resources/pcr-emisiones/modulos.zip"
```

- **Por qué es necesario:** el job modular vive en un paquete de módulos (`modulos.zip`), que Jenkins publica junto al script. Sin este argumento, el job falla al arrancar con `ModuleNotFoundError`.
- **Lo que ya pasó:** en DEV la malla falló así 5 veces el 27 nov.
