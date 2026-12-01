# RVI en QA: la remediación no encuentra el lote `1795038161` (30 nov 2026)

## Qué pasó
- **Falla:** la malla Reserva Matemática RVI (`niif-qa-reserva-matematica-rvi`) falló el 30 nov a las 17:58 UTC, en el paso Remediación (`niif-qa-remediacion-estandar`):
  `general/anp_movimientos_pago: lotes requeridos ausentes en Bronze y Silver: [1795038161]`.
- **Por qué la remediación pide ese lote:** las filas del periodo de esa tabla se extrajeron el 18 nov, en el lote `1795038161`. Las corridas siguientes ya no las vuelven a traer, porque la tabla tiene segmentación por exclusión.
- **Por qué no lo encuentra:**
  - **En Bronce no está:** la carpeta se reescribió completa el 20 nov y solo quedó el lote `1795198381`.
  - **En Silver está, pero en otra ruta:** el lote quedó en la ruta anterior, `.../alfaprd_general_anp_movimientos_pago/`. Desde la versión del 27 nov, la remediación lo busca en `.../caso_uso=reserva_matematica_rvi/data/`, que no existe.
- **Problema aparte, que no causó la falla:** a las 19:41 UTC, un despliegue del repo de configuración `cfg-datalake-niif-config-s3` (103 archivos de 15 carpetas) reemplazó el `parametros_extraccion.json` de RVI por una versión de agosto. Por eso no sirve relanzar solo la remediación.

Toda la evidencia salió de consultas de solo lectura en QA. Las brechas están en `Docs\06-brechas\auditoria-extraccion-2026-11.md`, sección "Revisión del 2026-11-30".

## Cómo se destraba (lo ejecuta DevOps en QA)
1. **Revisar**, en solo lectura:
   ```
   bash scripts/copiar-lote-rvi.sh
   ```
   Tiene que salir todo en `PASS`:
   - 20 archivos;
   - 22.904.074 filas;
   - sin archivos que mezclen lotes;
   - destino vacío.
2. **Copiar:**
   ```
   bash scripts/copiar-lote-rvi.sh copiar
   ```
   - Vuelve a hacer las comprobaciones del paso 1 y, si alguna falla, no copia nada.
   - Copia los 20 archivos (1,05 GB) dentro de `alfa-datalake-qa-silver`, sin borrar nada.
   - Al final cuenta el destino y da `PASS` o `FAIL`.
3. **Relanzar la malla RVI completa**, desde la configuración y la extracción. No relanzar solo la remediación.

**Requisito:** `pyarrow`. En CloudShell se instala con `python3 -m pip install pyarrow`, sin `--user`.

**Salida:** cada corrida deja `copiar-lote-rvi-<modo>-<fecha>.txt`. Va a `salidas\` y no lleva datos de negocio: solo conteos y nombres de archivo.

**Para deshacer:** borrar `s3://alfa-datalake-qa-silver/niif/ALFAPRD/general/alfaprd_general_anp_movimientos_pago/caso_uso=reserva_matematica_rvi/data/`. El bucket tiene versionado.

## Por qué copiar desde Silver y no restaurar Bronce
- **Copia exacta:** la remediación copia de Bronce a Silver sin transformar los datos. Los archivos de la ruta anterior son la misma copia que el job habría escrito en la ruta nueva.
- **No depende de Bronce:** deja el lote donde la remediación lo busca. Si otra corrida vuelve a reescribir la carpeta de Bronce, RVI no se rompe otra vez.
- **Lo que trae el lote:** la tabla completa (22,9 millones de filas). El paso Silver de RVI se queda solo con las filas del periodo, igual que si la copia la hubiera hecho el job.

## Arreglo de fondo (pendiente de decisión)
- **Rutas iguales:** que la remediación también busque los lotes en la ruta Silver anterior, o que extracción y remediación usen la misma ruta.
- **Bronce:** no reescribir completa la carpeta de una tabla segmentada.
- **Configuración:** sacar los `parametros_extraccion.json` del repo de configuración y de su despliegue.
