---
tipo: tarea
estado: vigente
actualizado: 2026-12-17
---
# Reunión del lunes 2026-12-21: bloqueo de productos nuevos en Emisiones (preparación)

> Propuesta para llevar a Víctor, Andrés y Manuel: dejar Emisiones abierta a productos nuevos sin afectar las cifras. El producto nuevo entra aislado (lista de habilitados con estado `PILOTO`/`ACTIVO`), lo que falta de configuración avisa (WARN) y lo que puede inflar o perder montos detiene (ERROR). Viene de la reunión del 2026-12-17 (Andrés, Manuel, usuario). Estado: propuesta, sin código.

## Origen (reunión del 2026-12-17, 09:20)
- Víctor pidió no dejar abierto el módulo de configuración: se configuró Pymes (55139) sin que existiera la lógica, y alguien podría meter datos y creer que funciona.
- **Usuario:** lista de productos habilitados por caso; la configuradora rechaza la ejecución si llega uno que no está. Validación técnica y Silver no detienen: WARN en CloudWatch y omiten lo que no tiene reglas.
- **Manuel:** los filtros de productos ya están en `prg-programaciones`; todo se hizo a la medida de las consultas iniciales, que no traían Pymes ni las tablas del IVA. Su mayor preocupación: que Pymes pase todo y en la preparación los cruces multipliquen filas (cifras desfasadas "exponencialmente"), como advirtió Jorge.
- **Andrés:** el problema no es solo configuración; Pymes trae tablas propias y eso es lógica.

## Hechos validados en código y en DEV (2026-12-17)
| Afirmación | Resultado | Evidencia |
|---|---|---|
| Los filtros están en la programación | Sí | DEV `PROGRAMACION#EMISIONES.filtros.<caso>.productos`; las SQL de los ciclos usan `${PRODUCTOS}` (Generales 25, Satélites 22, PCR Vida 10) |
| Hay bloqueo de productos | No | `conf_emisiones.py` (`normalize_list`, `:125`) acepta cualquier valor |
| La validación técnica exige código por tabla nueva | No, es configuración | Las 53 tablas de Generales (incluido el IVA) están en `config_val_tec_generales.json` (`feature/config-emisiones-iva`) |
| Hueco en la validación técnica | Tabla extraída sin reglas pasa sin validar y sin aviso | Recorre solo su configuración (`emissions_validation/domain/configuration.py:55-57`); la remediación copia a Silver todas las tablas extraídas (`standard_remediation/application/remediate.py:63`) |
| El Silver necesita código para tablas nuevas | Sí | Tablas y cruces en código (`emissions_silver/transformations/generales.py`, `required(frames, ...)`); productos, 43 conceptos e IVA en `config_silver_generales.json` |
| Producto fuera de la lista del Silver | Se descarta sin aviso | Join interno, `generales.py:55` y `:59` |
| Riesgo de Manuel (cruces que multiplican filas) | Real en Generales y PCR Vida | `same_cardinality` y llave única de salida solo en Satélites (`satelites.py:42`, `profiles.py:102`); Generales y PCR Vida sin control |
| Listas de productos distintas | Por confirmar con negocio | Programación DEV Generales: `54999` y no `55139`; `config_silver_generales.json` y `silver_generales.py` de `main`: `55139` y no `54999` |

## Propuesta
```
Programación (filtros.productos)
  ▼
1. Configuradora: lista de habilitados por caso
  ├─ no está ──────► RECHAZA la ejecución (ERROR)
  ├─ PILOTO ───────► se procesa aparte
  └─ ACTIVO ───────► flujo normal
  ▼
2. Validación técnica: tabla sin reglas → WARN (motivo, efecto), sigue
  ▼
3. Silver
  ├─ producto o concepto sin reglas → CUARENTENA + WARN
  ├─ cada cruce: filas antes = filas después → si no, ERROR
  ├─ salida: llave única → si hay duplicados, ERROR
  └─ cuadre por producto: Bronce = Silver + cuarentena → si no, ERROR
  ▼
4. ACTIVO → Silver oficial → Gold → certificación
   PILOTO → ruta de piloto (no va a Gold ni se certifica)
```
- Regla: lo que falta de configuración avisa y sigue; lo que puede inflar o perder montos detiene.
- Pymes entra como `PILOTO`; pasa a `ACTIVO` cuando cuadre con el RRC (prima 56.404.532,99; comisión de recaudo 11.280.902,12; IVA de recaudo 2.143.371,37). Ver [[productos-genericos-emisiones]].
- Concepto con monto sin mapear: propuesta de ERROR (no certificar cifras incompletas); si se deja en WARN, la alarma debe llegar antes de la certificación.

## Orden sugerido
1. `same_cardinality` y llave única en Generales y PCR Vida (el riesgo existe hoy, sin producto nuevo).
2. Lista de habilitados en la configuradora (con su fila en `cnf-mallas` y la configuración, en el mismo cambio).
3. Cuarentena y cuadre por producto.
4. Ruta de piloto para Pymes.

## Preguntas para la reunión
- ¿Dónde vive la lista de habilitados: fila en `cnf-mallas` (`MALLA#EMISIONES` / `PRODUCTOS_HABILITADOS`) o la lista de `config_silver_<caso>.json` como única fuente?
- ¿Quién la mantiene y quién aprueba pasar un producto de `PILOTO` a `ACTIVO`?
- ¿Cuál lista de Generales es la correcta: con `54999` (programación DEV) o con `55139` (Silver)?
- Concepto sin mapear: ¿ERROR o WARN?
- ¿Qué pantalla o API es el "módulo de configuración" que escribe la programación? (sin validar)
