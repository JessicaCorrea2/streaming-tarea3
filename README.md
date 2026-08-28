# Tarea 3 — Beam avanzado

Proyecto base autocontenido para la asignatura **Streaming de datos y sus
aplicaciones**. La tarea consiste en completar un pipeline de pagos con tiempo
de evento, ventanas, estado por clave y una salida idempotente.

El repositorio es deliberadamente un esqueleto: `notebook.py` contiene la
consigna, contratos y funciones sin implementación. No incluye la solución.

## Objetivo

Producir totales confirmados por comercio y minuto:

- usando `event_time`, no el tiempo de llegada;
- tolerando hasta 120 segundos de atraso;
- descartando estados distintos de `CONFIRMED`;
- deduplicando `event_id` dentro de cada comercio;
- conservando metadatos de ventana y pane;
- materializando la salida mediante una clave idempotente.

## Ejecutar con Docker

Desde este directorio:

```bash
docker compose up --build notebook
```

Abrir <http://localhost:2718>. Docker inicia Marimo en modo editor porque la
tarea requiere completar las celdas de código. Los cambios en `notebook.py` se
guardan en el directorio local.

El editor usa `--no-token` para simplificar el trabajo en `localhost`; no debe
exponerse directamente a una red pública.

## Ejecutar con uv

```bash
uv sync --frozen
uv run marimo edit notebook.py
```

## Trabajar con tests

```bash
uv run pytest
```

Los tests se entregan deliberadamente en rojo: las funciones del notebook
lanzan `NotImplementedError`. El objetivo es implementar las celdas hasta
obtener una suite completamente verde.

Los tests cargan las funciones directamente desde `notebook.py`; no hay que
copiar la solución a otro módulo.

Para validar además estilo y estructura:

```bash
uv run ruff check notebook.py
uv run marimo check --strict notebook.py
```

Dentro del contenedor también se puede ejecutar:

```bash
docker compose exec notebook uv run pytest
```

## Entrega

Entregar un repositorio propio que incluya:

- `notebook.py` con todas las funciones implementadas;
- evidencia de ejecución del pipeline;
- todas las pruebas provistas para desorden, duplicados, atraso y reintentos
  ejecutadas y aprobadas;
- un README breve con decisiones y trade-offs;
- instrucciones reproducibles con Docker o `uv`.

No modificar `data/payments.jsonl`; puede agregarse un conjunto de datos
adicional para las pruebas.

## Decisiones de implementación

- Se utiliza `event_time` como tiempo del dominio, independientemente del orden de llegada.
- Los pagos se agrupan en ventanas fijas de 60 segundos por `merchant_id`.
- Se admiten hasta 120 segundos de atraso. Los eventos posteriores se conservan en la auditoría con `reason="too_late"`, pero no modifican los totales.
- Solo los pagos con estado `CONFIRMED` son contabilizados.
- La deduplicación utiliza la combinación de `merchant_id` y `event_id`, evitando que comercios diferentes compartan estado.
- El estado de deduplicación expira al finalizar la ventana más la lateness permitida, evitando un crecimiento indefinido.
- Los panes son acumulativos, por lo que una revisión tardía contiene el resultado actualizado de la ventana.
- La salida idempotente utiliza la clave `merchant_id|window_start`. Los reintentos ejecutan un `UPSERT` sobre la misma entidad lógica.

## Resultados del conjunto de datos

Con la configuración predeterminada se procesan 9 eventos:

| Resultado | Cantidad |
|---|---:|
| Eventos aceptados | 5 |
| Totales producidos | 4 |
| Duplicados descartados | 1 |
| Eventos demasiado tardíos | 1 |
| Estados no confirmados | 2 |

El evento fuera de orden se asigna según `event_time`. El evento `p-007`, con 169 segundos de atraso, se descarta con una tolerancia de 120 segundos, pero sería aceptado como revisión al aumentar la tolerancia a 180 segundos.

## Trade-offs

Una lateness mayor incrementaría la completitud, pero mantendría el estado durante más tiempo y podría generar más revisiones. Los panes acumulativos simplifican la interpretación del resultado actualizado, aunque requieren un sink idempotente para que los reintentos no produzcan filas duplicadas. La expiración mediante timer limita el consumo de memoria a cambio de impedir deduplicaciones posteriores al horizonte temporal establecido.

## Evidencia de validación

```text
$ uv run pytest -q
.............                                                    [100%]
13 passed in 2.05s

$ uv run ruff check notebook.py
All checks passed!

$ uv run marimo check --strict notebook.py
Sin errores.
```