# Contratos de datos

Un contrato dice qué trae una fuente: sus columnas, sus tipos, lo que nunca puede faltar, los límites de cada valor, su clave y cuánto se guarda. Están escritos en [ODCS 3.2.0](https://github.com/bitol-io/open-data-contract-standard/tree/v3.2.0), un formato abierto, y son la única definición de cada fuente. `atlas.ingestion` comprueba con ellos cada fila antes de guardarla.

- `batch/<fuente>.odcs.yaml`: las fuentes que se leen por tramos, que son ficheros y tablas de otra base de datos.
- `events/<tema>.odcs.yaml`: los temas de eventos. El formato de cada mensaje está en `schemas/<tema>/`, y una prueba comprueba que los dos dicen lo mismo.

Lo que Atlas lee de un contrato por lotes, además de las columnas:

| Dónde está | Qué significa |
|---|---|
| `schema[0].physicalName` | Tabla de Bronze en la que acaba |
| `synonyms` de una columna | Otros nombres con los que puede venir |
| `slaProperties`, `retention` | Días que se guardan las filas |
| `slaProperties`, `latency` | Horas que puede tardar en llegar algo nuevo |
| `customProperties`, `readingOverlapHours` | Horas que se vuelven a leer en cada pasada |
| `customProperties` de una columna, `oldestDays` | Días que puede tener una fecha cuando se lee. Las más antiguas no entran |
| `customProperties` de una columna, `notAfter` | Otra fecha de la fila a la que esta no puede adelantarse, como la de subida. Se perdonan cinco minutos, igual que a un mensaje |
| `customProperties` de una columna, `requiredByValue` | Columnas que no pueden faltar cuando esta tiene un valor. Una carga, por ejemplo, necesita su paquete y su repartidor |

`odcs-json-schema-v3.2.0.json` es el esquema oficial del estándar, sin cambios, publicado por Bitol con licencia Apache 2.0. Las pruebas validan los contratos con él sin salir a la red.
