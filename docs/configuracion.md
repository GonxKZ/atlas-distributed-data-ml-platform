# Configuración

## Los dos perfiles

El perfil decide sobre qué corre la plataforma. Las reglas son las mismas en los dos: cambia dónde se guardan las cosas y quién las mueve.

| | Ligero (`light`) | Completo (`full`) |
|---|---|---|
| Qué es | Un proceso de Python, con ficheros y SQLite | Los servicios, en contenedores |
| Tablas | Iceberg con su catálogo en SQLite | Iceberg con un catálogo que atiende a varios a la vez |
| Mensajes | Un registro en ficheros | Kafka |
| Para qué sirve | Probar las reglas: fechas, repeticiones, etiquetas que tardan en cerrarse, compuertas, vuelta atrás | Probar caídas, red, permisos, memoria y carga |
| Estado | Funciona | Todavía no existe. Se abre, y la primera pieza que haga falta lo dice y sale con código 2 |

Que algo pase en el ligero no dice nada sobre lo que solo está en el completo: ni caídas de servicios, ni memoria, ni carga.

## Las variables

Cada módulo lee las suyas del entorno, con el nombre `ATLAS_<MÓDULO>_<AJUSTE>`. Un secreto puede ir también en un fichero de `/run/secrets`, que es donde lo dejan Docker y Kubernetes, con el nombre de la variable en minúsculas. Una variable vacía cuenta como si no estuviera, porque así llegan de Compose las que nadie ha definido.

| Variable | Valor si no se pone | Qué cambia |
|---|---|---|
| `ATLAS_RUNTIME_PROFILE` | `light` | El perfil |
| `ATLAS_RUNTIME_HOME` | `data`, en la raíz del repositorio | La carpeta con todo lo que escribe el perfil ligero |
| `ATLAS_SOURCES_COMPANY_URL` | la base que deja el simulador | Dirección de la base de datos de pedidos, como la escribe SQLAlchemy. Es un secreto, porque lleva la contraseña |
| `ATLAS_SOURCES_LARGEST_FILE_MB` | `256` | Tamaño máximo de un fichero recibido. Los que pasan no se leen |
| `ATLAS_INGESTION_REJECTED_SHARE` | `0.05` | Parte de filas malas que se admite en un envío. Por encima no entra ninguna, porque lo que ha cambiado es la fuente |
| `ATLAS_MODELS_SHADOW_HOURS` | `24` | Horas que un candidato puntúa peticiones reales, sin responderlas, antes de poder aprobarse |
| `ATLAS_MODELS_GIT_COMMIT` | el del clon | El commit que se apunta al entrenar. La imagen lo trae puesto, porque dentro no hay Git |
| `ATLAS_SERVING_REFRESH_SECONDS` | `10` | Cada cuánto mira el servicio si ha cambiado la versión que responde |

`config show` enseña el valor de todas y cuáles se han quedado como venían. Los secretos salen tapados. `config check` falla si un valor no es del tipo que toca y también si hay una variable `ATLAS_*` que nadie lee, porque un nombre mal escrito se ignoraría sin avisar.

```bash
uv run atlas config show
uv run atlas config check
```

## Las órdenes

| Orden | Qué hace |
|---|---|
| `atlas demo [--seed 7] [--days 60] [--json]` | El recorrido completo sobre la empresa inventada. Escribe en `demo`, dentro de `ATLAS_RUNTIME_HOME`, y la vez siguiente lo borra y empieza de nuevo. Si en esa carpeta hay algo que no escribió él, se niega |
| `atlas config show [--json]` | Los ajustes |
| `atlas config check` | Si hay algo mal en ellos |
| `atlas migrate` | Crea las tablas que ninguna otra orden crea, y añade a las del lago las columnas que les falten. Repetirla no cambia nada |

Cada una explica sus opciones con `--help`. Cuando algo sale mal, la orden dice el motivo en una línea y acaba con un código que lo clasifica:

| Código | Qué ha pasado |
|---|---|
| 0 | Todo bien |
| 1 | Un fallo sin clasificar |
| 2 | Falta algo o está mal configurado. Repetir no lo arregla |
| 3 | Una protección lo ha parado: una compuerta, una comprobación en rojo, un fichero que no es de fiar |
| 4 | Alguien se ha adelantado. Hay que volver a mirar y decidir |
| 5 | Otro proceso tiene el turno |
| 6 | Hay mensajes sin acuse de recibo |

## Estadísticas de uso

dbt, Dagster, MLflow y otras bibliotecas cuentan a sus autores cómo se usan si nadie les dice que no. Atlas pone las variables que lo apagan (`DO_NOT_TRACK`, `DBT_SEND_ANONYMOUS_USAGE_STATS`, `DAGSTER_DISABLE_TELEMETRY` y `MLFLOW_DISABLE_TELEMETRY`) antes de cargar ninguna, y la imagen las trae puestas. Si ya tienes alguna definida, se respeta tu valor, salvo que esté vacía.
