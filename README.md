# Atlas

[![ci](https://github.com/GonxKZ/atlas-distributed-data-ml-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/GonxKZ/atlas-distributed-data-ml-platform/actions/workflows/ci.yml)

Atlas lleva los datos desde su origen hasta la predicción de un modelo sin perderles la pista. Recibe mensajes y ficheros, comprueba que cumplen lo acordado, guarda cada versión, calcula las variables que usan los modelos y apunta de dónde salió cada resultado.

El problema de fondo es de fechas. Cada dato tiene dos: cuándo ocurrió lo que cuenta y cuándo pudo leerlo alguien. Un modelo que aprende con la primera ve cosas que el día de la predicción aún no habían llegado, y parece mejor de lo que luego es. Atlas guarda las dos, entrena solo con lo que se podía leer en cada momento y comprueba después que lo que se sirvió coincide con lo que dice la historia.

## El caso

Una empresa de reparto con doce naves lee cada paquete con un escáner. Al cargarlo en la furgoneta, pregunta si llegará tarde; si el riesgo compensa el gasto, lo saca en un vehículo aparte. Tres de cada diez lecturas se hacen sin cobertura y llegan entre media hora y nueve horas después, y ahí es donde las dos fechas se separan.

La empresa no existe. La inventa un simulador a partir de una semilla, el número que fija el azar: la misma semilla da siempre el mismo mundo. Como los datos son inventados, se conoce la probabilidad verdadera de cada retraso, y con ella se sabe hasta dónde podría llegar un modelo perfecto. Esa verdad se guarda en una carpeta aparte que el resto del código no puede nombrar.

## Probarlo

Hacen falta Linux, [uv](https://docs.astral.sh/uv/) y unos 2 GB de disco. No hacen falta contenedores ni cuentas en ningún sitio, y una vez instalado funciona sin red.

```bash
git clone https://github.com/GonxKZ/atlas-distributed-data-ml-platform.git
cd atlas-distributed-data-ml-platform
uv sync --frozen
```

```bash
uv run atlas demo --seed 7
```

La orden inventa sesenta días de la empresa y los pasa por la plataforma entera en un solo proceso, con el reloj simulado. Los 58 primeros son historia y se cargan de golpe. Los dos últimos se viven de media hora en media hora: llegan lecturas, se calculan y publican variables, y alguien pregunta por cada paquete que se carga.

El CI ejecuta estas mismas órdenes en cada cambio. En una máquina de GitHub con cuatro núcleos, el recorrido tardó 83 segundos y terminó con este resumen (commit `9547a5b`):

```text
seed 7, 60 days of 300 parcels (a reduced mode)
readings   116365 from before the platform and 38639 live messages, 34572 of them heartbeats
rejected   24: 14 EVENT_TIME_IN_FUTURE, 10 MALFORMED_PAYLOAD; 985 readings came too late for their window
windows    9486
rows       6118 for training, 1465 for validation, 2594 for test
AUC        0.5288 rate of the hub, 0.5988 rate of the courier, 0.6903 logistic, 0.7719 the truth
gates
  version 1: passed calibration, improvement, labels, safe_load, shadow, time
  version 2: passed calibration, improvement, labels, safe_load, shadow, time
  version 3: stopped by shadow, time. it has never been in the shadow; values that nobody could read yet: 10758 of 11931 in hub_activity_v1
service
  from 2026-06-03 00:00, version 1
  from 2026-06-04 00:00, version 2
  from 2026-06-04 12:00, version 1
  577 answers
parity     0 differences in 564 values
trace      the prediction a1045796-f06e-5dd7-ade4-2034d4c00908 comes from 6 messages
```

### Qué cuenta el resumen

- **`readings`, `rejected` y `windows`.** Las lecturas recibidas, las que no cumplen su contrato, con el código del motivo, y las ventanas, que cuentan los paquetes cargados y las incidencias de cada nave en una hora. Los latidos (`heartbeats`) son mensajes que cada nave manda aunque no pase nada, para distinguir una hora tranquila de una nave desconectada.
- **`rows`.** Los paquetes con los que se aprende, los que sirven para elegir y los que sirven para juzgar. Son días distintos, separados por los tres que tarda en conocerse el resultado de una entrega.
- **`AUC`.** Si se toman al azar un paquete que llegó tarde y otro que no, la probabilidad de que el modelo dé más riesgo al primero: 0,5 es echarlo a suertes y 1, acertar siempre. Van la tasa de retrasos de la nave, la del repartidor, el modelo elegido y la verdad, que es el techo.
- **`gates`.** Las compuertas, que son las comprobaciones que un modelo tiene que pasar para entrar en servicio. La versión 1 es la tasa del repartidor. La 2 es el candidato. La 3 está mal entrenada a propósito, con datos que todavía no se podían leer, y la compuerta `time` tiene que pararla.
- **`service`.** Qué versión ha respondido en cada momento. Si el candidato pasa, responde hasta mediodía; entonces una orden devuelve el servicio a la versión 1, y la predicción siguiente ya es suya. Con otra semilla puede no pasar, y el resumen dice por qué.
- **`parity`.** Cuántos valores servidos no coinciden con los que salen de la historia. Tienen que ser 0.
- **`trace`.** Una predicción y cuántos mensajes la movieron.

Es un modo reducido. Trescientos paquetes al día bastan para ver si un modelo gana a la tasa del repartidor, pero no para distinguir dos modelos parecidos, y ninguna cifra vale fuera de este mundo inventado.

## Lo que ya funciona

Todo esto corre en el perfil ligero, que es un solo proceso de Python.

| Pieza | Qué hace |
|---|---|
| Fuentes | Lee pedidos, tarifas y lecturas antiguas, y comprueba cada fila contra su contrato, escrito en [ODCS](contracts/README.md). Leer dos veces lo mismo no repite nada |
| Mensajes | Lecturas en Avro, un formato binario con esquema numerado, en un registro que se vuelve a leer desde cualquier punto. Las que llegan mal se guardan con su motivo |
| Tablas | Apache Iceberg, que guarda cada versión de una tabla y permite volver a leerla |
| Transformaciones | dbt sobre DuckDB. Si falla una comprobación, no se publica nada |
| Variables | Un único proceso las escribe donde se sirven y en la historia, así que no pueden contar cosas distintas |
| Modelos | Tres recetas (la tasa del repartidor, regresión logística y LightGBM), seis compuertas, y órdenes para aprobar, poner en servicio y volver atrás, con quién y por qué |
| Predicciones | Responden con el modelo en servicio y puntúan en la sombra con el candidato. Si algo falla, responden con la tasa de retrasos de la nave y lo dicen |
| Linaje | Cada paso apunta qué leyó y qué escribió. De una predicción se llega a los mensajes que la movieron |

## Lo que todavía no

- **El perfil completo**, con Kafka, Flink, Trino, PostgreSQL, almacén de objetos y Dagster. Se puede pedir con `ATLAS_RUNTIME_PROFILE=full`, y la primera pieza que haga falta responde que todavía no existe. Por eso no hay nada demostrado sobre caídas de servicios, red, memoria ni carga.
- **Más órdenes que `demo`, `config` y `migrate`.** Las demás piezas se llaman desde Python. El servicio de predicciones tiene su aplicación HTTP, pero ninguna orden la arranca: aún no pide clave ni limita las peticiones.
- **Cinco de las once compuertas previstas**, la detección de deriva (que los datos de hoy dejen de parecerse a los del entrenamiento), las métricas, las copias de seguridad y el reproceso de días pasados.
- **Los experimentos.** No hay todavía ninguna medida de la calidad de los modelos que se pueda citar.

## Cómo está hecho

El código está en `src/atlas`, con una carpeta por pieza, y cada una enseña a las demás solo su `api.py`. Los contratos de datos están en `contracts/`, los esquemas de los mensajes en `schemas/` y el proyecto de dbt en `transform/`.

- [Desarrollo](docs/desarrollo.md): preparar el entorno, pasar las pruebas y añadir una pieza.
- [Configuración](docs/configuracion.md): los perfiles, las variables y las órdenes.
- [Seguridad](docs/seguridad.md): de qué se fía la plataforma, qué vigila el CI y qué avisos se han aceptado.
- Decisiones: [dos perfiles con un solo código](docs/adr/0010-dos-perfiles.md), [contratos y descubrimiento](docs/adr/0011-contratos-y-descubrimiento.md), y [un caso inventado con la verdad aparte](docs/adr/0012-caso-sintetico.md).

Varias bibliotecas de las que usa Atlas envían estadísticas de uso a sus autores si nadie dice lo contrario. Atlas lo apaga antes de cargarlas. Si ya has puesto tú la variable que lo decide, se respeta.

## Licencia

El código se publica con licencia [MIT](LICENSE). Las bibliotecas conservan la suya: el CI genera la lista y falla si entra una que no se pueda combinar con MIT.
