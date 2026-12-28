# Desarrollo

## Preparar el entorno

Hacen falta Linux, Git y [uv](https://docs.astral.sh/uv/), que instala la versión de Python que pide el proyecto si no la tienes. Las pruebas que levantan contenedores necesitan además Docker con Compose.

```bash
uv sync --frozen
uv run atlas --help
```

`uv.lock` fija la versión y la huella de cada biblioteca. Con `--frozen`, uv instala justo esas y no busca otras.

`make` sin nada más enseña las órdenes de cada día: preparar el entorno, dar formato, comprobar lo que comprueba el CI, construir la imagen y levantar una suite de pruebas con servicios.

## Las pruebas

| Qué comprueban | Dónde están | Cómo se lanzan |
|---|---|---|
| Cada pieza, y el recorrido entero en un mundo pequeño | `tests/<módulo>/` | `uv run pytest tests/<módulo>` |
| Las herramientas del CI que levantan contenedores | `tests/tools/` | `uv run pytest --docker tests/tools` |
| Las reglas del repositorio: quién importa a quién, tamaño de los ficheros, flujos del CI | `tests/repository/` | `uv run pytest tests/repository` |
| La plataforma con servicios de verdad | `tests/stack/<suite>/` | `make stack SUITE=<suite>` |

`make check` pasa formato, errores comunes, tipos y pruebas. Tarda varios minutos, casi todos en el recorrido: su prueba ejecuta dos veces cada paso y comprueba que ninguna tabla cambia la segunda.

Una suite de `tests/stack` es una carpeta con tres cosas: `suite.toml`, que dice cuándo se ejecuta y qué ficheros la afectan; `compose.yaml`, con un servicio llamado `tests` que espera a los demás; y las pruebas, que corren dentro de la red de los contenedores. `tools/ci/stack.py` la levanta, guarda los registros en `build/stack` si algo falla y lo borra todo al acabar. El CI encuentra la suite por su carpeta, así que añadir una no obliga a tocar ningún flujo.

## Cómo se reparte el código

Cada carpeta de `src/atlas` es un módulo y enseña a los demás solo su `api.py`. `modules.py` dice con qué firma, en un `Protocol`, que es una lista de funciones que Pyright compara con las reales: si alguien cambia el nombre de un argumento, el CI falla en los tipos.

| Módulo | Qué hace |
|---|---|
| `core` | El reloj, las claves, las formas de las tablas y los puertos, que son lo que la plataforma pide a un almacén, a un registro de mensajes o a un cerrojo. No importa a nadie |
| `runtime` | Une cada puerto con quien lo cumple, según el perfil, y apunta cada paso que se ejecuta |
| `simulator` | La empresa inventada. Es el único que conoce la verdad |
| `sources`, `ingestion` | Un fichero por fuente, y la lectura que comprueba su contrato |
| `events` | Mensajes en Avro, el registro y las ventanas |
| `lake` | Las tablas, sus versiones y su publicación |
| `transforms` | Llama a dbt y publica lo que sale bien |
| `features` | Las variables: cómo se calculan, dónde se sirven y si lo servido coincide con la historia |
| `models` | Recetas, evaluación, compuertas y quién está en servicio |
| `serving` | Las predicciones |
| `lineage` | De dónde salió cada cosa |
| `cli`, `demo` | La orden `atlas` y el recorrido completo |

Quién puede importar a quién está en `tests/repository/test_modules.py`, y esa prueba lo hace cumplir. Comprueba también que nadie mira el reloj del sistema fuera de `core/clock.py` y que nadie nombra la carpeta de la verdad fuera del simulador.

## Añadir una pieza

Casi todo se añade con un fichero nuevo, sin apuntarlo en ninguna lista. Dos piezas con el mismo nombre son un error al arrancar, y una que no se puede importar también.

| Pieza | Fichero nuevo | Qué define |
|---|---|---|
| Una fuente | `src/atlas/sources/connectors/<nombre>.py`, y su contrato en `contracts/batch/` | Un `Connector` |
| Un grupo de variables, o lo que recibe un modelo | `src/atlas/features/definitions/<nombre>.py` | Una `FeatureView` o un `FeatureService` |
| Una forma de entrenar | `src/atlas/models/recipes/<nombre>.py` | Una `Recipe` |
| Una compuerta | `src/atlas/models/gates/<nombre>.py` | Una `Gate` |
| Un grupo de órdenes | `src/atlas/<módulo>/commands.py` | `app`, un `typer.Typer` con nombre |
| Una orden de `make` | `infra/make/<nombre>.mk` | Sus reglas, con `## ayuda` al lado |
| Una suite con servicios | `tests/stack/<nombre>/` | `suite.toml`, `compose.yaml` y las pruebas |
| Un aviso de seguridad que se acepta | `security/exceptions/<pieza>.toml` | Los identificadores, el motivo y la fecha en que vence |

Las bibliotecas pesadas se importan dentro de la función que las usa. Por eso `atlas --help` responde sin cargar pandas, MLflow ni Dagster, y una prueba lo comprueba.

## Antes de abrir un PR

1. La prueba va primero, y hay que verla fallar.
2. `make check`.
3. Las líneas para el historial van en `changes/<paquete>.md`, en inglés y bajo `### Added`, `### Changed` o la que toque. `python3 tools/changelog.py join` las pasa a `CHANGELOG.md`.
4. Las decisiones con alternativas de verdad van en `docs/adr/`.

El CI termina en un trabajo llamado `required`, que solo pasa si han pasado todos los demás. Uno de ellos ejecuta las órdenes del README, de esta página y de la de configuración como están escritas.
