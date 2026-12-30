# Seguridad

Cómo avisar de un fallo está en [SECURITY.md](../SECURITY.md). Esta página cuenta de qué se protege la plataforma, qué vigila el CI y qué avisos se han aceptado por ahora.

## Qué hay que proteger

- **Quién está en servicio.** Un modelo decide gastos, así que nadie puede cambiarlo sin que quede escrito quién lo hizo y por qué. Cada orden deja una línea en `control.model_events`, que solo crece, y la versión en servicio es la que dice esa tabla.
- **Las variables que se sirven.** Las escribe un único proceso, el publicador, que las deja a la vez en la historia. Una comparación nocturna busca los cambios que alguien haga por otro lado, y no los ve todos: mira los valores que el modelo recibió ese día, y solo en uno de cada cinco paquetes.

## Qué llega de fuera

| Entrada | Qué podría hacer alguien con mala intención | Qué lo para | Prueba |
|---|---|---|---|
| Mensajes | Mandar algo que rompa el lector o que no quepa en memoria | Hay un tamaño máximo y una lista cerrada de esquemas. Lo que no se entiende se guarda con su motivo, y la lectura sigue | `test_no_content_makes_the_decoder_fail` |
| Mensajes | Mandar un número que no quepa en las tablas, para que el lote entero no se pueda escribir | Cada número tiene sus límites, y lo que se sale acaba con lo rechazado | `test_a_message_that_would_not_fit_in_its_table_stops_nobody` |
| Mensajes | Poner una fecha futura para que las lecturas de los demás parezcan tardías, o una de hace décadas para que cada noche rehaga todos los días desde entonces | Se rechazan. Una lectura puede llegar hasta 180 días tarde, y una del sistema antiguo puede tener un año | `test_every_reason_to_reject_a_message_has_its_code`, `test_an_old_scan_follows_the_rules_of_a_message` |
| Ficheros recibidos | Dejar un enlace a un fichero ajeno, o una tubería que no acaba nunca | Solo se leen ficheros normales, y se mira lo que se ha abierto y no su nombre | `test_what_is_not_a_plain_file_is_refused` |
| Ficheros recibidos | Mandar uno enorme | Hay un tamaño máximo, que se mira antes de leerlo | `test_a_file_that_would_not_fit_in_memory_is_not_read` |
| Ficheros recibidos | Mandar uno roto a propósito | Se rechaza por su nombre | `test_a_file_that_nobody_can_read_is_refused_by_its_name` |
| Ficheros recibidos | Cambiarlo mientras se carga, por otro contenido o por un enlace o una tubería | Se compara su huella y se vuelve a mirar qué es, y no se carga | `test_a_piece_whose_file_changed_after_it_was_offered_is_not_read`, `test_a_file_that_becomes_something_else_after_it_was_offered_is_not_read` |
| Filas de una fuente | Colar valores imposibles, o cambiar una columna por otra | Cada fila se compara con su contrato. Si hay demasiadas malas, no entra ninguna | `test_a_piece_with_too_many_wrong_rows_does_not_enter_until_somebody_fixes_it` |
| Peticiones de predicción | Mandar textos que parezcan órdenes de SQL, unidades equivocadas o fechas sin zona | Las consultas llevan parámetros, y la petición se valida entera antes de hacer nada | `test_text_that_looks_like_an_order_is_only_text`, `test_a_request_out_of_the_contract_is_refused_and_leaves_nothing` |
| Peticiones de predicción | Colar un valor que el servicio admita y que después no quepa en el lago | Los límites son los del contrato de pedidos. Si algo no cabe, el publicador lo aparta con su motivo y entrega lo demás | `test_every_request_that_is_accepted_fits_in_the_lake`, `test_an_answer_that_does_not_fit_in_the_lake_is_set_aside_and_the_others_go_on` |
| Modelos guardados | Cambiar el fichero de un modelo por otro que se aproveche de un fallo al abrirse | Se compara la huella que apuntó el entrenamiento antes de abrir nada, y ningún formato de los que se usan ejecuta código | `test_a_file_that_somebody_changed_in_the_store_is_not_loaded`, `test_loading_a_model_runs_nothing` |
| Cualquiera de ellas | Parar la noche con una sola fila que cumpla su contrato y que nadie esperaba | Lo que Gold no puede usar se queda fuera y se cuenta. Una prueba mete por cada entrada los valores más raros, y sigue los que se aceptan hasta que la noche se publica | `test_nothing_that_is_accepted_stops_a_night`, `test_no_strange_row_stops_a_night_or_changes_a_closed_label` |
| Cualquiera de ellas | Conseguir que un mensaje de error dé órdenes a la terminal | Los caracteres de control se escriben como texto | `test_a_message_cannot_give_orders_to_the_terminal` |

Las contraseñas llegan por el entorno o por `/run/secrets`, y no salen ni en `atlas config show` ni en los mensajes de error.

### Lo que falta

- **El servicio de predicciones no pide clave, ni limita el tamaño del cuerpo ni las peticiones por segundo.** Por eso ninguna orden lo arranca todavía. Quien lo levante desde Python tiene que hacerlo en una red de la que se fíe.
- **Un Parquet pequeño puede ocupar mucho al abrirse.** El límite mira lo que pesa el fichero. Lo que ocupa después solo lo para el límite de memoria del contenedor.
- **Las huellas dicen que un modelo no ha cambiado, no quién lo hizo.** Quien pueda escribir en la base de datos y en el almacén a la vez puede cambiar los dos.

## La imagen

Corre con un usuario sin privilegios y solo escribe en `/data` y en `/tmp`. La suite `tests/stack/image` arranca tres contenedores sin red, sin permisos especiales y con el resto del disco en modo de solo lectura, y uno de ellos ejecuta el recorrido completo.

## Qué vigila el CI

`security.yml` se ejecuta en cada PR y todos los lunes, porque aparecen avisos nuevos aunque aquí no cambie nada.

| Herramienta | Qué busca |
|---|---|
| Gitleaks | Contraseñas y claves en todo el historial |
| Bandit y Semgrep | Código peligroso |
| pip-audit | Fallos conocidos en las bibliotecas de `uv.lock` |
| Trivy | Lo mismo en los ficheros y dentro de la imagen, y errores de configuración |
| Hadolint, actionlint y zizmor | Errores en el Dockerfile y en los flujos |
| `tools/licenses.py` | Bibliotecas con una licencia que no se pueda combinar con MIT |

Las acciones de GitHub van fijadas por su SHA completo, las imágenes por su huella y las bibliotecas por la suya en `uv.lock`: que alguien cambie lo que hay detrás de una etiqueta no llega hasta aquí. Dependabot propone las versiones nuevas cuando llevan una semana publicadas.

De los paquetes de Debian que trae la imagen solo paran el flujo los fallos que ya tienen arreglo. Con los demás no hay nada que actualizar.

## Avisos aceptados

Un aviso que no se puede arreglar todavía se acepta por escrito, con su motivo y una fecha. Al día siguiente de esa fecha el flujo falla, y hay que decidir otra vez. Hoy hay dos:

| Biblioteca | Aviso | Por qué se acepta | Vence |
|---|---|---|---|
| LightGBM 4.7.0 | [CVE-2026-92786](https://github.com/advisories/GHSA-fhjh-xqqj-cjf5) | Un modelo preparado para ello daña la memoria al cargarse, y no hay versión corregida. Atlas solo carga modelos con la huella que apuntó su propio entrenamiento | 28 de marzo de 2027 |
| Pillow 13.0.0 | [CVE-2026-137940](https://github.com/advisories/GHSA-rr9w-vmjp-9cg9) | Hace falta abrir una imagen TIFF ajena, y Atlas no abre imágenes. Llega con MLflow y con matplotlib, y tampoco tiene arreglo | 28 de marzo de 2027 |

Para aceptar otro se añade un fichero a `security/exceptions/`, uno por pieza. Un identificador mal escrito, un motivo vacío o un plazo de más de un año son un error.

```toml
piece = "lightgbm 4.7.0"

[[accepted]]
ids = ["CVE-2026-92786", "GHSA-fhjh-xqqj-cjf5"]
expires = 2027-03-28
reason = "Atlas only loads a model whose digest is the one that its own training registered."
```
