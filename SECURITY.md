# Seguridad

## Avisar de un fallo

Usa el [aviso privado de vulnerabilidades](https://github.com/GonxKZ/atlas-distributed-data-ml-platform/security/advisories/new) de GitHub. Solo lo ve quien mantiene el proyecto. No abras una incidencia pública: el fallo quedaría a la vista antes de tener arreglo.

Cuenta qué commit usas, cómo se repite y qué puede conseguir alguien con ello. El proyecto lo mantiene una persona y no promete un plazo de respuesta.

Todavía no hay ninguna versión publicada. Los arreglos van a la rama `main`.

## Qué se considera un fallo

- Que un mensaje, un fichero, una petición o un modelo guardado ejecute código, lea lo que no le toca o pare la plataforma.
- Que se pueda cambiar la versión en servicio sin que quede escrito quién lo hizo.
- Que una contraseña salga en un mensaje, en una tabla o en un registro.
- Que una propuesta de cambio consiga permisos en el CI.

Que el servicio de predicciones no pida clave está escrito y pendiente, y ninguna orden lo arranca por eso. De qué se protege la plataforma, y qué falta, está en [docs/seguridad.md](docs/seguridad.md).
