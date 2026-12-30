# Cómo contribuir

1. Prepara el entorno con `uv sync --frozen`. Los detalles están en [docs/desarrollo.md](docs/desarrollo.md).
2. Crea una rama desde `main` con un nombre como `feat/…`, `fix/…` o `docs/…`.
3. Escribe primero una prueba que falle y después el código que la hace pasar.
4. Pasa `make check`.
5. Abre un PR hacia `main`. Cuenta qué faltaba, qué has hecho, qué has descartado y qué órdenes has ejecutado, con su resultado.

Los commits siguen [Conventional Commits](https://www.conventionalcommits.org/es/v1.0.0/), por ejemplo `fix: count only the first answer when a request id is used again`. Uno por cambio, y que cada uno pase sus pruebas.

El código, los commits y los mensajes de los programas van en inglés. El README y las guías, en español.

Un PR se fusiona cuando pasa el trabajo `required` del CI y lo ha revisado alguien que no lo ha escrito. Si el cambio se nota al usar Atlas, añade una línea en `changes/`.

Los fallos de seguridad no van en una incidencia: [SECURITY.md](SECURITY.md) dice por dónde.
