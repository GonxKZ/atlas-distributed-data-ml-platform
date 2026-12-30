# ADR 0011. Contratos entre módulos y piezas que se descubren solas

- Estado: aceptada
- Fecha: 28 de diciembre de 2026

## Contexto

Atlas va a tener casi veinte módulos y varias personas pueden escribirlos a la vez. Eso trae dos problemas. Quien escribe uno necesita saber cómo se llamará a los demás antes de que existan. Y si añadir una fuente, una receta o una orden obliga a apuntarla en una lista común, dos cambios que no tienen nada que ver chocan en la misma línea, o alguien se olvida de apuntarla y la pieza falta sin que nadie lo note.

## Decisión

**Las firmas están escritas antes que el código.** `atlas/modules.py` tiene un `Protocol` por módulo, que es una lista de funciones con sus argumentos y sus tipos. Cada `api.py` se compara con el suyo en una línea de sus pruebas, y Pyright falla si cambia el nombre de un argumento, falta una función o devuelve otra cosa. De otro módulo solo se importa su `api.py`, salvo tres ficheros de código compartido que están nombrados. Una prueba recorre los `import` y hace cumplir la tabla de quién depende de quién.

**Las piezas se encuentran por su carpeta.** Fuentes, variables, recetas, compuertas y órdenes son ficheros en un sitio conocido, y lo mismo pasa con las suites del CI y con los avisos de seguridad aceptados. Dos con el mismo nombre son un error, y una que no se puede importar también.

## Consecuencias

- Añadir una pieza es añadir un fichero.
- Un fichero roto en una de esas carpetas lo para todo, también lo que no lo usa. Es a propósito: que una compuerta desapareciera sin avisar sería peor.
- Descubrir es ejecutar. Lo que haya en esas carpetas corre con los permisos de Atlas, así que no se dejan en ellas ficheros de nadie más.
- Un `Protocol` compara formas, no conductas. Que una función haga lo que dice sigue siendo cosa de las pruebas.
- Las bibliotecas pesadas se importan dentro de la función que las usa. Si no, `atlas --help` las cargaría todas al buscar las órdenes.

## Alternativas descartadas

- **Una lista común de piezas.** Es más fácil de leer, y es justo lo que hace chocar los cambios.
- **Puntos de entrada de los paquetes de Python** (`entry points`). Sirven para que un paquete ajeno añada piezas. Atlas corre desde su repositorio o desde su imagen, y habría que reinstalarlo cada vez que se añade un fichero.
- **Clases base de las que heredar.** Obligarían a escribir objetos donde basta con funciones, y el error saldría al ejecutar y no al comprobar los tipos.
