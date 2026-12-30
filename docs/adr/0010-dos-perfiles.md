# ADR 0010. Dos perfiles con un solo código

Un ADR es una nota que guarda una decisión de diseño, sus motivos y lo que se descartó.

- Estado: aceptada
- Fecha: 28 de diciembre de 2026

## Contexto

La plataforma terminada necesita varios servicios a la vez: un registro de mensajes, un motor de flujo, otro de consultas, una base de datos y un almacén de objetos. Levantarlos cuesta varios gigas de memoria y unos minutos.

Las reglas que más importan no necesitan ninguno. Que un modelo no aprenda de un dato que aún no se podía leer, que repetir un paso no repita filas o que una vuelta atrás devuelva la versión anterior son cosas que se pueden probar con ficheros. Lo que sí necesitan es tiempo: una etiqueta tarda tres días en cerrarse y un candidato pasa uno en la sombra. Con el reloj de verdad no hay forma de probarlo en cada cambio.

## Decisión

Hay dos perfiles y un solo código.

- El **ligero** es un proceso de Python con ficheros y SQLite, y con un reloj que mueve quien lo ejecuta.
- El **completo** usa los servicios.

Lo que cambia entre los dos está detrás de cuatro puertos, que son las listas de funciones que la plataforma pide a quien guarda sus cosas: `Lake` para las tablas, `EventLog` para los mensajes, `OnlineStore` para las variables que se sirven y `Locks` para los turnos. `open_runtime` los une según el perfil. Cada uno se construye la primera vez que se usa, así que abrir una instalación no carga ninguna biblioteca, y en el perfil completo solo falla lo que de verdad hace falta y aún no existe.

El SQL de las transformaciones es el mismo en los dos, porque lo escribe dbt para el motor que toque. Y nadie mira la hora por su cuenta: todo lo que pone una fecha recibe un reloj.

## Consecuencias

- `atlas demo` simula sesenta días en minutos y se ejecuta en cada PR.
- Un cambio puede pasar en el ligero y fallar en el completo. Para eso están las suites de `tests/stack`.
- El ligero no demuestra nada sobre caídas de servicios, red, memoria ni carga, y la documentación tiene que decirlo cada vez que enseñe un resultado suyo.
- Ninguna regla puede apoyarse en algo que solo tenga un perfil. SQLite, por ejemplo, no sabe confirmar varias tablas a la vez, y el puerto lo dice.

## Alternativas descartadas

- **Solo los servicios, levantados en cada prueba.** Más lento y más caro, y no se puede adelantar el reloj de un motor de flujo tres días.
- **Solo el ligero.** Dejaría sin probar todo lo que puede fallar entre dos procesos, que es la mitad del problema.
- **Dobles de prueba en cada módulo.** Un doble responde lo que espera quien lo escribe. El perfil ligero guarda los datos de verdad, se puede apagar a mitad y otro proceso sigue donde se quedó.
