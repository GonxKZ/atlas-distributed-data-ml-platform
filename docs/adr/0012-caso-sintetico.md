# ADR 0012. Un caso inventado, con la verdad aparte

- Estado: aceptada
- Fecha: 28 de diciembre de 2026

## Contexto

Atlas dice que sabe distinguir lo que se conocía en cada momento de lo que se supo después. Para demostrarlo hacen falta datos en los que conste cuándo ocurrió cada cosa y cuándo se pudo leer, y saber además la respuesta correcta: cuántos mensajes se emitieron de verdad y qué probabilidad tenía cada paquete de llegar tarde.

También hace falta que las decisiones del modelo tengan consecuencias. Si un paquete se saca aparte porque el modelo lo cree en riesgo, llega a tiempo, y ese resultado ya no dice si el modelo acertaba.

## Decisión

Los datos los inventa un simulador. Una empresa de reparto con 12 naves, 240 repartidores y 150 zonas, en la que el riesgo de cada paquete depende de cómo está la nave en ese momento, del repartidor, de la zona, de la distancia, de la lluvia, del plazo prometido y del tipo. Las lecturas llegan tarde, repetidas, desordenadas y a veces rotas. Si la plataforma decide sacar un paquete aparte, la empresa le hace caso.

El simulador escribe dos carpetas. `feed/` es lo que ve la plataforma. `truth/` es lo que pasó de verdad, y ningún otro módulo puede nombrarla: una prueba lo comprueba. Quien necesite la probabilidad verdadera para juzgar un modelo se la pide al simulador.

La misma semilla da siempre el mismo mundo.

## Consecuencias

- Se conoce el techo: el AUC de la probabilidad verdadera. Un modelo que lo supere no es muy bueno, es que está viendo algo que no debería.
- Se puede entrenar a propósito un modelo con datos del futuro y ver si la compuerta lo para.
- **Ninguna cifra vale fuera de este mundo.** Los efectos se suman, que es la forma que supone una regresión logística, así que es de esperar que gane a modelos más complicados. Un reparto de verdad no tiene por qué parecerse.
- Ni la hora ni el día de la semana cambian nada en este mundo. En uno real, sí.

## Alternativas descartadas

- **Un conjunto de datos público.** Trae la fecha de los hechos, pero no la de su llegada, y nunca la probabilidad verdadera. Una plataforma que confundiera las dos fechas pasaría todas sus pruebas.
- **Datos públicos con retrasos inventados encima.** Las fechas de llegada serían igual de inventadas, y seguiría sin conocerse la verdad.
- **Dejar la verdad en una columna más.** Tarde o temprano alguien la usaría para entrenar sin darse cuenta.
