# LogPulse analizador concurrente de logs de servidor web

Proyecto final de Sistemas Operativos 2026-2 — Universidad Distrital Francisco José de Caldas.
Docente: Msc. Ing. Óscar Gabriel Espejo Mojica. Lenguaje: C11 con API POSIX sobre Linux. Interfaz: ncurses.

## Integrantes
- Abner Santiago Chimbi Delgado 20241578004
- Andres Felipe Castaneda Chaparro 20231578150
- Fabian Mateo Rodriguez Hernandez 20231578075 
- Juan David Delgado Maldonado 20232578132

## Compilar
En Ubuntu 22.04/24.04 o Debian 12:

    sudo apt update
    sudo apt install build-essential libncurses-dev valgrind

    make          # compila logpulse y loggen
    make gen      # crea access_test.log con 1 000 000 de líneas
    make run      # abre el panel en modo lote sobre access_test.log
    make clean

## Uso


- `-m lote`: analiza el archivo completo (se proyecta con `mmap()`).
- `-m vivo`: sigue el archivo mientras se escribe (`inotify`) y detecta la rotación del log. Solo procesa lo que se escribe después de arrancar.
- `-t N`: hilos parseadores por archivo, de 1 a 16 (por defecto 4).

Teclas del panel: `q` salir · `p` pausar/reanudar la vista · `e` exportar a `logpulse_metrics.csv` · `r` reiniciar métricas.

Demostración en vivo (dos terminales):

    ./logpulse -m vivo registro.log        # terminal 1
    ./loggen -r 300 --rotar 500 registro.log   # terminal 2

## Arquitectura
Un proceso coordinador y un proceso trabajador por archivo (`fork`). Cada trabajador tiene un hilo lector, N hilos
parseadores unidos por un búfer acotado (mutex y variables de condición) y un hilo publicador que escribe las métricas
en memoria compartida (`shm_open` + `mmap`) protegida con un semáforo POSIX. Los estados de los trabajadores viajan por una
tubería y las caídas se detectan con `SIGCHLD` y `waitpid`.

## Extensiones implementadas
Ninguna (solo el núcleo obligatorio).

## Limitaciones conocidas
- Las tablas de IPs y URLs tienen tamaño fijo.
- La tecla `p` pausa la vista del panel; los trabajadores siguen procesando.
- (Completar con lo que encuentren al probar.)
