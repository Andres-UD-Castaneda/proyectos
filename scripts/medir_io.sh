#!/bin/sh
# Compara mmap() contra read(): tiempo y fallos de pgina
# Uso: sh scripts/medir_io.sh [archivo] [repeticviones]
LOG=${1:-access_test.log}
REPS=${2:-5}
mkdir -p pruebas
./iobench "$LOG" "$REPS" | tee pruebas/mmap_vs_read.txt
