/* iobench.c - compara read() con mmap(): tiempo y fallos de pagina.
 * Uso: ./iobench archivo [repeticiones]
 */
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

enum { M_READ, M_MMAP, M_MMAP_SEQ, M_COUNT };
static const char *nombres[M_COUNT] = { "read() bufer 64KB", "mmap() sin madvise", "mmap() + MADV_SEQUENTIAL" };

static double ahora_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1e6;
}

/* Recorre un bloque contando saltos de linea */
static uint64_t contar_lineas(const char *p, size_t n)
{
    uint64_t lineas = 0;
    const char *fin = p + n;
    while (p < fin) {
        const char *nl = memchr(p, '\n', (size_t)(fin - p));
        if (!nl) break;
        lineas++;
        p = nl + 1;
    }
    return lineas;
}

static int una_corrida(const char *ruta, int metodo, uint64_t *lineas, double *ms, long *menores, long *mayores)
{
    int fd = open(ruta, O_RDONLY);
    if (fd < 0) { perror("open"); return -1; }
    struct stat st;
    fstat(fd, &st);
    posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED);   /* pide al kernel sacar el archivo del cache */

    struct rusage a, b;
    getrusage(RUSAGE_SELF, &a);
    double t0 = ahora_ms();
    *lineas = 0;
    if (metodo == M_READ) {
        static char buf[65536];
        ssize_t n;
        while ((n = read(fd, buf, sizeof buf)) > 0) *lineas += contar_lineas(buf, (size_t)n);
    } else {
        char *base = mmap(NULL, (size_t)st.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
        if (base == MAP_FAILED) { perror("mmap"); close(fd); return -1; }
        if (metodo == M_MMAP_SEQ) madvise(base, (size_t)st.st_size, MADV_SEQUENTIAL);
        *lineas = contar_lineas(base, (size_t)st.st_size);
        munmap(base, (size_t)st.st_size);
    }
    double t1 = ahora_ms();
    getrusage(RUSAGE_SELF, &b);
    close(fd);
    *ms = t1 - t0;
    *menores = b.ru_minflt - a.ru_minflt;
    *mayores = b.ru_majflt - a.ru_majflt;
    return 0;
}

int main(int argc, char **argv)
{
    if (argc < 2) { fprintf(stderr, "Uso: %s archivo [repeticiones]\n", argv[0]); return 2; }
    int reps = argc > 2 ? atoi(argv[2]) : 5;
    if (reps < 1) reps = 1;
    struct stat st;
    if (stat(argv[1], &st) < 0) { perror(argv[1]); return 1; }
    printf("Archivo: %s (%.1f MB)\n", argv[1], (double)st.st_size / 1048576.0);
    printf("%-26s %4s %9s %12s %12s %9s\n", "metodo", "rep", "ms", "fallos_menor", "fallos_mayor", "MB/s");
    for (int m = 0; m < M_COUNT; m++)
        for (int r = 1; r <= reps; r++) {
            uint64_t lineas; double ms; long mi, ma;
            if (una_corrida(argv[1], m, &lineas, &ms, &mi, &ma) < 0) return 1;
            printf("%-26s %4d %9.2f %12ld %12ld %9.1f\n", nombres[m], r, ms, mi, ma,
                   (double)st.st_size / 1048576.0 / (ms / 1000.0));
        }
    return 0;
}
