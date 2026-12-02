#define _DEFAULT_SOURCE
#define _POSIX_C_SOURCE 200809L

#include <stdatomic.h>
#include <errno.h>
#include <fcntl.h>
#include <libgen.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/inotify.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include "buffer.h"
#include "metrics.h"
#include "parser.h"
#include "worker.h"

static atomic_int worker_stop = 0;
static int sig_pipe_fds[2] = {-1, -1};

static void handle_worker_signal(int sig) {
    (void)sig;
    worker_stop = 1;
    if (sig_pipe_fds[1] >= 0) {
        char b = 1;
        ssize_t r = write(sig_pipe_fds[1], &b, 1);
        (void)r;
    }
}

typedef struct {
    BoundedBuffer *buf;
    WorkerMetrics *local_acc;
    pthread_mutex_t *acc_mutex;
    uint64_t flush_threshold;
} ParserThreadArg;

typedef struct {
    SharedMemoryData *shm;
    int worker_index;
    WorkerMetrics *local_acc;
    pthread_mutex_t *acc_mutex;
    pthread_mutex_t *pub_mutex;
    pthread_cond_t *pub_cond;
    bool *pub_stop;
    struct timespec start_ts;
} PublisherThreadArg;

static double elapsed_since(const struct timespec *start) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    double sec = (double)(now.tv_sec - start->tv_sec);
    double nsec = (double)(now.tv_nsec - start->tv_nsec) / 1e9;
    return sec + nsec;
}

static void lock_shm(SharedMemoryData *shm) {
    if (!shm) {
        return;
    }
    while (sem_wait(&shm->mutex) != 0) {
        if (errno != EINTR) {
            break;
        }
    }
}

static void unlock_shm(SharedMemoryData *shm) {
    if (!shm) {
        return;
    }
    sem_post(&shm->mutex);
}

static void send_pipe_msg(int pipe_fd, int idx, PipeMsgType type, const char *detail) {
    if (pipe_fd < 0) {
        return;
    }
    PipeMessage msg;
    memset(&msg, 0, sizeof(msg));
    msg.worker_index = idx;
    msg.pid = getpid();
    msg.type = type;
    if (detail) {
        snprintf(msg.detail, sizeof(msg.detail), "%s", detail);
    }
    const char *ptr = (const char *)&msg;
    size_t rem = sizeof(msg);
    while (rem > 0) {
        ssize_t w = write(pipe_fd, ptr, rem);
        if (w < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        ptr += w;
        rem -= (size_t)w;
    }
}

static void push_chunk_lines(BoundedBuffer *buf, const char *data, size_t len,
                             char *carry, size_t *carry_len) {
    size_t i = 0;
    while (i < len && !worker_stop) {
        const char *nl = memchr(data + i, '\n', len - i);
        if (!nl) {
            size_t rem = len - i;
            if (*carry_len + rem >= MAX_LINE_LEN) {
                size_t space = (MAX_LINE_LEN > *carry_len + 1) ? (MAX_LINE_LEN - 1 - *carry_len) : 0;
                if (space > 0) {
                    memcpy(carry + *carry_len, data + i, space);
                    *carry_len += space;
                }
                carry[*carry_len] = '\0';
                buffer_push(buf, carry);
                *carry_len = 0;
                while (i < len && data[i] != '\n') {
                    i++;
                }
            } else {
                memcpy(carry + *carry_len, data + i, rem);
                *carry_len += rem;
                i = len;
            }
        } else {
            size_t seg_len = (size_t)(nl - (data + i));
            char line_out[MAX_LINE_LEN];
            size_t pos = 0;

            if (*carry_len > 0) {
                size_t cpy = (*carry_len < sizeof(line_out) - 1) ? *carry_len : (sizeof(line_out) - 1);
                memcpy(line_out, carry, cpy);
                pos = cpy;
                *carry_len = 0;
            }

            size_t avail = (sizeof(line_out) - 1 > pos) ? (sizeof(line_out) - 1 - pos) : 0;
            size_t d_cpy = (seg_len < avail) ? seg_len : avail;
            if (d_cpy > 0) {
                memcpy(line_out + pos, data + i, d_cpy);
                pos += d_cpy;
            }
            if (pos > 0 && line_out[pos - 1] == '\r') {
                pos--;
            }
            line_out[pos] = '\0';

            if (!buffer_push(buf, line_out)) {
                break;
            }
            i = (size_t)(nl - data) + 1;
        }
    }
}

static int read_range_fd(int fd, off_t offset, size_t length,
                         BoundedBuffer *buf, char *carry, size_t *carry_len) {
    if (length == 0) {
        return 0;
    }
    if (lseek(fd, offset, SEEK_SET) == -1) {
        return -1;
    }
    char io_buf[16384];
    size_t remaining = length;
    while (remaining > 0 && !worker_stop) {
        size_t to_read = (remaining < sizeof(io_buf)) ? remaining : sizeof(io_buf);
        ssize_t r = read(fd, io_buf, to_read);
        if (r <= 0) {
            if (r == -1 && errno == EINTR) {
                continue;
            }
            break;
        }
        push_chunk_lines(buf, io_buf, (size_t)r, carry, carry_len);
        remaining -= (size_t)r;
    }
    return 0;
}

static int read_range_mmap(int fd, off_t offset, size_t length,
                           BoundedBuffer *buf, char *carry, size_t *carry_len) {
    if (length == 0) {
        return 0;
    }

    size_t page_size = (size_t)sysconf(_SC_PAGESIZE);
    off_t aligned_off = (offset / (off_t)page_size) * (off_t)page_size;
    size_t delta = (size_t)(offset - aligned_off);
    size_t map_len = delta + length;

    void *mapped = mmap(NULL, map_len, PROT_READ, MAP_PRIVATE, fd, aligned_off);
    if (mapped != MAP_FAILED) {
        madvise(mapped, map_len, MADV_SEQUENTIAL);
        push_chunk_lines(buf, (const char *)mapped + delta, length, carry, carry_len);
        munmap(mapped, map_len);
        return 0;
    }

    return read_range_fd(fd, offset, length, buf, carry, carry_len);
}

static void *parser_thread_main(void *arg) {
    ParserThreadArg *parg = (ParserThreadArg *)arg;
    char line[MAX_LINE_LEN];
    WorkerMetrics *batch_acc = calloc(1, sizeof(WorkerMetrics));
    if (!batch_acc) {
        return NULL;
    }

    while (buffer_pop(parg->buf, line)) {
        LogEntry entry;
        parse_log_line(line, &entry);
        metrics_record_entry(batch_acc, &entry);

        if (batch_acc->total_requests + batch_acc->malformed_lines >= parg->flush_threshold) {
            pthread_mutex_lock(parg->acc_mutex);
            metrics_merge_worker(parg->local_acc, batch_acc);
            pthread_mutex_unlock(parg->acc_mutex);
            memset(batch_acc, 0, sizeof(*batch_acc));
        }
    }

    if (batch_acc->total_requests + batch_acc->malformed_lines > 0) {
        pthread_mutex_lock(parg->acc_mutex);
        metrics_merge_worker(parg->local_acc, batch_acc);
        pthread_mutex_unlock(parg->acc_mutex);
    }

    free(batch_acc);
    return NULL;
}

static void publish_snapshot_to_shm(SharedMemoryData *shm, int idx, const WorkerMetrics *snap,
                                    const struct timespec *start, bool active, bool crashed) {
    if (!shm || !snap || idx < 0 || idx >= MAX_FILES) {
        return;
    }
    double elapsed = elapsed_since(start);
    uint64_t rss_kb = metrics_read_vm_rss_kb();

    lock_shm(shm);
    WorkerMetrics *dst = &shm->workers[idx];
    dst->active = active;
    dst->crashed = crashed;
    dst->elapsed_seconds = elapsed;
    dst->vm_rss_kb = rss_kb;
    dst->total_requests = snap->total_requests;
    dst->malformed_lines = snap->malformed_lines;
    dst->bytes_transferred = snap->bytes_transferred;
    dst->status_2xx = snap->status_2xx;
    dst->status_3xx = snap->status_3xx;
    dst->status_4xx = snap->status_4xx;
    dst->status_5xx = snap->status_5xx;
    dst->ip_count = snap->ip_count;
    dst->url_count = snap->url_count;
    memcpy(dst->ips, snap->ips, sizeof(dst->ips));
    memcpy(dst->urls, snap->urls, sizeof(dst->urls));
    unlock_shm(shm);
}

static void *publisher_thread_main(void *arg) {
    PublisherThreadArg *parg = (PublisherThreadArg *)arg;
    WorkerMetrics *snap = calloc(1, sizeof(WorkerMetrics));
    if (!snap) {
        return NULL;
    }

    pthread_mutex_lock(parg->pub_mutex);
    while (!(*parg->pub_stop) && !worker_stop) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_nsec += 200000000L; /* 200 ms */
        if (ts.tv_nsec >= 1000000000L) {
            ts.tv_sec += 1;
            ts.tv_nsec -= 1000000000L;
        }
        pthread_cond_timedwait(parg->pub_cond, parg->pub_mutex, &ts);
        bool stopping = (*parg->pub_stop) || worker_stop;
        pthread_mutex_unlock(parg->pub_mutex);

        pthread_mutex_lock(parg->acc_mutex);
        memcpy(snap, parg->local_acc, sizeof(*snap));
        pthread_mutex_unlock(parg->acc_mutex);

        publish_snapshot_to_shm(parg->shm, parg->worker_index, snap, &parg->start_ts, !stopping, false);

        pthread_mutex_lock(parg->pub_mutex);
        if (stopping) {
            break;
        }
    }
    pthread_mutex_unlock(parg->pub_mutex);

    free(snap);
    return NULL;
}

static void drain_inotify_events(int inot_fd) {
    char ev_buf[4096] __attribute__((aligned(__alignof__(struct inotify_event))));
    while (read(inot_fd, ev_buf, sizeof(ev_buf)) > 0) {
        /* Consumir todos los eventos pendientes */
    }
}

int run_worker_process(const WorkerConfig *cfg) {
    if (!cfg || !cfg->filepath || !cfg->shm || cfg->worker_index < 0 || cfg->worker_index >= MAX_FILES) {
        return -1;
    }

    worker_stop = 0;
    if (pipe(sig_pipe_fds) == 0) {
        int fl0 = fcntl(sig_pipe_fds[0], F_GETFL, 0);
        int fl1 = fcntl(sig_pipe_fds[1], F_GETFL, 0);
        if (fl0 >= 0) {
            fcntl(sig_pipe_fds[0], F_SETFL, fl0 | O_NONBLOCK);
        }
        if (fl1 >= 0) {
            fcntl(sig_pipe_fds[1], F_SETFL, fl1 | O_NONBLOCK);
        }
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_worker_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    struct timespec start_ts;
    clock_gettime(CLOCK_MONOTONIC, &start_ts);

    lock_shm(cfg->shm);
    metrics_worker_reset(&cfg->shm->workers[cfg->worker_index], getpid(), cfg->filepath, true);
    cfg->shm->workers[cfg->worker_index].vm_rss_kb = metrics_read_vm_rss_kb();
    unlock_shm(cfg->shm);

    BoundedBuffer *buf = calloc(1, sizeof(BoundedBuffer));
    WorkerMetrics *local_acc = calloc(1, sizeof(WorkerMetrics));
    if (!buf || !local_acc || buffer_init(buf) != 0) {
        free(buf);
        free(local_acc);
        if (sig_pipe_fds[0] >= 0) close(sig_pipe_fds[0]);
        if (sig_pipe_fds[1] >= 0) close(sig_pipe_fds[1]);
        lock_shm(cfg->shm);
        cfg->shm->workers[cfg->worker_index].active = false;
        cfg->shm->workers[cfg->worker_index].crashed = true;
        unlock_shm(cfg->shm);
        send_pipe_msg(cfg->status_pipe_fd, cfg->worker_index, MSG_ERROR, "Error inicializando búfer");
        return -1;
    }

    int n_threads = (cfg->num_parsers > 0) ? cfg->num_parsers : 4;
    if (n_threads > 16) {
        n_threads = 16;
    }

    pthread_mutex_t acc_mutex;
    pthread_mutex_init(&acc_mutex, NULL);

    pthread_mutex_t pub_mutex;
    pthread_cond_t pub_cond;
    pthread_mutex_init(&pub_mutex, NULL);
    pthread_cond_init(&pub_cond, NULL);
    bool pub_stop = false;

    pthread_t *threads = calloc((size_t)n_threads, sizeof(pthread_t));
    ParserThreadArg *targs = calloc((size_t)n_threads, sizeof(ParserThreadArg));
    if (!threads || !targs) {
        free(threads);
        free(targs);
        pthread_cond_destroy(&pub_cond);
        pthread_mutex_destroy(&pub_mutex);
        pthread_mutex_destroy(&acc_mutex);
        buffer_destroy(buf);
        free(buf);
        free(local_acc);
        if (sig_pipe_fds[0] >= 0) close(sig_pipe_fds[0]);
        if (sig_pipe_fds[1] >= 0) close(sig_pipe_fds[1]);
        return -1;
    }

    uint64_t flush_thresh = (cfg->mode == MODE_VIVO) ? 1 : 256;
    for (int i = 0; i < n_threads; i++) {
        targs[i].buf = buf;
        targs[i].local_acc = local_acc;
        targs[i].acc_mutex = &acc_mutex;
        targs[i].flush_threshold = flush_thresh;
        pthread_create(&threads[i], NULL, parser_thread_main, &targs[i]);
    }

    PublisherThreadArg pub_arg;
    memset(&pub_arg, 0, sizeof(pub_arg));
    pub_arg.shm = cfg->shm;
    pub_arg.worker_index = cfg->worker_index;
    pub_arg.local_acc = local_acc;
    pub_arg.acc_mutex = &acc_mutex;
    pub_arg.pub_mutex = &pub_mutex;
    pub_arg.pub_cond = &pub_cond;
    pub_arg.pub_stop = &pub_stop;
    pub_arg.start_ts = start_ts;

    pthread_t pub_thread;
    pthread_create(&pub_thread, NULL, publisher_thread_main, &pub_arg);

    int fd = open(cfg->filepath, O_RDONLY);
    if (fd < 0) {
        send_pipe_msg(cfg->status_pipe_fd, cfg->worker_index, MSG_ERROR, "No se pudo abrir el archivo");
        buffer_close(buf);
        for (int i = 0; i < n_threads; i++) {
            pthread_join(threads[i], NULL);
        }
        pthread_mutex_lock(&pub_mutex);
        pub_stop = true;
        pthread_cond_signal(&pub_cond);
        pthread_mutex_unlock(&pub_mutex);
        pthread_join(pub_thread, NULL);

        publish_snapshot_to_shm(cfg->shm, cfg->worker_index, local_acc, &start_ts, false, true);

        free(threads);
        free(targs);
        pthread_cond_destroy(&pub_cond);
        pthread_mutex_destroy(&pub_mutex);
        pthread_mutex_destroy(&acc_mutex);
        buffer_destroy(buf);
        free(buf);
        free(local_acc);
        if (sig_pipe_fds[0] >= 0) close(sig_pipe_fds[0]);
        if (sig_pipe_fds[1] >= 0) close(sig_pipe_fds[1]);
        return -1;
    }

    struct stat st;
    fstat(fd, &st);
    ino_t current_ino = st.st_ino;
    off_t offset = 0;
    char carry[MAX_LINE_LEN];
    size_t carry_len = 0;

    if (st.st_size > 0) {
        if (cfg->mode == MODE_LOTE) {
            read_range_mmap(fd, 0, (size_t)st.st_size, buf, carry, &carry_len);
        }
        /* Modo vivo: NO se lee lo que ya existe, solo lo que se escriba despues */
        offset = st.st_size;
    }

    if (cfg->mode == MODE_VIVO && !worker_stop) {
        int inot_fd = inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
        int file_wd = -1;
        int dir_wd = -1;

        char path_copy[512];
        snprintf(path_copy, sizeof(path_copy), "%s", cfg->filepath);
        const char *dir_path = dirname(path_copy);

        if (inot_fd >= 0) {
            dir_wd = inotify_add_watch(inot_fd, dir_path, IN_CREATE | IN_MOVED_TO | IN_MODIFY);
            file_wd = inotify_add_watch(inot_fd, cfg->filepath,
                                        IN_MODIFY | IN_MOVE_SELF | IN_DELETE_SELF | IN_ATTRIB);
        }

        while (!worker_stop) {
            struct pollfd pfds[2];
            nfds_t nfds = 0;
            if (inot_fd >= 0) {
                pfds[nfds].fd = inot_fd;
                pfds[nfds].events = POLLIN;
                pfds[nfds].revents = 0;
                nfds++;
            }
            if (sig_pipe_fds[0] >= 0) {
                pfds[nfds].fd = sig_pipe_fds[0];
                pfds[nfds].events = POLLIN;
                pfds[nfds].revents = 0;
                nfds++;
            }

            int pr = poll(pfds, nfds, 1000);
            if (pr < 0 && errno == EINTR) {
                continue;
            }
            if (worker_stop) {
                break;
            }
            if (inot_fd >= 0) {
                drain_inotify_events(inot_fd);
            }

            /* 1. Leer cualquier dato nuevo en el fd actual antes de comprobar rotación */
            struct stat fd_st;
            if (fstat(fd, &fd_st) == 0) {
                if (fd_st.st_size < offset) {
                    offset = 0;
                    carry_len = 0;
                } else if (fd_st.st_size > offset) {
                    read_range_fd(fd, offset, (size_t)(fd_st.st_size - offset), buf, carry, &carry_len);
                    offset = fd_st.st_size;
                }
            }

            /* 2. Comprobar si el archivo en disco cambió de inodo (rotación) */
            struct stat path_st;
            if (stat(cfg->filepath, &path_st) == 0 && path_st.st_ino != current_ino) {
                /* Vaciar remanente final del archivo rotado */
                if (fstat(fd, &fd_st) == 0 && fd_st.st_size > offset) {
                    read_range_fd(fd, offset, (size_t)(fd_st.st_size - offset), buf, carry, &carry_len);
                }
                if (carry_len > 0) {
                    carry[carry_len] = '\0';
                    buffer_push(buf, carry);
                    carry_len = 0;
                }

                int new_fd = open(cfg->filepath, O_RDONLY);
                if (new_fd >= 0) {
                    close(fd);
                    fd = new_fd;
                    fstat(fd, &st);
                    current_ino = st.st_ino;
                    offset = 0;

                    if (inot_fd >= 0) {
                        if (file_wd >= 0) {
                            inotify_rm_watch(inot_fd, file_wd);
                        }
                        file_wd = inotify_add_watch(inot_fd, cfg->filepath,
                                                    IN_MODIFY | IN_MOVE_SELF | IN_DELETE_SELF | IN_ATTRIB);
                    }

                    send_pipe_msg(cfg->status_pipe_fd, cfg->worker_index, MSG_ROTATED, cfg->filepath);

                    /* Leer líneas que ya se hayan escrito en el archivo nuevo */
                    if (st.st_size > 0) {
                        read_range_fd(fd, 0, (size_t)st.st_size, buf, carry, &carry_len);
                        offset = st.st_size;
                    }
                }
            }
        }

        if (inot_fd >= 0) {
            if (file_wd >= 0) inotify_rm_watch(inot_fd, file_wd);
            if (dir_wd >= 0) inotify_rm_watch(inot_fd, dir_wd);
            close(inot_fd);
        }
    }

    if (carry_len > 0) {
        carry[carry_len] = '\0';
        buffer_push(buf, carry);
        carry_len = 0;
    }

    close(fd);
    buffer_close(buf);

    for (int i = 0; i < n_threads; i++) {
        pthread_join(threads[i], NULL);
    }

    pthread_mutex_lock(&pub_mutex);
    pub_stop = true;
    pthread_cond_signal(&pub_cond);
    pthread_mutex_unlock(&pub_mutex);
    pthread_join(pub_thread, NULL);

    /* Publicación final garantizada con todos los parseadores ya unidos */
    pthread_mutex_lock(&acc_mutex);
    publish_snapshot_to_shm(cfg->shm, cfg->worker_index, local_acc, &start_ts, false, false);
    pthread_mutex_unlock(&acc_mutex);

    free(threads);
    free(targs);
    pthread_cond_destroy(&pub_cond);
    pthread_mutex_destroy(&pub_mutex);
    pthread_mutex_destroy(&acc_mutex);
    buffer_destroy(buf);
    free(buf);
    free(local_acc);
    if (sig_pipe_fds[0] >= 0) close(sig_pipe_fds[0]);
    if (sig_pipe_fds[1] >= 0) close(sig_pipe_fds[1]);
    return 0;
}
