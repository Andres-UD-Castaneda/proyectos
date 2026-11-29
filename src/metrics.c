#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "metrics.h"

void metrics_shm_init(SharedMemoryData *shm, int num_workers) {
    if (!shm) {
        return;
    }
    memset(shm, 0, sizeof(*shm));
    if (sem_init(&shm->mutex, 1, 1) != 0) {
        perror("sem_init en metrics_shm_init");
    }
    if (num_workers < 0) {
        num_workers = 0;
    }
    if (num_workers > MAX_FILES) {
        num_workers = MAX_FILES;
    }
    shm->num_workers = num_workers;
}

void metrics_shm_destroy(SharedMemoryData *shm) {
    if (!shm) {
        return;
    }
    if (sem_destroy(&shm->mutex) != 0) {
        perror("sem_destroy en metrics_shm_destroy");
    }
}

void metrics_worker_reset(WorkerMetrics *wm, pid_t pid, const char *filename, bool active) {
    if (!wm) {
        return;
    }
    memset(wm, 0, sizeof(*wm));
    wm->pid = pid;
    wm->active = active;
    wm->crashed = false;
    if (filename) {
        snprintf(wm->filename, sizeof(wm->filename), "%s", filename);
    }
}

static void upsert_stat_item_agg(StatItem *arr, int *count, const char *key,
                                 uint64_t add_count, uint64_t add_timed, double add_time) {
    if (!arr || !count || !key || key[0] == '\0' || add_count == 0) {
        return;
    }

    for (int i = 0; i < *count; i++) {
        if (strcmp(arr[i].key, key) == 0) {
            arr[i].count += add_count;
            arr[i].timed_count += add_timed;
            arr[i].total_time += add_time;
            return;
        }
    }

    if (*count < MAX_TRACKED_ITEMS) {
        int idx = (*count)++;
        snprintf(arr[idx].key, sizeof(arr[idx].key), "%s", key);
        arr[idx].count = add_count;
        arr[idx].timed_count = add_timed;
        arr[idx].total_time = add_time;
    }
}

static void upsert_stat_item(StatItem *arr, int *count, const char *key, double resp_time) {
    uint64_t has_time = (resp_time >= 0.0) ? 1 : 0;
    double add_time = has_time ? resp_time : 0.0;
    upsert_stat_item_agg(arr, count, key, 1, has_time, add_time);
}

void metrics_record_entry(WorkerMetrics *wm, const LogEntry *entry) {
    if (!wm || !entry) {
        return;
    }

    if (!entry->valid) {
        wm->malformed_lines++;
        return;
    }

    wm->total_requests++;
    wm->bytes_transferred += entry->bytes;

    if (entry->status_code >= 200 && entry->status_code < 300) {
        wm->status_2xx++;
    } else if (entry->status_code >= 300 && entry->status_code < 400) {
        wm->status_3xx++;
    } else if (entry->status_code >= 400 && entry->status_code < 500) {
        wm->status_4xx++;
    } else if (entry->status_code >= 500 && entry->status_code < 600) {
        wm->status_5xx++;
    }

    upsert_stat_item(wm->ips, &wm->ip_count, entry->ip, entry->response_time);
    upsert_stat_item(wm->urls, &wm->url_count, entry->url, entry->response_time);
}

void metrics_merge_worker(WorkerMetrics *dst, const WorkerMetrics *src) {
    if (!dst || !src) {
        return;
    }

    dst->total_requests += src->total_requests;
    dst->malformed_lines += src->malformed_lines;
    dst->bytes_transferred += src->bytes_transferred;
    dst->status_2xx += src->status_2xx;
    dst->status_3xx += src->status_3xx;
    dst->status_4xx += src->status_4xx;
    dst->status_5xx += src->status_5xx;

    for (int i = 0; i < src->ip_count; i++) {
        upsert_stat_item_agg(dst->ips, &dst->ip_count, src->ips[i].key,
                             src->ips[i].count, src->ips[i].timed_count, src->ips[i].total_time);
    }

    for (int i = 0; i < src->url_count; i++) {
        upsert_stat_item_agg(dst->urls, &dst->url_count, src->urls[i].key,
                             src->urls[i].count, src->urls[i].timed_count, src->urls[i].total_time);
    }
}

static int cmp_stat_desc(const void *a, const void *b) {
    const StatItem *sa = (const StatItem *)a;
    const StatItem *sb = (const StatItem *)b;
    if (sb->count > sa->count) {
        return 1;
    }
    if (sb->count < sa->count) {
        return -1;
    }
    return strcmp(sa->key, sb->key);
}

static int cmp_stat_slowest_desc(const void *a, const void *b) {
    const StatItem *sa = (const StatItem *)a;
    const StatItem *sb = (const StatItem *)b;
    double avg_a = (sa->timed_count > 0) ? (sa->total_time / (double)sa->timed_count) : -1.0;
    double avg_b = (sb->timed_count > 0) ? (sb->total_time / (double)sb->timed_count) : -1.0;
    if (avg_b > avg_a) {
        return 1;
    }
    if (avg_b < avg_a) {
        return -1;
    }
    return strcmp(sa->key, sb->key);
}

int metrics_top_items(const StatItem *items, int count, StatItem *out_top, int max_top) {
    if (!items || !out_top || count <= 0 || max_top <= 0) {
        return 0;
    }

    int n = (count < MAX_TRACKED_ITEMS) ? count : MAX_TRACKED_ITEMS;
    StatItem *copy = malloc((size_t)n * sizeof(StatItem));
    if (!copy) {
        return 0;
    }

    memcpy(copy, items, (size_t)n * sizeof(StatItem));
    qsort(copy, (size_t)n, sizeof(StatItem), cmp_stat_desc);

    int out_n = (n < max_top) ? n : max_top;
    memcpy(out_top, copy, (size_t)out_n * sizeof(StatItem));
    free(copy);
    return out_n;
}

int metrics_top_slowest_urls(const StatItem *items, int count, StatItem *out_top, int max_top) {
    if (!items || !out_top || count <= 0 || max_top <= 0) {
        return 0;
    }

    int n = (count < MAX_TRACKED_ITEMS) ? count : MAX_TRACKED_ITEMS;
    StatItem *filtered = malloc((size_t)n * sizeof(StatItem));
    if (!filtered) {
        return 0;
    }

    int valid_n = 0;
    for (int i = 0; i < n; i++) {
        if (items[i].key[0] != '\0' && items[i].timed_count > 0) {
            filtered[valid_n++] = items[i];
        }
    }

    if (valid_n == 0) {
        free(filtered);
        return 0;
    }

    qsort(filtered, (size_t)valid_n, sizeof(StatItem), cmp_stat_slowest_desc);

    int out_n = (valid_n < max_top) ? valid_n : max_top;
    memcpy(out_top, filtered, (size_t)out_n * sizeof(StatItem));
    free(filtered);
    return out_n;
}

uint64_t metrics_read_vm_rss_kb(void) {
    FILE *fp = fopen("/proc/self/status", "r");
    if (!fp) {
        return 0;
    }
    char line[256];
    uint64_t rss_kb = 0;
    while (fgets(line, sizeof(line), fp)) {
        if (strncmp(line, "VmRSS:", 6) == 0) {
            unsigned long long val = 0;
            if (sscanf(line + 6, "%llu", &val) == 1) {
                rss_kb = (uint64_t)val;
            }
            break;
        }
    }
    fclose(fp);
    return rss_kb;
}

int metrics_export_csv(const SharedMemoryData *shm, const char *csv_path) {
    if (!shm || !csv_path || csv_path[0] == '\0') {
        return -1;
    }

    SharedMemoryData *mutable_shm = (SharedMemoryData *)shm;
    while (sem_wait(&mutable_shm->mutex) != 0) {
        if (errno != EINTR) {
            perror("sem_wait en metrics_export_csv");
            return -1;
        }
    }

    FILE *fp = fopen(csv_path, "w");
    if (!fp) {
        perror("fopen en metrics_export_csv");
        sem_post(&mutable_shm->mutex);
        return -1;
    }

    fprintf(fp,
            "worker_idx,pid,active,crashed,filename,total_requests,malformed_lines,"
            "bytes_transferred,status_2xx,status_3xx,status_4xx,status_5xx,"
            "elapsed_seconds,rps,vm_rss_kb\n");

    for (int i = 0; i < shm->num_workers; i++) {
        const WorkerMetrics *wm = &shm->workers[i];
        double rps = (wm->elapsed_seconds > 0.001)
                         ? ((double)wm->total_requests / wm->elapsed_seconds)
                         : 0.0;
        fprintf(fp,
                "%d,%d,%d,%d,\"%s\",%llu,%llu,%llu,%llu,%llu,%llu,%llu,%.3f,%.2f,%llu\n",
                i,
                (int)wm->pid,
                wm->active ? 1 : 0,
                wm->crashed ? 1 : 0,
                wm->filename,
                (unsigned long long)wm->total_requests,
                (unsigned long long)wm->malformed_lines,
                (unsigned long long)wm->bytes_transferred,
                (unsigned long long)wm->status_2xx,
                (unsigned long long)wm->status_3xx,
                (unsigned long long)wm->status_4xx,
                (unsigned long long)wm->status_5xx,
                wm->elapsed_seconds,
                rps,
                (unsigned long long)wm->vm_rss_kb);
    }

    fclose(fp);
    sem_post(&mutable_shm->mutex);
    return 0;
}
