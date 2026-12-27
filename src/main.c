/* ============================================================================
 * Sakarya Üniversitesi - İşletim Sistemleri Dönem Projesi
 * main.c - Ana akış ve ortak senkronizasyon yardımcıları
 *
 * Kullanım:
 *   ./producer_consumer <config_dosyasi> [--deadlock] [--log <log_dosyasi>]
 *
 *   --deadlock : Deney 3 - hibrit thread'ler kilitleri zıt sırada (tut-ve-bekle)
 *                alır. Deadlock gözlemi için config'de zıt yönlü iki hibrit
 *                tanımlanmalıdır (ör. A>C3>B ve B>C4>A).
 *   --log      : Loglar terminale ek olarak bu dosyaya da yazılır.
 *
 * Akış:
 *   1) Argümanları oku, loglamayı başlat, config dosyasını ayrıştır (config_parse).
 *   2) A ve B tamponlarını, metrikleri ve iş parçacıklarını başlat.
 *   3) t saniye bekle (her saniye tampon doluluklarını logla; Ctrl+C erken durdurur).
 *   4) Durdurma bayrağını kaldır, tamponları kapat, tüm thread'leri pthread_join ile bekle.
 *   5) Performans metriklerini (throughput, ortalama bekleme, bloke süresi) özetle.
 * ============================================================================ */
#define _GNU_SOURCE

#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "deadlock.h"
#include "threads.h"

/* Sinyal yakalayıcının erişebilmesi için kontrol yapısı global tutulur */
static SimulationControl g_ctrl;

/* ============================================================================
 * Ortak zaman yardımcıları
 * ============================================================================ */

double sim_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1000000.0;
}

/* Şu andan itibaren ms milisaniye sonrası için CLOCK_REALTIME mutlak zaman
 * üretir (sem_timedwait ve pthread_mutex_timedlock mutlak zaman ister) */
static struct timespec abs_timeout_after_ms(int ms) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec  += ms / 1000;
    ts.tv_nsec += (long)(ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec  += 1;
        ts.tv_nsec -= 1000000000L;
    }
    return ts;
}

static double timespec_to_ms(const struct timespec *ts) {
    return (double)ts->tv_sec * 1000.0 + (double)ts->tv_nsec / 1000000.0;
}

int sim_should_stop(const SimulationControl *ctrl) {
    if (atomic_load(&((SimulationControl *)ctrl)->stop_requested)) {
        return 1;
    }
    /* Süre doldu mu? (main gecikse bile thread'ler kendi başına durur) */
    return sim_now_ms() >= timespec_to_ms(&ctrl->deadline);
}

void sim_request_stop(SimulationControl *ctrl) {
    atomic_store(&ctrl->stop_requested, 1);
}

int sim_sleep_ms(const SimulationControl *ctrl, int ms) {
    double end;

    if (ms <= 0) {
        return sim_should_stop(ctrl) ? -1 : 0;
    }

    /* usleep'i küçük dilimlerle çağır: hem 1 sn üstü değerlerde güvenli,
     * hem de durdurma bayrağına en geç SLEEP_SLICE_MS içinde tepki verir */
    end = sim_now_ms() + (double)ms;
    for (;;) {
        double remaining = end - sim_now_ms();
        int slice;

        if (remaining <= 0.0) {
            return 0;
        }
        if (sim_should_stop(ctrl)) {
            return -1;
        }
        slice = (remaining < SLEEP_SLICE_MS) ? (int)remaining : SLEEP_SLICE_MS;
        if (slice < 1) {
            slice = 1;
        }
        usleep((useconds_t)slice * 1000U);
    }
}

/* ============================================================================
 * Ortak senkronizasyon yardımcıları
 * ============================================================================ */

int sync_wait_semaphore(ThreadArgs *args, Buffer *buf, int wait_for_space) {
    const char *tid = args->cfg->id;
    sem_t *sem      = wait_for_space ? &buf->empty : &buf->full;
    ResourceKind res = wait_for_space ? RES_EMPTY_SLOT : RES_FULL_SLOT;
    double start, waited;

    if (sim_should_stop(args->ctrl)) {
        return -1;
    }

    /* Hızlı yol: beklemeden yuva alınabiliyorsa bekleme sayılmaz */
    if (sem_trywait(sem) == 0) {
        deadlock_on_acquire(args->cfg, buf, res);
        goto acquired;
    }
    if (errno != EAGAIN && errno != EINTR) {
        LOG_ERROR(tid, "sem_trywait hatasi: %s", strerror(errno));
        return -1;
    }

    LOG_INFO(tid, "Buffer %c %s, bekleniyor...", buf->name,
             wait_for_space ? "DOLU (bos yuva yok)" : "BOS (veri yok)");

    /* Yavaş yol: periyodik zaman aşımlı bekleme -> durdurma bayrağına duyarlı */
    start = sim_now_ms();
    deadlock_on_wait(args->cfg, buf, res);
    for (;;) {
        struct timespec ts;

        if (sim_should_stop(args->ctrl)) {
            waited = sim_now_ms() - start;
            args->stats.wait_events++;
            args->stats.wait_time_ms += waited;
            metrics_record_wait(args->metrics, (BufferId)buf->name, wait_for_space, waited);
            deadlock_on_cancel(args->cfg);
            return -1;
        }

        ts = abs_timeout_after_ms(SEM_POLL_INTERVAL_MS);
        if (sem_timedwait(sem, &ts) == 0) {
            break;
        }
        if (errno != ETIMEDOUT && errno != EINTR) {
            LOG_ERROR(tid, "sem_timedwait hatasi: %s", strerror(errno));
            deadlock_on_cancel(args->cfg);
            return -1;
        }
    }

    waited = sim_now_ms() - start;
    deadlock_on_acquire(args->cfg, buf, res);
    args->stats.wait_events++;
    args->stats.wait_time_ms += waited;
    metrics_record_wait(args->metrics, (BufferId)buf->name, wait_for_space, waited);
    LOG_INFO(tid, "Buffer %c beklemesi bitti (%.1f ms)", buf->name, waited);

acquired:
    /* Kapanış sırasında (buffer_shutdown'ın zincirleme sem_post'u ile) uyanmış
     * olabiliriz: yuvayı geri verip zinciri sürdür ve çık */
    if (sim_should_stop(args->ctrl)) {
        sem_post(sem);
        return -1;
    }
    return 0;
}

int sync_lock_buffer(ThreadArgs *args, Buffer *buf, const Buffer *held) {
    const char *tid = args->cfg->id;
    double start, blocked;
    int warned = 0;
    int rc;

    LOG_INFO(tid, "Buffer %c kilidi isteniyor", buf->name);

    /* Hızlı yol: kilit boştaysa bloke olmadan al */
    rc = pthread_mutex_trylock(&buf->mutex);
    if (rc == 0) {
        deadlock_on_acquire(args->cfg, buf, RES_LOCK);
        LOG_INFO(tid, "Buffer %c kilidi alindi", buf->name);
        return 0;
    }
    if (rc != EBUSY) {
        LOG_ERROR(tid, "pthread_mutex_trylock hatasi: %s", strerror(rc));
        return -1;
    }

    /* Yavaş yol: kilit başka bir thread'de -> bloke olduk, süreyi ölç */
    start = sim_now_ms();
    deadlock_on_wait(args->cfg, buf, RES_LOCK);
    for (;;) {
        struct timespec ts;
        double elapsed;

        if (sim_should_stop(args->ctrl)) {
            blocked = sim_now_ms() - start;
            args->stats.block_events++;
            args->stats.block_time_ms += blocked;
            LOG_INFO(tid, "Buffer %c kilit beklemesi durdurma nedeniyle iptal edildi (%.1f ms)",
                     buf->name, blocked);
            deadlock_on_cancel(args->cfg);
            return -1;
        }

        ts = abs_timeout_after_ms(LOCK_POLL_INTERVAL_MS);
        rc = pthread_mutex_timedlock(&buf->mutex, &ts);
        if (rc == 0) {
            break;
        }
        if (rc != ETIMEDOUT && rc != EINTR) {
            LOG_ERROR(tid, "pthread_mutex_timedlock hatasi: %s", strerror(rc));
            deadlock_on_cancel(args->cfg);
            return -1;
        }

        /* Tut-ve-bekle durumunda uzun süreli bloke => deadlock şüphesi */
        elapsed = sim_now_ms() - start;
        if (!warned && held != NULL && elapsed >= DEADLOCK_DETECT_MS) {
            LOG_WARN(tid, "!!! DEADLOCK SUPHESI: Buffer %c kilidini TUTARKEN Buffer %c kilidini "
                          "%.0f ms'dir bekliyor (dongusel bekleme)",
                     held->name, buf->name, elapsed);
            args->stats.deadlock_suspicions++;
            warned = 1;
        }
    }

    blocked = sim_now_ms() - start;
    deadlock_on_acquire(args->cfg, buf, RES_LOCK);
    args->stats.block_events++;
    args->stats.block_time_ms += blocked;
    LOG_INFO(tid, "Buffer %c kilidi alindi (%.1f ms bloke kalindi)", buf->name, blocked);
    return 0;
}

void sync_unlock_buffer(ThreadArgs *args, Buffer *buf) {
    deadlock_on_release(args->cfg, buf);
    pthread_mutex_unlock(&buf->mutex);
    LOG_INFO(args->cfg->id, "Buffer %c kilidi birakildi", buf->name);
}

void buffer_put_locked(Buffer *buf, int item) {
    buf->data[buf->in] = item;
    buf->in = (buf->in + 1) % buf->capacity;
    buf->count++;
}

int buffer_take_locked(Buffer *buf) {
    int item = buf->data[buf->out];
    buf->out = (buf->out + 1) % buf->capacity;
    buf->count--;
    return item;
}

/* ============================================================================
 * Yardımcı fonksiyonlar (yalnızca main.c)
 * ============================================================================ */

/* Ctrl+C (SIGINT) / SIGTERM: simülasyonu erken ama temiz şekilde bitir */
static void on_signal(int signo) {
    (void)signo;
    sim_request_stop(&g_ctrl);   /* atomic_store: kilitsiz ve sinyal güvenli */
}

static void print_usage(const char *prog) {
    fprintf(stderr, "Kullanim: %s <config_dosyasi> [--deadlock] [--log <log_dosyasi>]\n", prog);
}

static const char *type_name(ThreadType type) {
    switch (type) {
        case THREAD_PRODUCER: return "URETICI";
        case THREAD_CONSUMER: return "TUKETICI";
        case THREAD_HYBRID:   return "HIBRIT";
        default:              return "?";
    }
}

static Buffer *select_buffer(BufferId id, Buffer *a, Buffer *b) {
    if (id == BUFFER_A) return a;
    if (id == BUFFER_B) return b;
    return NULL;
}

/* Thread tanımlarının çalıştırılabilir olduğunu doğrular */
static int validate_threads(const SystemConfig *cfg) {
    size_t i;
    int producers = 0;

    if (cfg->thread_count == 0) {
        fprintf(stderr, "Hata: config dosyasinda hic thread tanimi yok.\n");
        return -1;
    }

    for (i = 0; i < cfg->thread_count; i++) {
        const ThreadConfig *t = &cfg->threads[i];

        switch (t->type) {
            case THREAD_PRODUCER:
                producers++;
                if (t->output_buffer == BUFFER_NONE) {
                    fprintf(stderr, "Hata: %s ureticisinin hedef tamponu yok.\n", t->id);
                    return -1;
                }
                break;
            case THREAD_CONSUMER:
                if (t->input_buffer == BUFFER_NONE) {
                    fprintf(stderr, "Hata: %s tuketicisinin kaynak tamponu yok.\n", t->id);
                    return -1;
                }
                break;
            case THREAD_HYBRID:
                if (t->input_buffer == BUFFER_NONE || t->output_buffer == BUFFER_NONE) {
                    fprintf(stderr, "Hata: %s hibritinin giris/cikis tamponu eksik.\n", t->id);
                    return -1;
                }
                /* Aynı tampona okuyup yazmak, deadlock modunda aynı (özyinelemesiz)
                 * mutex'i iki kez kilitlemek demektir => kendi kendine kilitlenme */
                if (t->input_buffer == t->output_buffer) {
                    fprintf(stderr, "Hata: %s hibritinin giris ve cikis tamponu ayni olamaz.\n",
                            t->id);
                    return -1;
                }
                break;
            default:
                fprintf(stderr, "Hata: %s icin gecersiz thread turu.\n", t->id);
                return -1;
        }
    }

    if (producers == 0) {
        fprintf(stderr, "Uyari: hic uretici yok, tuketiciler surekli bos tampon bekleyecek.\n");
    }
    return 0;
}

/* Simülasyon sonu performans özeti */
static void print_performance_summary(const SystemConfig *cfg, ThreadArgs *targs,
                                      size_t started, SimulationMetrics *metrics,
                                      Buffer *buf_a, Buffer *buf_b) {
    ThreadStats total;
    double elapsed_sec;
    double thread_time_ms;
    long long total_ops;
    size_t i;

    memset(&total, 0, sizeof(total));

    elapsed_sec = (timespec_to_ms(&metrics->end_time) - timespec_to_ms(&metrics->start_time))
                  / 1000.0;
    if (elapsed_sec <= 0.0) {
        elapsed_sec = 1e-9;
    }

    printf("\n========================= THREAD BAZLI ISTATISTIKLER =========================\n");
    printf("%-6s %-9s %8s %8s %8s %7s %11s %7s %11s %4s\n",
           "ID", "TUR", "URETIM", "TUKETIM", "AKTARIM", "BEKLEME", "BEKLEME(ms)",
           "BLOKE", "BLOKE(ms)", "DL");
    printf("------------------------------------------------------------------------------\n");

    for (i = 0; i < started; i++) {
        const ThreadStats *s = &targs[i].stats;

        printf("%-6s %-9s %8lld %8lld %8lld %7lld %11.1f %7lld %11.1f %4lld\n",
               targs[i].cfg->id, type_name(targs[i].cfg->type),
               s->produced, s->consumed, s->transferred,
               s->wait_events, s->wait_time_ms,
               s->block_events, s->block_time_ms,
               s->deadlock_suspicions);

        total.produced            += s->produced;
        total.consumed            += s->consumed;
        total.transferred         += s->transferred;
        total.dropped             += s->dropped;
        total.wait_events         += s->wait_events;
        total.wait_time_ms        += s->wait_time_ms;
        total.block_events        += s->block_events;
        total.block_time_ms       += s->block_time_ms;
        total.deadlock_suspicions += s->deadlock_suspicions;
    }
    printf("------------------------------------------------------------------------------\n");
    printf("%-6s %-9s %8lld %8lld %8lld %7lld %11.1f %7lld %11.1f %4lld\n",
           "TOPLAM", "", total.produced, total.consumed, total.transferred,
           total.wait_events, total.wait_time_ms,
           total.block_events, total.block_time_ms, total.deadlock_suspicions);

    /* Tamamlanan toplam tampon işlemi: her üretim, tüketim ve hibrit aktarım */
    total_ops = total.produced + total.consumed + total.transferred;
    /* Tüm thread'lerin toplam yaşam süresi (bloke oranı için payda) */
    thread_time_ms = elapsed_sec * 1000.0 * (double)started;

    printf("\n========================== PERFORMANS OZETI ==========================\n");
    printf("Mod                          : %s\n",
           g_ctrl.deadlock_mode ? "DEADLOCK DENEYI (zit sirali kilit)" : "NORMAL");
    printf("Hedef / gercek sure          : %d sn / %.3f sn\n", cfg->duration_sec, elapsed_sec);
    printf("Thread sayisi                : %zu\n", started);
    printf("----------------------------------------------------------------------\n");
    printf("THROUGHPUT\n");
    printf("  Uretim hizi                : %.2f oge/sn (%lld oge)\n",
           (double)total.produced / elapsed_sec, total.produced);
    printf("  Tuketim hizi (sistem cikisi): %.2f oge/sn (%lld oge, hibritler dahil)\n",
           (double)total.consumed / elapsed_sec, total.consumed);
    printf("  Hibrit aktarim hizi        : %.2f oge/sn (%lld oge)\n",
           (double)total.transferred / elapsed_sec, total.transferred);
    printf("  Toplam islem hizi          : %.2f islem/sn\n", (double)total_ops / elapsed_sec);
    printf("----------------------------------------------------------------------\n");
    printf("BEKLEME (tampon dolu/bos -> semafor)\n");
    printf("  Toplam bekleme suresi      : %.1f ms (%lld bekleme olayi)\n",
           total.wait_time_ms, total.wait_events);
    printf("  Ortalama bekleme (olay)    : %.3f ms\n",
           total.wait_events ? total.wait_time_ms / (double)total.wait_events : 0.0);
    printf("  Ortalama bekleme (islem)   : %.3f ms\n",
           total_ops ? total.wait_time_ms / (double)total_ops : 0.0);
    printf("----------------------------------------------------------------------\n");
    printf("BLOKE OLMA (mutex cekismesi)\n");
    printf("  Toplam bloke suresi        : %.1f ms (%lld bloke olayi)\n",
           total.block_time_ms, total.block_events);
    printf("  Ortalama bloke (olay)      : %.3f ms\n",
           total.block_events ? total.block_time_ms / (double)total.block_events : 0.0);
    printf("  Bekleme+bloke / thread suresi: %%%.2f\n",
           thread_time_ms > 0.0
               ? 100.0 * (total.wait_time_ms + total.block_time_ms) / thread_time_ms : 0.0);
    printf("----------------------------------------------------------------------\n");
    printf("Son doluluk                  : A = %d/%d, B = %d/%d\n",
           buffer_get_count(buf_a), buf_a->capacity,
           buffer_get_count(buf_b), buf_b->capacity);
    printf("Kapanista birakilan oge      : %lld\n", total.dropped);
    if (total.deadlock_suspicions > 0) {
        printf("DEADLOCK                     : TESPIT EDILDI (%lld thread dongusel beklemede kaldi)\n",
               total.deadlock_suspicions);
    } else {
        printf("DEADLOCK                     : tespit edilmedi\n");
    }
    printf("======================================================================\n");
}

/* ============================================================================
 * main
 * ============================================================================ */
int main(int argc, char *argv[]) {
    const char *config_path = NULL;
    const char *log_path    = NULL;
    SystemConfig cfg;
    SimulationMetrics metrics;
    Buffer buf_a, buf_b;
    pthread_t *tids  = NULL;
    ThreadArgs *targs = NULL;
    size_t started = 0;
    size_t i;
    int exit_code = EXIT_SUCCESS;
    int deadlock_mode = 0;
    struct sigaction sa;
    double end_ms, next_status_ms;

    /* ---------------- 1) Komut satırı argümanları ---------------- */
    for (i = 1; i < (size_t)argc; i++) {
        if (strcmp(argv[i], "--deadlock") == 0 || strcmp(argv[i], "-d") == 0) {
            deadlock_mode = 1;
        } else if (strcmp(argv[i], "--log") == 0 && i + 1 < (size_t)argc) {
            log_path = argv[++i];
        } else if (argv[i][0] == '-') {
            print_usage(argv[0]);
            return EXIT_FAILURE;
        } else if (config_path == NULL) {
            config_path = argv[i];
        } else {
            print_usage(argv[0]);
            return EXIT_FAILURE;
        }
    }
    if (config_path == NULL) {
        print_usage(argv[0]);
        return EXIT_FAILURE;
    }

    if (log_init(log_path) != 0) {
        fprintf(stderr, "Hata: log dosyasi acilamadi: %s\n", log_path);
        return EXIT_FAILURE;
    }

    /* ---------------- 2) Config ayrıştırma ---------------- */
    config_init(&cfg);
    if (config_parse(config_path, &cfg) != 0) {
        fprintf(stderr, "Hata: config dosyasi okunamadi veya gecersiz: %s\n", config_path);
        log_destroy();
        return EXIT_FAILURE;
    }
    config_print(&cfg);

    if (validate_threads(&cfg) != 0) {
        config_free(&cfg);
        log_destroy();
        return EXIT_FAILURE;
    }

    /* ---------------- 3) Tamponlar ve metrikler ---------------- */
    if (buffer_init(&buf_a, cfg.buffer_a_size, 'A') != 0) {
        fprintf(stderr, "Hata: Buffer A baslatilamadi.\n");
        config_free(&cfg);
        log_destroy();
        return EXIT_FAILURE;
    }
    if (buffer_init(&buf_b, cfg.buffer_b_size, 'B') != 0) {
        fprintf(stderr, "Hata: Buffer B baslatilamadi.\n");
        buffer_destroy(&buf_a);
        config_free(&cfg);
        log_destroy();
        return EXIT_FAILURE;
    }
    if (metrics_init(&metrics) != 0) {
        fprintf(stderr, "Hata: metrikler baslatilamadi.\n");
        buffer_destroy(&buf_b);
        buffer_destroy(&buf_a);
        config_free(&cfg);
        log_destroy();
        return EXIT_FAILURE;
    }

    tids  = (pthread_t *)calloc(cfg.thread_count, sizeof(pthread_t));
    targs = (ThreadArgs *)calloc(cfg.thread_count, sizeof(ThreadArgs));
    if (tids == NULL || targs == NULL) {
        fprintf(stderr, "Hata: bellek ayrilamadi.\n");
        exit_code = EXIT_FAILURE;
        goto cleanup;
    }

    /* ---------------- 4) Kontrol yapısı ve sinyaller ---------------- */
    atomic_store(&g_ctrl.stop_requested, 0);
    g_ctrl.deadlock_mode = deadlock_mode;
    clock_gettime(CLOCK_MONOTONIC, &g_ctrl.deadline);
    g_ctrl.deadline.tv_sec += cfg.duration_sec;
    end_ms = timespec_to_ms(&g_ctrl.deadline);

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    LOG_INFO("MAIN", "Simulasyon basliyor: %zu thread, %d sn, mod: %s",
             cfg.thread_count, cfg.duration_sec, deadlock_mode ? "DEADLOCK" : "NORMAL");

    if (deadlock_start(&cfg, &g_ctrl) != 0) {
        fprintf(stderr, "Hata: deadlock izleyicisi baslatilamadi.\n");
        exit_code = EXIT_FAILURE;
        goto cleanup;
    }

    /* ---------------- 5) İş parçacıklarını başlat ---------------- */
    metrics_start(&metrics);
    for (i = 0; i < cfg.thread_count; i++) {
        ThreadArgs *a = &targs[i];
        void *(*entry)(void *);
        int rc;

        a->cfg     = &cfg.threads[i];
        a->in_buf  = select_buffer(a->cfg->input_buffer, &buf_a, &buf_b);
        a->out_buf = select_buffer(a->cfg->output_buffer, &buf_a, &buf_b);
        a->metrics = &metrics;
        a->ctrl    = &g_ctrl;
        a->seed    = (unsigned int)time(NULL) ^ (unsigned int)getpid()
                     ^ (unsigned int)((i + 1) * 7919U);

        entry = (a->cfg->type == THREAD_PRODUCER) ? producer_thread : consumer_thread;

        rc = pthread_create(&tids[i], NULL, entry, a);
        if (rc != 0) {
            LOG_ERROR("MAIN", "%s icin pthread_create basarisiz: %s", a->cfg->id, strerror(rc));
            exit_code = EXIT_FAILURE;
            sim_request_stop(&g_ctrl);   /* Başlatılmış olanları da durdur */
            break;
        }
        started++;
    }

    /* ---------------- 6) t saniye boyunca bekle ---------------- */
    next_status_ms = sim_now_ms() + 1000.0;
    while (!atomic_load(&g_ctrl.stop_requested) && sim_now_ms() < end_ms) {
        usleep(100 * 1000);
        if (sim_now_ms() >= next_status_ms) {
            LOG_INFO("MAIN", "Durum: Buffer A %d/%d | Buffer B %d/%d",
                     buffer_get_count(&buf_a), buf_a.capacity,
                     buffer_get_count(&buf_b), buf_b.capacity);
            next_status_ms += 1000.0;
        }
    }

    /* ---------------- 7) Güvenli sonlandırma ---------------- */
    LOG_INFO("MAIN", "%s, tum thread'lere durdurma sinyali gonderiliyor...",
             atomic_load(&g_ctrl.stop_requested) && sim_now_ms() < end_ms
                 ? "Erken durdurma istendi" : "Sure doldu");
    sim_request_stop(&g_ctrl);

    /* Semaforlarda bekleyen thread'leri uyandır (Üye 1'in kapanış protokolü) */
    buffer_shutdown(&buf_a);
    buffer_shutdown(&buf_b);

    for (i = 0; i < started; i++) {
        int rc = pthread_join(tids[i], NULL);
        if (rc != 0) {
            LOG_ERROR("MAIN", "%s icin pthread_join basarisiz: %s",
                      targs[i].cfg->id, strerror(rc));
            exit_code = EXIT_FAILURE;
        } else {
            LOG_INFO("MAIN", "%s sonlandi (join tamam)", targs[i].cfg->id);
        }
    }
    metrics_stop(&metrics);
    deadlock_stop();

    /* ---------------- 8) Performans özeti ---------------- */
    metrics_print_summary(&metrics);
    print_performance_summary(&cfg, targs, started, &metrics, &buf_a, &buf_b);
    deadlock_print_summary();

cleanup:
    free(targs);
    free(tids);
    metrics_destroy(&metrics);
    buffer_destroy(&buf_b);
    buffer_destroy(&buf_a);
    config_free(&cfg);
    log_destroy();
    return exit_code;
}
