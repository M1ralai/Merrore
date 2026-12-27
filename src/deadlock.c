/* ============================================================================
 * Sakarya Üniversitesi - İşletim Sistemleri Dönem Projesi
 * deadlock.c - Deadlock (kilitlenme) tespit modülü
 *
 * İzleyici thread her DEADLOCK_SCAN_INTERVAL_MS'de bir tarama yapar:
 *   1) Kaynak tablosunun kopyasını alır; analiz kopya üzerinde yürür, böylece
 *      üretici/tüketiciler analiz bitene kadar bekletilmez.
 *   2) Grafiği indirger: beklediği kaynağı bırakabilecek en az bir "ilerleyebilen"
 *      thread varsa ya da beklediği semafor çoktan artırılmışsa bekleyen de
 *      ilerleyebilir, grafikten elenir. Eleme bitince geriye yalnızca gerçekten
 *      kilitli thread'ler kalır. (Semaforu birden çok thread artırabildiği için
 *      grafikte döngü görmek tek başına yetmez.)
 *   3) Kalan thread'lerde döngü arar => DÖNGÜSEL BEKLEME (circular wait).
 *   4) Döngüyle açıklanamayan, ama eşik süresi boyunca açılmayan tıkanıklıkları
 *      ayrıca raporlar => UZUN SÜRELİ BLOKE.
 * Her iki olay da zaman damgasıyla loglanır ve deadlock sayacını artırır.
 *
 * Modül ayrıca KAYNAK ÇEKİŞMESİNİ (resource contention) izler: her kaynağın kaç kez,
 * aynı anda en çok kaç thread tarafından ve en uzun ne kadar beklendiğini tutar.
 * Deadlock anında hangi kaynağı kimlerin beklediğini, sonda da bu özeti yazdırır.
 * ============================================================================ */
#define _GNU_SOURCE

#include <errno.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>

#include "deadlock.h"

#define MONITOR_ID     "MONITOR"
#define RESOURCE_COUNT (2 * RES_KIND_COUNT)  /* A ve B tamponlarının üçer kaynağı */
#define NONE           (-1)                  /* "Kaynak yok" / "thread yok"       */

/* Bir thread'in tuttuğu ve beklediği kaynaklar */
typedef struct {
    unsigned held;           /* Tutulan kaynaklar (kaynak başına bir bit)          */
    int waiting;             /* Beklenen kaynak; bloke değilse NONE                */
    sem_t *sem;              /* Beklenen semafor; kilit bekleniyorsa NULL          */
    double since_ms;         /* Beklemenin başladığı an                            */
    unsigned long seq;       /* Kaçıncı bekleme (eski beklemeyi yenisinden ayırır) */
} ThreadRecord;

/* Bir kaynak için simülasyon boyunca yaşanan çekişme */
typedef struct {
    long waits;              /* Kaynak kaç kez beklendi                            */
    int waiting;             /* Şu anda kaç thread bekliyor                        */
    int max_waiting;         /* Aynı anda en çok kaç thread bekledi                */
    double longest_ms;       /* En uzun bekleme                                    */
} Contention;

/* Bekleme grafiğinin bir düğümü */
typedef struct {
    ThreadRecord rec;        /* Thread kaydının kopyası                            */
    int awakened;            /* 1: beklediği semafor artırıldı, uyanmak üzere      */
    int stuck;               /* 1: indirgeme sonunda elenemedi, ilerleyemez        */
    int next;                /* Beklenen thread (izlenen kenar) ya da NONE         */
    int root;                /* Zincirin vardığı döngünün temsilcisi ya da NONE    */
    int stuck_scans;         /* Aynı beklemede kaç ardışık taramadır kilitli       */
    unsigned long stuck_seq; /* stuck_scans hangi beklemeye ait                    */
} GraphNode;

static struct {
    /* --- Bildirimlerin yazdığı, izleyicinin kopyaladığı alanlar (mutex korur) --- */
    pthread_mutex_t mutex;
    int active;                                /* 1: tablolar kurulu               */
    int stop;                                  /* 1: izleyici sonlanmalı           */
    ThreadRecord *records;                     /* Thread başına bir kayıt          */
    double last_acquire_ms[RESOURCE_COUNT];    /* Kaynağın en son alındığı an      */
    Contention contention[RESOURCE_COUNT];     /* Kaynak başına çekişme            */

    /* --- Başlangıçta yazılır, sonra değişmez --- */
    const ThreadConfig *threads;
    int thread_count;
    const SimulationControl *ctrl;
    double start_ms;
    double long_block_ms;                      /* Uzun süreli bloke eşiği          */
    pthread_t monitor;
    pthread_cond_t wakeup;                     /* deadlock_stop bununla uyandırır  */

    /* --- Yalnızca izleyici thread kullanır (main, join sonrası okur) --- */
    GraphNode *nodes;
    double last_acquire_copy[RESOURCE_COUNT];
    int long_block_reported[RESOURCE_COUNT];   /* 1: bu tıkanıklık raporlandı      */
    long scan_count;
    int cycle_count;
    int long_block_count;
    double first_formed_ms;                    /* İlk olayın oluşma anı            */
    double first_detected_ms;                  /* İlk olayın tespit anı            */
} g_dl = { .mutex = PTHREAD_MUTEX_INITIALIZER };

/* ============================================================================
 * Dahili yardımcılar
 * ============================================================================ */

/* Kaynak numarası: önce iki tamponun kilitleri, sonra boş ve dolu yuvaları */
static int resource_index(const Buffer *buf, ResourceKind kind) {
    return 2 * (int)kind + (buf->name == 'B');
}

static const char *resource_name(int res) {
    static const char *const names[RESOURCE_COUNT] = {
        "Buffer A kilidi",    "Buffer B kilidi",
        "Buffer A bos yuva",  "Buffer B bos yuva",
        "Buffer A dolu yuva", "Buffer B dolu yuva"
    };
    return names[res];
}

/* Simülasyon başlangıcına göre saniye */
static double since_start_sec(double ms) {
    return (ms - g_dl.start_ms) / 1000.0;
}

/* Metnin sonuna biçimli ekleme yapar; yer kalmazsa fazlasını keser */
#ifdef __GNUC__
__attribute__((format(printf, 3, 4)))
#endif
static void append_text(char *text, size_t size, const char *fmt, ...) {
    size_t len = strlen(text);
    va_list args;

    va_start(args, fmt);
    vsnprintf(text + len, size - len, fmt, args);
    va_end(args);
}

/* ============================================================================
 * Bekleme grafiğinin analizi (yalnızca izleyici thread, kopya üzerinde)
 * ============================================================================ */

/* thread, res kaynağını tutuyor mu? */
static int holds(int thread, int res) {
    return ((g_dl.nodes[thread].rec.held >> res) & 1U) != 0;
}

/* Grafiğin kenar kuralı: thread, res kaynağını serbest bırakabilir mi? */
static int can_release(int thread, int res) {
    const ThreadConfig *t = &g_dl.threads[thread];
    BufferId buffer = (res % 2 == 0) ? BUFFER_A : BUFFER_B;

    switch (res / 2) {
        case RES_LOCK:       return holds(thread, res);
        case RES_EMPTY_SLOT: return t->input_buffer == buffer;   /* Okuyan yuva boşaltır */
        default:             return t->output_buffer == buffer;  /* Yazan yuva doldurur  */
    }
}

/* Bekleyen thread'in ilerleyebilmesi için kaynağı bırakabilecek tek bir thread'in
 * ilerleyebilmesi yeterlidir */
static int can_progress(int i) {
    int res = g_dl.nodes[i].rec.waiting;
    int releaser_exists = 0;
    int j;

    if (g_dl.nodes[i].awakened) {
        return 1;
    }
    for (j = 0; j < g_dl.thread_count; j++) {
        if (can_release(j, res)) {
            if (!g_dl.nodes[j].stuck) {
                return 1;
            }
            releaser_exists = 1;
        }
    }
    /* Kimsenin tutmadığı kilit boştadır, alınmak üzeredir. Kimsenin artırmadığı
     * semafor ise hiç gelmeyecektir. */
    return !releaser_exists && res / 2 == RES_LOCK;
}

/* Grafiği indirger ve kalan (kilitli) thread'lerin izlenecek kenarını seçer */
static void reduce_graph(void) {
    int i, j, changed;

    for (i = 0; i < g_dl.thread_count; i++) {
        g_dl.nodes[i].stuck = (g_dl.nodes[i].rec.waiting != NONE);
    }

    do {
        changed = 0;
        for (i = 0; i < g_dl.thread_count; i++) {
            if (g_dl.nodes[i].stuck && can_progress(i)) {
                g_dl.nodes[i].stuck = 0;
                changed = 1;
            }
        }
    } while (changed);

    for (i = 0; i < g_dl.thread_count; i++) {
        GraphNode *n = &g_dl.nodes[i];

        n->next = NONE;
        if (!n->stuck) {
            n->stuck_scans = 0;
            continue;
        }

        /* Kilitli bir thread'in bekleyebileceği herkes de kilitlidir; ilkini izlemek yeter */
        for (j = 0; j < g_dl.thread_count && n->next == NONE; j++) {
            if (can_release(j, n->rec.waiting)) {
                n->next = j;
            }
        }

        /* Yeni bir bekleme başladıysa sayaç baştan başlar: anlık görüntüde bir an
         * için oluşan sahte döngüler böylece raporlanmaz */
        if (n->stuck_scans > 0 && n->stuck_seq == n->rec.seq) {
            n->stuck_scans++;
        } else {
            n->stuck_scans = 1;
            n->stuck_seq   = n->rec.seq;
        }
    }
}

/* Her kilitli thread için zincirin vardığı döngüyü bulur. Döngünün temsilcisi, en
 * küçük indeksli üyesidir; zincir döngüye varmadan bitiyorsa root = NONE olur. */
static void trace_cycles(void) {
    int i, j, k, step;

    for (i = 0; i < g_dl.thread_count; i++) {
        g_dl.nodes[i].root = NONE;
        if (!g_dl.nodes[i].stuck) {
            continue;
        }

        /* Thread sayısı kadar adım sonra zincir bitmediyse artık döngünün içindeyiz */
        j = i;
        for (step = 0; step < g_dl.thread_count && j != NONE; step++) {
            j = g_dl.nodes[j].next;
        }
        if (j == NONE) {
            continue;
        }

        g_dl.nodes[i].root = j;
        for (k = g_dl.nodes[j].next; k != j; k = g_dl.nodes[k].next) {
            if (k < g_dl.nodes[i].root) {
                g_dl.nodes[i].root = k;
            }
        }
    }
}

static int is_on_cycle(int i) {
    int root = g_dl.nodes[i].root;
    int j = root;

    do {
        if (j == i) {
            return 1;
        }
        j = g_dl.nodes[j].next;
    } while (j != root);
    return 0;
}

/* ============================================================================
 * Raporlama
 * ============================================================================ */

/* Olayı sayaca işler ve sıra numarasını döner */
static int count_event(int *counter, double formed_ms, double now) {
    if (g_dl.cycle_count + g_dl.long_block_count == 0) {
        g_dl.first_formed_ms   = formed_ms;
        g_dl.first_detected_ms = now;
    }
    (*counter)++;
    return g_dl.cycle_count + g_dl.long_block_count;
}

/* Kilidi tutan thread'i metne ekler; semafor yuvalarının tek bir sahibi yoktur */
static void append_owner(char *text, size_t size, int res) {
    int i;

    for (i = 0; res / 2 == RES_LOCK && i < g_dl.thread_count; i++) {
        if (holds(i, res)) {
            append_text(text, size, " (tutan: %s)", g_dl.threads[i].id);
        }
    }
}

/* Deadlock'a karışan thread'lerin hangi kaynaklar için yarıştığını yazar */
static void report_contention(int root) {
    int i, res;

    for (res = 0; res < RESOURCE_COUNT; res++) {
        char waiters[LOG_MSG_MAX_LEN / 2] = "";
        char owner[THREAD_ID_MAX_LEN + 16] = "";

        for (i = 0; i < g_dl.thread_count; i++) {
            if (g_dl.nodes[i].root == root && g_dl.nodes[i].rec.waiting == res) {
                append_text(waiters, sizeof(waiters), " %s", g_dl.threads[i].id);
            }
        }
        if (waiters[0]) {
            append_owner(owner, sizeof(owner), res);
            LOG_WARN(MONITOR_ID, "    Kaynak cekismesi: %s%s, bekleyenler:%s",
                     resource_name(res), owner, waiters);
        }
    }
}

static void report_cycle(int root, double now) {
    char path[LOG_MSG_MAX_LEN / 2]   = "";
    char others[LOG_MSG_MAX_LEN / 2] = "";
    double formed_ms = 0.0;
    int i, res, number;

    /* Döngü, son üyesi beklemeye başladığı anda kapanmıştır */
    i = root;
    do {
        append_text(path, sizeof(path), "%s -> ", g_dl.threads[i].id);
        if (g_dl.nodes[i].rec.since_ms > formed_ms) {
            formed_ms = g_dl.nodes[i].rec.since_ms;
        }
        i = g_dl.nodes[i].next;
    } while (i != root);
    append_text(path, sizeof(path), "%s", g_dl.threads[root].id);

    number = count_event(&g_dl.cycle_count, formed_ms, now);
    LOG_ERROR(MONITOR_ID, "!!! DEADLOCK #%d TESPIT EDILDI (dongusel bekleme): %s | "
                          "olusma: +%.3f sn, tespit: +%.3f sn",
              number, path, since_start_sec(formed_ms), since_start_sec(now));

    do {
        char held[RESOURCE_COUNT * 24] = "";

        for (res = 0; res < RESOURCE_COUNT; res++) {
            if (holds(i, res)) {
                append_text(held, sizeof(held), "%s%s", held[0] ? ", " : "", resource_name(res));
            }
        }
        LOG_ERROR(MONITOR_ID, "    %s: tutuyor [%s], bekliyor [%s] (%.0f ms'dir)",
                  g_dl.threads[i].id, held[0] ? held : "yok",
                  resource_name(g_dl.nodes[i].rec.waiting),
                  now - g_dl.nodes[i].rec.since_ms);
        i = g_dl.nodes[i].next;
    } while (i != root);

    for (i = 0; i < g_dl.thread_count; i++) {
        if (g_dl.nodes[i].root == root && !is_on_cycle(i)) {
            append_text(others, sizeof(others), " %s", g_dl.threads[i].id);
        }
    }
    if (others[0]) {
        LOG_WARN(MONITOR_ID, "    Ayni deadlock yuzunden bloke olan diger thread'ler:%s", others);
    }
    report_contention(root);
}

/* i numaralı thread'in beklemesi, uzarsa kilitlenme sayılacak türden mi? */
static int is_suspicious_wait(int i, int res) {
    const GraphNode *n = &g_dl.nodes[i];

    if (n->rec.waiting != res || n->root != NONE) {
        return 0;   /* Bu kaynağı beklemiyor ya da döngü olarak zaten raporlandı */
    }
    /* Kritik bölgeler kısadır; uzun süre alınamayan kilit her durumda anormaldir.
     * Semaforda ise yavaş gelen veriyi beklemek olağandır: yalnızca onu artırabilecek
     * kimse kalmamışsa (thread kalıcı olarak kilitliyse) sayılır. */
    return res / 2 == RES_LOCK || n->stuck_scans >= DEADLOCK_CONFIRM_SCANS;
}

/* Döngüyle açıklanamayan tıkanıklıkları arar: şüpheli biçimde beklenen bir kaynak eşik
 * süresi boyunca hiç kimse tarafından alınmadıysa raporlanır. */
static void check_long_blocks(double now) {
    int i, res;

    for (res = 0; res < RESOURCE_COUNT; res++) {
        char waiters[LOG_MSG_MAX_LEN / 2] = "";
        char owner[THREAD_ID_MAX_LEN + 16] = "";
        double blocked_since = now;
        int number;

        for (i = 0; i < g_dl.thread_count; i++) {
            double since = g_dl.nodes[i].rec.since_ms;

            if (!is_suspicious_wait(i, res)) {
                continue;
            }
            if (since < g_dl.last_acquire_copy[res]) {
                since = g_dl.last_acquire_copy[res];
            }
            if (since < blocked_since) {
                blocked_since = since;
            }
            append_text(waiters, sizeof(waiters), " %s", g_dl.threads[i].id);
        }

        if (now - blocked_since < g_dl.long_block_ms) {
            g_dl.long_block_reported[res] = 0;
            continue;
        }
        if (g_dl.long_block_reported[res]) {
            continue;   /* Aynı tıkanıklık sürüyor */
        }

        g_dl.long_block_reported[res] = 1;
        append_owner(owner, sizeof(owner), res);
        number = count_event(&g_dl.long_block_count, blocked_since, now);
        LOG_ERROR(MONITOR_ID, "!!! DEADLOCK #%d SUPHESI (uzun sureli bloke): %s%s %.0f ms'dir "
                              "alinamiyor, bekleyenler:%s",
                  number, resource_name(res), owner, now - blocked_since, waiters);
    }
}

/* ============================================================================
 * İzleyici thread
 * ============================================================================ */

static void scan(void) {
    double now = sim_now_ms();
    int i;

    reduce_graph();
    trace_cycles();

    for (i = 0; i < g_dl.thread_count; i++) {
        /* Sayaç eşiğe yalnızca bir kez eşit olur => her deadlock bir kez raporlanır */
        if (g_dl.nodes[i].root == i && g_dl.nodes[i].stuck_scans == DEADLOCK_CONFIRM_SCANS) {
            report_cycle(i, now);
        }
    }
    check_long_blocks(now);
    g_dl.scan_count++;
}

/* Beklenen semafor artırılmış mı? Öyleyse thread kilitli değildir, yalnızca işlemci
 * sırası bekliyordur (yoğun sistemde bu uzun sürebilir). */
static int is_awakened(const ThreadRecord *rec) {
    int value = 0;

    return rec->waiting != NONE && rec->sem != NULL
           && sem_getvalue(rec->sem, &value) == 0 && value > 0;
}

/* Bir tarama periyodu uyur. deadlock_stop çağrılırsa hemen uyanıp 0 döner.
 * g_dl.mutex kilitliyken çağrılır. */
static int wait_next_scan(void) {
    struct timespec ts;
    int rc = 0;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    ts.tv_sec  += DEADLOCK_SCAN_INTERVAL_MS / 1000;
    ts.tv_nsec += (long)(DEADLOCK_SCAN_INTERVAL_MS % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec  += 1;
        ts.tv_nsec -= 1000000000L;
    }

    while (!g_dl.stop && rc != ETIMEDOUT) {
        rc = pthread_cond_timedwait(&g_dl.wakeup, &g_dl.mutex, &ts);
    }
    return !g_dl.stop;
}

static void *monitor_thread(void *arg) {
    int i;

    (void)arg;
    LOG_INFO(MONITOR_ID, "Deadlock izleyicisi basladi (tarama: %d ms, uzun bloke esigi: %.0f ms)",
             DEADLOCK_SCAN_INTERVAL_MS, g_dl.long_block_ms);

    pthread_mutex_lock(&g_dl.mutex);
    while (wait_next_scan()) {
        for (i = 0; i < g_dl.thread_count; i++) {
            g_dl.nodes[i].rec      = g_dl.records[i];
            g_dl.nodes[i].awakened = is_awakened(&g_dl.records[i]);
        }
        memcpy(g_dl.last_acquire_copy, g_dl.last_acquire_ms, sizeof(g_dl.last_acquire_copy));

        /* Simülasyon bittiyse thread'ler beklemelerini sırayla iptal ediyordur; yarım
         * kalmış bu görüntü yanlış alarm üretir. Kopyadan SONRA bakılmalı: burada hâlâ
         * "sürüyor" görünüyorsa kopya alınırken de sürüyordu. */
        if (sim_should_stop(g_dl.ctrl)) {
            break;
        }

        pthread_mutex_unlock(&g_dl.mutex);
        scan();
        pthread_mutex_lock(&g_dl.mutex);
    }
    pthread_mutex_unlock(&g_dl.mutex);

    LOG_INFO(MONITOR_ID, "Deadlock izleyicisi sonlaniyor (%ld tarama, %d tespit)",
             g_dl.scan_count, g_dl.cycle_count + g_dl.long_block_count);
    return NULL;
}

/* ============================================================================
 * Dışa açık fonksiyonlar
 * ============================================================================ */

int deadlock_start(const SystemConfig *cfg, const SimulationControl *ctrl) {
    pthread_condattr_t attr;
    int i, rc;

    g_dl.threads       = cfg->threads;
    g_dl.thread_count  = (int)cfg->thread_count;
    g_dl.ctrl          = ctrl;
    g_dl.start_ms      = sim_now_ms();
    g_dl.long_block_ms = DEADLOCK_DETECT_MS;

    g_dl.records = (ThreadRecord *)calloc(cfg->thread_count, sizeof(ThreadRecord));
    g_dl.nodes   = (GraphNode *)calloc(cfg->thread_count, sizeof(GraphNode));
    if (g_dl.records == NULL || g_dl.nodes == NULL) {
        goto fail;
    }

    for (i = 0; i < g_dl.thread_count; i++) {
        /* Deadlock modunda hibrit, kilidi işlem süresi boyunca tutar; uzun işlem
         * süreli bir config yanlış alarm üretmesin diye eşik buna göre büyür */
        double slow_ms = 3.0 * cfg->threads[i].work_time_ms;

        if (slow_ms > g_dl.long_block_ms) {
            g_dl.long_block_ms = slow_ms;
        }
        g_dl.records[i].waiting = NONE;
    }
    for (i = 0; i < RESOURCE_COUNT; i++) {
        g_dl.last_acquire_ms[i] = g_dl.start_ms;
    }

    /* Sistem saati değişse bile tarama periyodu bozulmasın diye monotonik saat */
    pthread_condattr_init(&attr);
    pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    rc = pthread_cond_init(&g_dl.wakeup, &attr);
    pthread_condattr_destroy(&attr);
    if (rc != 0) {
        goto fail;
    }

    g_dl.active = 1;
    if (pthread_create(&g_dl.monitor, NULL, monitor_thread, NULL) != 0) {
        g_dl.active = 0;
        pthread_cond_destroy(&g_dl.wakeup);
        goto fail;
    }
    return 0;

fail:
    free(g_dl.records);
    free(g_dl.nodes);
    g_dl.records = NULL;
    g_dl.nodes   = NULL;
    return -1;
}

void deadlock_stop(void) {
    pthread_mutex_lock(&g_dl.mutex);
    if (!g_dl.active) {
        pthread_mutex_unlock(&g_dl.mutex);
        return;
    }
    g_dl.stop = 1;
    pthread_cond_signal(&g_dl.wakeup);
    pthread_mutex_unlock(&g_dl.mutex);

    pthread_join(g_dl.monitor, NULL);
    pthread_cond_destroy(&g_dl.wakeup);

    pthread_mutex_lock(&g_dl.mutex);
    g_dl.active = 0;
    g_dl.stop = 0;
    free(g_dl.records);
    free(g_dl.nodes);
    g_dl.records = NULL;
    g_dl.nodes   = NULL;
    pthread_mutex_unlock(&g_dl.mutex);
}

/* Beklenen her kaynağı bir satırda özetler */
static void print_contention(void) {
    int res, shown = 0;

    for (res = 0; res < RESOURCE_COUNT; res++) {
        const Contention *c = &g_dl.contention[res];

        if (c->waits == 0) {
            continue;
        }
        if (!shown) {
            printf("KAYNAK CEKISMESI        : bekleme | ayni anda en cok |      en uzun\n");
            shown = 1;
        }
        printf("  %-22s: %7ld | %9d thread | %9.1f ms\n",
               resource_name(res), c->waits, c->max_waiting, c->longest_ms);
    }
    if (!shown) {
        printf("KAYNAK CEKISMESI        : yok (hicbir kaynak beklenmedi)\n");
    }
}

void deadlock_print_summary(void) {
    int total = g_dl.cycle_count + g_dl.long_block_count;

    printf("\n================ DEADLOCK IZLEYICI OZETI ================\n");
    printf("Tarama sayisi           : %ld (her %d ms)\n",
           g_dl.scan_count, DEADLOCK_SCAN_INTERVAL_MS);
    printf("DEADLOCK SAYACI         : %d\n", total);
    printf("  Dongusel bekleme      : %d\n", g_dl.cycle_count);
    printf("  Uzun sureli bloke     : %d (esik: %.0f ms)\n",
           g_dl.long_block_count, g_dl.long_block_ms);
    if (total > 0) {
        printf("Ilk olay                : olusma +%.3f sn, tespit +%.3f sn (gecikme %.0f ms)\n",
               since_start_sec(g_dl.first_formed_ms), since_start_sec(g_dl.first_detected_ms),
               g_dl.first_detected_ms - g_dl.first_formed_ms);
    }
    print_contention();
    printf("=========================================================\n");
}

/* ============================================================================
 * Kaynak bildirimleri
 * ============================================================================ */

/* Thread'in beklemesini kapatır ve süresini kaynağın çekişme kaydına işler. Kaynak
 * beklenmeden alındıysa yapacak bir şey yoktur. g_dl.mutex kilitliyken çağrılır. */
static void end_wait(ThreadRecord *rec, double now) {
    Contention *c;

    if (rec->waiting == NONE) {
        return;
    }
    c = &g_dl.contention[rec->waiting];
    c->waiting--;
    if (now - rec->since_ms > c->longest_ms) {
        c->longest_ms = now - rec->since_ms;
    }
    rec->waiting = NONE;
}

void deadlock_on_wait(const ThreadConfig *self, Buffer *buf, ResourceKind kind) {
    double now = sim_now_ms();

    pthread_mutex_lock(&g_dl.mutex);
    if (g_dl.active) {
        ThreadRecord *rec = &g_dl.records[self - g_dl.threads];
        Contention *c     = &g_dl.contention[resource_index(buf, kind)];

        rec->waiting  = resource_index(buf, kind);
        rec->sem      = (kind == RES_LOCK) ? NULL
                      : (kind == RES_EMPTY_SLOT) ? &buf->empty : &buf->full;
        rec->since_ms = now;
        rec->seq++;

        c->waits++;
        c->waiting++;
        if (c->waiting > c->max_waiting) {
            c->max_waiting = c->waiting;
        }
    }
    pthread_mutex_unlock(&g_dl.mutex);
}

void deadlock_on_acquire(const ThreadConfig *self, const Buffer *buf, ResourceKind kind) {
    double now = sim_now_ms();
    int res = resource_index(buf, kind);

    pthread_mutex_lock(&g_dl.mutex);
    if (g_dl.active) {
        ThreadRecord *rec = &g_dl.records[self - g_dl.threads];

        end_wait(rec, now);
        rec->held |= 1U << res;
        g_dl.last_acquire_ms[res] = now;
    }
    pthread_mutex_unlock(&g_dl.mutex);
}

void deadlock_on_cancel(const ThreadConfig *self) {
    double now = sim_now_ms();

    pthread_mutex_lock(&g_dl.mutex);
    if (g_dl.active) {
        end_wait(&g_dl.records[self - g_dl.threads], now);
    }
    pthread_mutex_unlock(&g_dl.mutex);
}

void deadlock_on_release(const ThreadConfig *self, const Buffer *buf) {
    /* Kritik bölgeden çıkan thread, o tamponda ayırdığı yuvayı da kullanmıştır */
    unsigned released = 1U << resource_index(buf, RES_LOCK)
                      | 1U << resource_index(buf, RES_EMPTY_SLOT)
                      | 1U << resource_index(buf, RES_FULL_SLOT);

    pthread_mutex_lock(&g_dl.mutex);
    if (g_dl.active) {
        g_dl.records[self - g_dl.threads].held &= ~released;
    }
    pthread_mutex_unlock(&g_dl.mutex);
}
