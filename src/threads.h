/* ============================================================================
 * Sakarya Üniversitesi - İşletim Sistemleri Dönem Projesi
 * threads.h - Producer / Consumer / Hibrit iş parçacıkları için ortak tanımlar
 *
 * Bu başlık; iş parçacıklarına geçirilen argüman yapısını, simülasyon kontrol
 * yapısını (durdurma bayrağı, deadlock modu, bitiş zamanı) ve main.c içinde
 * gerçekleştirilen ortak senkronizasyon yardımcılarını bildirir.
 * ============================================================================ */
#ifndef THREADS_H
#define THREADS_H

#include <stdatomic.h>
#include <time.h>

#include "common/utils.h"

/* ---------------------------------------------------------------------------
 * Ayar sabitleri
 * --------------------------------------------------------------------------- */
#define SEM_POLL_INTERVAL_MS    100   /* Semafor beklerken durdurma bayrağını kontrol aralığı */
#define LOCK_POLL_INTERVAL_MS   100   /* Mutex beklerken durdurma bayrağını kontrol aralığı  */
#define SLEEP_SLICE_MS          50    /* Uzun uykuları bölme aralığı (hızlı sonlanma için)    */
#define DEADLOCK_DETECT_MS      2000  /* Bu süreden uzun "tut-ve-bekle" => deadlock şüphesi   */
#define DEADLOCK_MIN_WINDOW_MS  100   /* Deadlock modunda ilk kilidi elde tutma süresi (min.) */
#define PRODUCER_MAX_VALUE      1000  /* Üreticinin ürettiği rastgele sayıların üst sınırı    */

/* Hibrit iş parçacığının veriyi "işleme" dönüşümü (taşmayı önlemek için mod alınır) */
#define HYBRID_TRANSFORM(x)     ((((x) % 50000) * 2) + 1)

/* ---------------------------------------------------------------------------
 * Simülasyonun genel kontrol yapısı (tüm iş parçacıkları tarafından paylaşılır)
 * --------------------------------------------------------------------------- */
typedef struct {
    atomic_int stop_requested;   /* 1 olduğunda tüm iş parçacıkları temizce sonlanır       */
    int deadlock_mode;           /* 1: Deney 3 - hibritler kilitleri zıt sırada/tutarak alır */
    struct timespec deadline;    /* Simülasyon bitiş anı (CLOCK_MONOTONIC)                  */
} SimulationControl;

/* ---------------------------------------------------------------------------
 * İş parçacığına özel istatistikler.
 * Yalnızca sahibi olan iş parçacığı yazar; main bunları pthread_join sonrası
 * okuduğu için ek kilide gerek yoktur.
 * --------------------------------------------------------------------------- */
typedef struct {
    long long produced;            /* Üretilip tampona eklenen öğe sayısı             */
    long long consumed;            /* Tampondan alınıp tüketilen öğe sayısı           */
    long long transferred;         /* Hibrit: girişten alınıp çıkışa aktarılan öğe   */
    long long dropped;             /* Kapanış sırasında yarıda kalan öğe sayısı       */

    long long wait_events;         /* Tampon dolu/boş olduğu için semaforda bekleme   */
    double    wait_time_ms;        /* Semaforda geçen toplam bekleme süresi (ms)      */

    long long block_events;        /* Mutex başka thread'de olduğu için bloke olma    */
    double    block_time_ms;       /* Mutex üzerinde bloke kalınan toplam süre (ms)   */

    long long deadlock_suspicions; /* Tut-ve-bekle durumunda eşik aşımı sayısı        */
} ThreadStats;

/* ---------------------------------------------------------------------------
 * İş parçacığı argümanları
 * --------------------------------------------------------------------------- */
typedef struct {
    const ThreadConfig *cfg;       /* Config dosyasından gelen thread tanımı          */
    Buffer *in_buf;                /* Okunacak tampon (üreticide NULL)                 */
    Buffer *out_buf;               /* Yazılacak tampon (tüketicide NULL)               */
    SimulationMetrics *metrics;    /* Üye 1'in ortak metrik yapısı                     */
    SimulationControl *ctrl;       /* Durdurma bayrağı / deadlock modu / bitiş zamanı */
    unsigned int seed;             /* rand_r için thread'e özel tohum                  */
    ThreadStats stats;             /* Thread'e özel performans istatistikleri         */
} ThreadArgs;

/* ---------------------------------------------------------------------------
 * İş parçacığı giriş fonksiyonları
 * --------------------------------------------------------------------------- */
void *producer_thread(void *arg);   /* producer.c */
void *consumer_thread(void *arg);   /* consumer.c (tüketici + hibrit) */

/* ---------------------------------------------------------------------------
 * Ortak zaman / senkronizasyon yardımcıları (main.c içinde gerçekleştirilir)
 * --------------------------------------------------------------------------- */

/* CLOCK_MONOTONIC tabanlı, milisaniye cinsinden anlık zaman */
double sim_now_ms(void);

/* Durdurma bayrağı kalkmışsa veya süre dolmuşsa 1 döner */
int sim_should_stop(const SimulationControl *ctrl);

/* Durdurma bayrağını kaldırır (thread-safe, sinyal güvenli) */
void sim_request_stop(SimulationControl *ctrl);

/* usleep ile parça parça uyur; durdurma gelirse erken döner (-1), aksi halde 0 */
int sim_sleep_ms(const SimulationControl *ctrl, int ms);

/* Tampon semaforunu bekler. wait_for_space=1 ise boş yuva (empty), 0 ise dolu
 * yuva (full) bekler. Bekleme süresini ölçüp metriklere yazar.
 * Başarıda 0, durdurma/hata durumunda -1 döner (semafor tüketilmemiş olur). */
int sync_wait_semaphore(ThreadArgs *args, Buffer *buf, int wait_for_space);

/* Tamponun mutex kilidini loglayarak alır, bloke süresini ölçer.
 * held != NULL ise çağıran o tamponun kilidini zaten tutuyordur (tut-ve-bekle);
 * bu durumda uzun beklemeler "deadlock şüphesi" olarak raporlanır.
 * Başarıda 0, durdurma isteğinde -1 döner. */
int sync_lock_buffer(ThreadArgs *args, Buffer *buf, const Buffer *held);

/* Tamponun mutex kilidini bırakır ve loglar */
void sync_unlock_buffer(ThreadArgs *args, Buffer *buf);

/* Kilit tutulurken dairesel tampona eleman yazar / tampondan eleman okur */
void buffer_put_locked(Buffer *buf, int item);
int  buffer_take_locked(Buffer *buf);

#endif /* THREADS_H */
