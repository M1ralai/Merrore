#ifndef UTILS_H
#define UTILS_H

#include <pthread.h>
#include <semaphore.h>
#include <stddef.h>
#include <stdio.h>
#include <time.h>

/* Sabit sınır tanımları */
#define THREAD_ID_MAX_LEN 32
#define LOG_MSG_MAX_LEN   1024

/* Tampon kimlikleri */
typedef enum {
    BUFFER_NONE = 0,
    BUFFER_A    = 'A',
    BUFFER_B    = 'B'
} BufferId;

/* İş parçacığı (thread) türleri */
typedef enum {
    THREAD_UNKNOWN = 0,
    THREAD_PRODUCER,
    THREAD_CONSUMER,
    THREAD_HYBRID
} ThreadType;

/* Log önem seviyeleri */
typedef enum {
    LOG_LEVEL_INFO = 0,
    LOG_LEVEL_WARN,
    LOG_LEVEL_ERROR
} LogLevel;

/* Sınırlı dairesel tampon (Bounded Circular Buffer) yapısı */
typedef struct {
    int *data;              /* Dinamik dairesel veri dizisi */
    int capacity;           /* Tamponun maksimum kapasitesi */
    int in;                 /* Bir sonraki yazma (üretim) indeksi */
    int out;                /* Bir sonraki okuma (tüketim) indeksi */
    int count;              /* Tampondaki güncel eleman sayısı */
    pthread_mutex_t mutex;  /* Kritik bölge koruma kilidi */
    sem_t empty;            /* Boş yuva sayısını tutan semafor */
    sem_t full;             /* Dolu yuva sayısını tutan semafor */
    char name;              /* Tampon adı ('A' veya 'B') */
    int shutdown;           /* Güvenli kapanış bayrağı (0: aktif, 1: kapanış) */
} Buffer;

/* Tek bir iş parçacığının yapılandırma bilgisi */
typedef struct {
    char id[THREAD_ID_MAX_LEN]; /* İş parçacığı kimliği (ör. P1, C1, C3) */
    ThreadType type;            /* Üretici, tüketici veya hibrit türü */
    BufferId input_buffer;      /* Okuma yapılan tampon (yoksa BUFFER_NONE) */
    BufferId output_buffer;     /* Yazma yapılan tampon (yoksa BUFFER_NONE) */
    int work_time_ms;           /* İşlem süresi (milisaniye) */
} ThreadConfig;

/* Sistem genel yapılandırma bilgisi */
typedef struct {
    int buffer_a_size;          /* A tamponu kapasitesi */
    int buffer_b_size;          /* B tamponu kapasitesi */
    int duration_sec;           /* Simülasyon süresi (saniye) */
    ThreadConfig *threads;      /* Dinamik iş parçacığı yapılandırma dizisi */
    size_t thread_count;        /* Kayıtlı iş parçacığı sayısı */
    size_t thread_capacity;     /* Ayrılan dizi kapasitesi */
} SystemConfig;

/* Simülasyon performans ve istatistik metrikleri */
typedef struct {
    pthread_mutex_t mutex;          /* Metrik güncellemeleri için kilit */
    long long produced_count;       /* Toplam üretilen öğe sayısı */
    long long consumed_count;       /* Toplam tüketilen öğe sayısı */
    long long hybrid_transfer_count;/* Toplam hibrit aktarım sayısı */

    long long buffer_a_pushed;      /* A tamponuna eklenen öğe sayısı */
    long long buffer_a_popped;      /* A tamponundan çekilen öğe sayısı */
    long long buffer_a_full_waits;  /* A tamponu dolu olduğu için bekleme sayısı */
    long long buffer_a_empty_waits; /* A tamponu boş olduğu için bekleme sayısı */

    long long buffer_b_pushed;      /* B tamponuna eklenen öğe sayısı */
    long long buffer_b_popped;      /* B tamponundan çekilen öğe sayısı */
    long long buffer_b_full_waits;  /* B tamponu dolu olduğu için bekleme sayısı */
    long long buffer_b_empty_waits; /* B tamponu boş olduğu için bekleme sayısı */

    double total_wait_time_ms;      /* Tüm iş parçacıklarının toplam bekleme süresi (ms) */
    struct timespec start_time;     /* Simülasyon başlangıç zamanı (CLOCK_MONOTONIC) */
    struct timespec end_time;       /* Simülasyon bitiş zamanı (CLOCK_MONOTONIC) */
} SimulationMetrics;

/* ============================================================================
 * Dairesel Tampon (Buffer) Fonksiyonları
 * ============================================================================ */

/* Tamponu belirtilen kapasite ve ad ile başlatır. Başarılıysa 0, hata varsa -1 döner. */
int buffer_init(Buffer *buf, int capacity, char name);

/* Tampona yeni eleman ekler. Kapanış durumunda veya hatada -1, başarıda 0 döner. */
int buffer_push(Buffer *buf, int item);

/* Tampondan eleman çeker. Kapanış durumunda veya hatada -1, başarıda 0 döner. */
int buffer_pop(Buffer *buf, int *item);

/* Kapanış bayrağını ayarlar ve bekleyen iş parçacıklarını deadlock olmadan uyandırır. */
void buffer_shutdown(Buffer *buf);

/* Tampondaki güncel eleman sayısını thread-safe olarak döner. */
int buffer_get_count(Buffer *buf);

/* Tamponun bellek ve senkronizasyon kaynaklarını serbest bırakır. */
void buffer_destroy(Buffer *buf);

/* ============================================================================
 * Yapılandırma (Config) Ayrıştırıcı Fonksiyonları
 * ============================================================================ */

/* SystemConfig yapısını varsayılan değerlerle ilklendirir. */
void config_init(SystemConfig *cfg);

/* Yapılandırma dosyasını ayrıştırır. Başarılıysa 0, hata varsa -1 döner. */
int config_parse(const char *filepath, SystemConfig *cfg);

/* SystemConfig içinde dinamik olarak ayrılmış belleği serbest bırakır. */
void config_free(SystemConfig *cfg);

/* Ayrıştırılan yapılandırma bilgilerini ekrana özet olarak yazdırır. */
void config_print(const SystemConfig *cfg);

/* ============================================================================
 * Thread-Safe Zaman Damgalı Loglama Fonksiyonları ve Makroları
 * ============================================================================ */

/* Loglama alt sistemini başlatır. log_filepath NULL ise yalnızca stdout kullanılır. */
int log_init(const char *log_filepath);

/* Zaman damgalı ve thread-safe log mesajı yazar. */
#ifdef __GNUC__
__attribute__((format(printf, 3, 4)))
#endif
void log_message(LogLevel level, const char *thread_id, const char *fmt, ...);

/* Loglama kaynaklarını kapatır ve temizler. */
void log_destroy(void);

/* Kullanım kolaylığı sağlayan loglama makroları */
#define LOG_INFO(tid, ...)  log_message(LOG_LEVEL_INFO,  (tid), __VA_ARGS__)
#define LOG_WARN(tid, ...)  log_message(LOG_LEVEL_WARN,  (tid), __VA_ARGS__)
#define LOG_ERROR(tid, ...) log_message(LOG_LEVEL_ERROR, (tid), __VA_ARGS__)

/* ============================================================================
 * Simülasyon Metrik Fonksiyonları
 * ============================================================================ */

/* Metrik yapısını ve mutex kilidini ilklendirir. Başarılıysa 0, hata varsa -1 döner. */
int metrics_init(SimulationMetrics *metrics);

/* Simülasyon başlangıç zamanını kaydeder. */
void metrics_start(SimulationMetrics *metrics);

/* Simülasyon bitiş zamanını kaydeder. */
void metrics_stop(SimulationMetrics *metrics);

/* Bir üretim işlemini ve ilgili tampon ekleme sayacını kaydeder. */
void metrics_record_produce(SimulationMetrics *metrics, BufferId buf_id);

/* Bir tüketim işlemini ve ilgili tampon çekme sayacını kaydeder. */
void metrics_record_consume(SimulationMetrics *metrics, BufferId buf_id);

/* Bir hibrit aktarım işlemini (giriş tamponundan çekme, çıkış tamponuna ekleme) kaydeder. */
void metrics_record_hybrid(SimulationMetrics *metrics, BufferId in_buf, BufferId out_buf);

/* Tampon dolu/boş bekleme olayını ve bekleme süresini (ms) kaydeder. */
void metrics_record_wait(SimulationMetrics *metrics, BufferId buf_id, int is_full_wait, double wait_ms);

/* Toplanan simülasyon metriklerini özet tablo halinde ekrana yazdırır. */
void metrics_print_summary(SimulationMetrics *metrics);

/* Metrik yapısına ait mutex kaynağını serbest bırakır. */
void metrics_destroy(SimulationMetrics *metrics);

#endif /* UTILS_H */
