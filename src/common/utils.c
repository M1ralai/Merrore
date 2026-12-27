#define _POSIX_C_SOURCE 200809L

#include "utils.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>

/* ============================================================================
 * Dahili Yardımcı Fonksiyonlar
 * ============================================================================ */

/* Sinyal kesintilerine (EINTR) karşı güvenli sem_wait sarmalayıcısı */
static int sem_wait_safe(sem_t *sem) {
    int ret;
    while ((ret = sem_wait(sem)) == -1 && errno == EINTR) {
        /* Sinyal nedeniyle yarıda kesildiyse beklemeye devam et */
    }
    return ret;
}

/* İki timespec arasındaki farkı milisaniye cinsinden hesaplar */
static double timespec_diff_ms(const struct timespec *start, const struct timespec *end) {
    double sec_diff  = (double)(end->tv_sec - start->tv_sec);
    double nsec_diff = (double)(end->tv_nsec - start->tv_nsec);
    return (sec_diff * 1000.0) + (nsec_diff / 1000000.0);
}

/* Metnin başındaki ve sonundaki boşluk karakterlerini yerinde kırpar */
static char *trim_whitespace(char *str) {
    char *end;

    if (str == NULL) {
        return NULL;
    }

    while (*str != '\0' && isspace((unsigned char)*str)) {
        str++;
    }

    if (*str == '\0') {
        return str;
    }

    end = str + strlen(str) - 1;
    while (end > str && isspace((unsigned char)*end)) {
        *end = '\0';
        end--;
    }

    return str;
}

/* Satırdaki '#' ve '//' yorumlarını ve '\r'/'\n' sonlarını temizler */
static void strip_comments_and_eol(char *line) {
    char *p;

    if (line == NULL) {
        return;
    }

    for (p = line; *p != '\0'; p++) {
        if (*p == '\r' || *p == '\n' || *p == '#') {
            *p = '\0';
            break;
        }
        if (*p == '/' && *(p + 1) == '/') {
            *p = '\0';
            break;
        }
    }
}

/* Metni strtol ile güvenli biçimde int değerine dönüştürür */
static int parse_int_strict(const char *str, int min_val, int *out_val) {
    char *endptr = NULL;
    long val;

    if (str == NULL || *str == '\0' || out_val == NULL) {
        return -1;
    }

    errno = 0;
    val = strtol(str, &endptr, 10);
    if (errno == ERANGE || endptr == str || *endptr != '\0') {
        return -1;
    }

    if (val < (long)min_val || val > (long)INT_MAX) {
        return -1;
    }

    *out_val = (int)val;
    return 0;
}

/* Tek karakterlik tampon kimliğini ('A' veya 'B') ayrıştırır */
static BufferId parse_buffer_token(const char *token) {
    if (token == NULL || token[0] == '\0' || token[1] != '\0') {
        return BUFFER_NONE;
    }
    if (token[0] == 'A') {
        return BUFFER_A;
    }
    if (token[0] == 'B') {
        return BUFFER_B;
    }
    return BUFFER_NONE;
}

/* İş parçacığı kimliğinin geçerli olup olmadığını denetler (boşluk içeremez) */
static int is_valid_thread_id(const char *id) {
    size_t len;
    size_t i;

    if (id == NULL || id[0] == '\0') {
        return 0;
    }

    /* Tek başına 'A' veya 'B' tampon adı olduğundan thread ID olamaz */
    if (parse_buffer_token(id) != BUFFER_NONE) {
        return 0;
    }

    len = strlen(id);
    if (len >= THREAD_ID_MAX_LEN) {
        return 0;
    }

    for (i = 0; i < len; i++) {
        unsigned char c = (unsigned char)id[i];
        if (!isalnum(c) && c != '_' && c != '-') {
            return 0;
        }
    }

    return 1;
}

/* Belirtilen ID'ye sahip thread kaydını bulur, yoksa yeni kayıt oluşturur */
static ThreadConfig *find_or_create_thread(SystemConfig *cfg, const char *id) {
    size_t i;
    size_t new_cap;
    ThreadConfig *new_arr;
    ThreadConfig *entry;

    for (i = 0; i < cfg->thread_count; i++) {
        if (strcmp(cfg->threads[i].id, id) == 0) {
            return &cfg->threads[i];
        }
    }

    if (cfg->thread_count >= cfg->thread_capacity) {
        new_cap = (cfg->thread_capacity == 0) ? 8 : (cfg->thread_capacity * 2);
        new_arr = (ThreadConfig *)realloc(cfg->threads, new_cap * sizeof(ThreadConfig));
        if (new_arr == NULL) {
            return NULL;
        }
        cfg->threads = new_arr;
        cfg->thread_capacity = new_cap;
    }

    entry = &cfg->threads[cfg->thread_count++];
    memset(entry, 0, sizeof(*entry));
    strncpy(entry->id, id, THREAD_ID_MAX_LEN - 1);
    entry->id[THREAD_ID_MAX_LEN - 1] = '\0';
    entry->type = THREAD_UNKNOWN;
    entry->input_buffer = BUFFER_NONE;
    entry->output_buffer = BUFFER_NONE;
    entry->work_time_ms = 0;

    return entry;
}

/* ============================================================================
 * Dairesel Tampon (Buffer) Gerçekleştirimi
 * ============================================================================ */

int buffer_init(Buffer *buf, int capacity, char name) {
    if (buf == NULL || capacity <= 0 || (name != 'A' && name != 'B')) {
        return -1;
    }

    memset(buf, 0, sizeof(*buf));
    buf->data = (int *)calloc((size_t)capacity, sizeof(int));
    if (buf->data == NULL) {
        return -1;
    }

    buf->capacity = capacity;
    buf->in = 0;
    buf->out = 0;
    buf->count = 0;
    buf->name = name;
    buf->shutdown = 0;

    if (pthread_mutex_init(&buf->mutex, NULL) != 0) {
        free(buf->data);
        buf->data = NULL;
        return -1;
    }

    if (sem_init(&buf->empty, 0, (unsigned int)capacity) != 0) {
        pthread_mutex_destroy(&buf->mutex);
        free(buf->data);
        buf->data = NULL;
        return -1;
    }

    if (sem_init(&buf->full, 0, 0U) != 0) {
        sem_destroy(&buf->empty);
        pthread_mutex_destroy(&buf->mutex);
        free(buf->data);
        buf->data = NULL;
        return -1;
    }

    return 0;
}

int buffer_push(Buffer *buf, int item) {
    if (buf == NULL || buf->data == NULL) {
        return -1;
    }

    /* Kapanış başladıysa semafora girmeden hızlı çıkış yap */
    pthread_mutex_lock(&buf->mutex);
    if (buf->shutdown) {
        pthread_mutex_unlock(&buf->mutex);
        return -1;
    }
    pthread_mutex_unlock(&buf->mutex);

    /* Boş yuva olana kadar bekle */
    if (sem_wait_safe(&buf->empty) != 0) {
        return -1;
    }

    pthread_mutex_lock(&buf->mutex);
    if (buf->shutdown) {
        pthread_mutex_unlock(&buf->mutex);
        /* Bekleyen diğer üreticileri de zincirleme uyandır */
        sem_post(&buf->empty);
        return -1;
    }

    buf->data[buf->in] = item;
    buf->in = (buf->in + 1) % buf->capacity;
    buf->count++;

    pthread_mutex_unlock(&buf->mutex);

    /* Dolu yuva sayısını artır */
    sem_post(&buf->full);
    return 0;
}

int buffer_pop(Buffer *buf, int *item) {
    if (buf == NULL || buf->data == NULL || item == NULL) {
        return -1;
    }

    /* Kapanış başladıysa semafora girmeden hızlı çıkış yap */
    pthread_mutex_lock(&buf->mutex);
    if (buf->shutdown) {
        pthread_mutex_unlock(&buf->mutex);
        return -1;
    }
    pthread_mutex_unlock(&buf->mutex);

    /* Dolu yuva olana kadar bekle */
    if (sem_wait_safe(&buf->full) != 0) {
        return -1;
    }

    pthread_mutex_lock(&buf->mutex);
    if (buf->shutdown) {
        pthread_mutex_unlock(&buf->mutex);
        /* Bekleyen diğer tüketicileri de zincirleme uyandır */
        sem_post(&buf->full);
        return -1;
    }

    *item = buf->data[buf->out];
    buf->out = (buf->out + 1) % buf->capacity;
    buf->count--;

    pthread_mutex_unlock(&buf->mutex);

    /* Boş yuva sayısını artır */
    sem_post(&buf->empty);
    return 0;
}

void buffer_shutdown(Buffer *buf) {
    if (buf == NULL) {
        return;
    }

    pthread_mutex_lock(&buf->mutex);
    buf->shutdown = 1;
    pthread_mutex_unlock(&buf->mutex);

    /* Semaforlarda bekleyen ilk iş parçacıklarını uyandır (zincirleme uyanış başlar) */
    sem_post(&buf->empty);
    sem_post(&buf->full);
}

int buffer_get_count(Buffer *buf) {
    int current_count;

    if (buf == NULL) {
        return -1;
    }

    pthread_mutex_lock(&buf->mutex);
    current_count = buf->count;
    pthread_mutex_unlock(&buf->mutex);

    return current_count;
}

void buffer_destroy(Buffer *buf) {
    if (buf == NULL) {
        return;
    }

    sem_destroy(&buf->full);
    sem_destroy(&buf->empty);
    pthread_mutex_destroy(&buf->mutex);

    free(buf->data);
    buf->data = NULL;
    buf->capacity = 0;
    buf->in = 0;
    buf->out = 0;
    buf->count = 0;
    buf->shutdown = 1;
}

/* ============================================================================
 * Yapılandırma (Config) Ayrıştırıcı Gerçekleştirimi
 * ============================================================================ */

void config_init(SystemConfig *cfg) {
    if (cfg == NULL) {
        return;
    }

    memset(cfg, 0, sizeof(*cfg));
    cfg->buffer_a_size = 0;
    cfg->buffer_b_size = 0;
    cfg->duration_sec = 0;
    cfg->threads = NULL;
    cfg->thread_count = 0;
    cfg->thread_capacity = 0;
}

/* A[22] veya B[12] biçimindeki tampon boyutu satırını ayrıştırır */
static int parse_buffer_size_line(char *line, SystemConfig *cfg) {
    char *lbracket = strchr(line, '[');
    char *rbracket = strchr(line, ']');
    char *name_part;
    char *size_part;
    char *trailing;
    BufferId buf_id;
    int size_val = 0;

    if (lbracket == NULL || rbracket == NULL || rbracket < lbracket) {
        return -1;
    }

    *lbracket = '\0';
    *rbracket = '\0';

    name_part = trim_whitespace(line);
    size_part = trim_whitespace(lbracket + 1);
    trailing  = trim_whitespace(rbracket + 1);

    if (*trailing != '\0') {
        return -1;
    }

    buf_id = parse_buffer_token(name_part);
    if (buf_id == BUFFER_NONE) {
        return -1;
    }

    if (parse_int_strict(size_part, 1, &size_val) != 0) {
        return -1;
    }

    if (buf_id == BUFFER_A) {
        cfg->buffer_a_size = size_val;
    } else {
        cfg->buffer_b_size = size_val;
    }

    return 0;
}

/* P1>A, A>C1 veya B>C3>A biçimindeki yönlendirme satırını ayrıştırır */
static int parse_route_line(char *line, SystemConfig *cfg) {
    char *gt1 = strchr(line, '>');
    char *gt2 = NULL;
    char *part1;
    char *part2;
    char *part3;
    ThreadConfig *tc;

    if (gt1 == NULL) {
        return -1;
    }

    gt2 = strchr(gt1 + 1, '>');
    if (gt2 != NULL) {
        /* Üç parçalı hibrit tanımı: B>C3>A (veya A>C3>B) */
        if (strchr(gt2 + 1, '>') != NULL) {
            return -1;
        }

        *gt1 = '\0';
        *gt2 = '\0';

        part1 = trim_whitespace(line);
        part2 = trim_whitespace(gt1 + 1);
        part3 = trim_whitespace(gt2 + 1);

        BufferId in_buf  = parse_buffer_token(part1);
        BufferId out_buf = parse_buffer_token(part3);

        if (in_buf == BUFFER_NONE || out_buf == BUFFER_NONE || !is_valid_thread_id(part2)) {
            return -1;
        }

        tc = find_or_create_thread(cfg, part2);
        if (tc == NULL) {
            return -1;
        }

        tc->type = THREAD_HYBRID;
        tc->input_buffer = in_buf;
        tc->output_buffer = out_buf;
        return 0;
    }

    /* İki parçalı tanım: P1>A (üretici) veya A>C1 (tüketici) */
    *gt1 = '\0';
    part1 = trim_whitespace(line);
    part2 = trim_whitespace(gt1 + 1);

    BufferId left_buf  = parse_buffer_token(part1);
    BufferId right_buf = parse_buffer_token(part2);

    if (left_buf == BUFFER_NONE && right_buf != BUFFER_NONE) {
        /* Üretici: P1>A */
        if (!is_valid_thread_id(part1)) {
            return -1;
        }
        tc = find_or_create_thread(cfg, part1);
        if (tc == NULL) {
            return -1;
        }
        tc->type = THREAD_PRODUCER;
        tc->input_buffer = BUFFER_NONE;
        tc->output_buffer = right_buf;
        return 0;
    }

    if (left_buf != BUFFER_NONE && right_buf == BUFFER_NONE) {
        /* Tüketici: A>C1 */
        if (!is_valid_thread_id(part2)) {
            return -1;
        }
        tc = find_or_create_thread(cfg, part2);
        if (tc == NULL) {
            return -1;
        }
        tc->type = THREAD_CONSUMER;
        tc->input_buffer = left_buf;
        tc->output_buffer = BUFFER_NONE;
        return 0;
    }

    return -1;
}

/* t:20 veya P1:2 / C1:2 biçimindeki süre satırını ayrıştırır */
static int parse_colon_line(char *line, SystemConfig *cfg) {
    char *colon = strchr(line, ':');
    char *key;
    char *val_str;
    int val = 0;
    ThreadConfig *tc;

    if (colon == NULL || strchr(colon + 1, ':') != NULL) {
        return -1;
    }

    *colon = '\0';
    key     = trim_whitespace(line);
    val_str = trim_whitespace(colon + 1);

    if (strcmp(key, "t") == 0) {
        if (parse_int_strict(val_str, 1, &val) != 0) {
            return -1;
        }
        cfg->duration_sec = val;
        return 0;
    }

    if (!is_valid_thread_id(key)) {
        return -1;
    }

    if (parse_int_strict(val_str, 0, &val) != 0) {
        return -1;
    }

    tc = find_or_create_thread(cfg, key);
    if (tc == NULL) {
        return -1;
    }

    tc->work_time_ms = val;
    return 0;
}

/* Tampon, tanımlı iş parçacıklarından en az biri tarafından kullanılıyor mu? */
static int is_buffer_used(const SystemConfig *cfg, BufferId id) {
    size_t i;

    for (i = 0; i < cfg->thread_count; i++) {
        if (cfg->threads[i].input_buffer == id || cfg->threads[i].output_buffer == id) {
            return 1;
        }
    }

    return 0;
}

int config_parse(const char *filepath, SystemConfig *cfg) {
    FILE *fp;
    char line_buf[512];
    size_t i;

    if (filepath == NULL || cfg == NULL) {
        return -1;
    }

    config_free(cfg);
    config_init(cfg);

    fp = fopen(filepath, "r");
    if (fp == NULL) {
        return -1;
    }

    while (fgets(line_buf, (int)sizeof(line_buf), fp) != NULL) {
        char *line;
        int rc = -1;

        strip_comments_and_eol(line_buf);
        line = trim_whitespace(line_buf);

        if (*line == '\0') {
            continue;
        }

        if (strchr(line, '[') != NULL) {
            rc = parse_buffer_size_line(line, cfg);
        } else if (strchr(line, '>') != NULL) {
            rc = parse_route_line(line, cfg);
        } else if (strchr(line, ':') != NULL) {
            rc = parse_colon_line(line, cfg);
        }

        if (rc != 0) {
            fclose(fp);
            config_free(cfg);
            return -1;
        }
    }

    fclose(fp);

    /* Yalnızca bir tamponla çalışan deneylerde (ör. sadece A[6]) diğeri dosyada
     * verilmeyebilir. Hiçbir iş parçacığı kullanmıyorsa bu hata sayılmaz: tampon,
     * simülasyon boyunca boş kalacak 1 yuvayla oluşturulur */
    if (cfg->buffer_a_size == 0 && !is_buffer_used(cfg, BUFFER_A)) {
        cfg->buffer_a_size = 1;
    }
    if (cfg->buffer_b_size == 0 && !is_buffer_used(cfg, BUFFER_B)) {
        cfg->buffer_b_size = 1;
    }

    /* Zorunlu sistem parametrelerinin bütünlüğünü doğrula */
    if (cfg->buffer_a_size <= 0 || cfg->buffer_b_size <= 0 || cfg->duration_sec <= 0) {
        config_free(cfg);
        return -1;
    }

    /* Tanımlı tüm iş parçacıklarının geçerli bir role sahip olduğunu doğrula */
    for (i = 0; i < cfg->thread_count; i++) {
        if (cfg->threads[i].type == THREAD_UNKNOWN) {
            config_free(cfg);
            return -1;
        }
    }

    return 0;
}

void config_free(SystemConfig *cfg) {
    if (cfg == NULL) {
        return;
    }

    free(cfg->threads);
    cfg->threads = NULL;
    cfg->thread_count = 0;
    cfg->thread_capacity = 0;
    cfg->buffer_a_size = 0;
    cfg->buffer_b_size = 0;
    cfg->duration_sec = 0;
}

static const char *thread_type_to_str(ThreadType type) {
    switch (type) {
        case THREAD_PRODUCER: return "PRODUCER";
        case THREAD_CONSUMER: return "CONSUMER";
        case THREAD_HYBRID:   return "HYBRID";
        default:              return "UNKNOWN";
    }
}

void config_print(const SystemConfig *cfg) {
    size_t i;

    if (cfg == NULL) {
        return;
    }

    printf("================ SISTEM YAPILANDIRMASI ================\n");
    printf("Buffer A Kapasitesi : %d\n", cfg->buffer_a_size);
    printf("Buffer B Kapasitesi : %d\n", cfg->buffer_b_size);
    printf("Simulasyon Suresi   : %d sn\n", cfg->duration_sec);
    printf("Is Parcacigi Sayisi : %zu\n", cfg->thread_count);
    printf("-------------------------------------------------------\n");

    for (i = 0; i < cfg->thread_count; i++) {
        const ThreadConfig *t = &cfg->threads[i];
        printf("  %-6s | %-8s | In: %c | Out: %c | Sure: %d ms\n",
               t->id,
               thread_type_to_str(t->type),
               (t->input_buffer == BUFFER_NONE) ? '-' : (char)t->input_buffer,
               (t->output_buffer == BUFFER_NONE) ? '-' : (char)t->output_buffer,
               t->work_time_ms);
    }
    printf("=======================================================\n");
}

/* ============================================================================
 * Thread-Safe Zaman Damgalı Loglama Gerçekleştirimi
 * ============================================================================ */

static pthread_mutex_t g_log_mutex = PTHREAD_MUTEX_INITIALIZER;
static FILE *g_log_file = NULL;
static struct timespec g_log_start_mono = {0, 0};
static int g_log_initialized = 0;

static const char *log_level_to_str(LogLevel level) {
    switch (level) {
        case LOG_LEVEL_INFO:  return "INFO";
        case LOG_LEVEL_WARN:  return "WARN";
        case LOG_LEVEL_ERROR: return "ERROR";
        default:              return "INFO";
    }
}

int log_init(const char *log_filepath) {
    pthread_mutex_lock(&g_log_mutex);

    if (g_log_file != NULL) {
        fclose(g_log_file);
        g_log_file = NULL;
    }

    if (log_filepath != NULL && log_filepath[0] != '\0') {
        g_log_file = fopen(log_filepath, "w");
        if (g_log_file == NULL) {
            pthread_mutex_unlock(&g_log_mutex);
            return -1;
        }
    }

    clock_gettime(CLOCK_MONOTONIC, &g_log_start_mono);
    g_log_initialized = 1;

    pthread_mutex_unlock(&g_log_mutex);
    return 0;
}

void log_message(LogLevel level, const char *thread_id, const char *fmt, ...) {
    struct timespec now_real;
    struct timespec now_mono;
    struct tm local_tm;
    char msg_buf[LOG_MSG_MAX_LEN];
    va_list args;
    double elapsed_sec;
    long real_ms;
    const char *tid = (thread_id != NULL && thread_id[0] != '\0') ? thread_id : "MAIN";

    if (fmt == NULL) {
        return;
    }

    va_start(args, fmt);
    vsnprintf(msg_buf, sizeof(msg_buf), fmt, args);
    va_end(args);

    clock_gettime(CLOCK_REALTIME, &now_real);
    clock_gettime(CLOCK_MONOTONIC, &now_mono);
    localtime_r(&now_real.tv_sec, &local_tm);
    real_ms = now_real.tv_nsec / 1000000L;

    pthread_mutex_lock(&g_log_mutex);

    if (!g_log_initialized) {
        g_log_start_mono = now_mono;
        g_log_initialized = 1;
    }

    elapsed_sec = timespec_diff_ms(&g_log_start_mono, &now_mono) / 1000.0;
    if (elapsed_sec < 0.0) {
        elapsed_sec = 0.0;
    }

    fprintf(stdout, "[%02d:%02d:%02d.%03ld] [+%06.3fs] [%-5s] [%s] %s\n",
            local_tm.tm_hour,
            local_tm.tm_min,
            local_tm.tm_sec,
            real_ms,
            elapsed_sec,
            log_level_to_str(level),
            tid,
            msg_buf);
    fflush(stdout);

    if (g_log_file != NULL) {
        fprintf(g_log_file, "[%02d:%02d:%02d.%03ld] [+%06.3fs] [%-5s] [%s] %s\n",
                local_tm.tm_hour,
                local_tm.tm_min,
                local_tm.tm_sec,
                real_ms,
                elapsed_sec,
                log_level_to_str(level),
                tid,
                msg_buf);
        fflush(g_log_file);
    }

    pthread_mutex_unlock(&g_log_mutex);
}

void log_destroy(void) {
    pthread_mutex_lock(&g_log_mutex);

    if (g_log_file != NULL) {
        fflush(g_log_file);
        fclose(g_log_file);
        g_log_file = NULL;
    }
    g_log_initialized = 0;

    pthread_mutex_unlock(&g_log_mutex);
}

/* ============================================================================
 * Simülasyon Metrikleri Gerçekleştirimi
 * ============================================================================ */

int metrics_init(SimulationMetrics *metrics) {
    if (metrics == NULL) {
        return -1;
    }

    memset(metrics, 0, sizeof(*metrics));
    if (pthread_mutex_init(&metrics->mutex, NULL) != 0) {
        return -1;
    }

    return 0;
}

void metrics_start(SimulationMetrics *metrics) {
    if (metrics == NULL) {
        return;
    }

    pthread_mutex_lock(&metrics->mutex);
    clock_gettime(CLOCK_MONOTONIC, &metrics->start_time);
    pthread_mutex_unlock(&metrics->mutex);
}

void metrics_stop(SimulationMetrics *metrics) {
    if (metrics == NULL) {
        return;
    }

    pthread_mutex_lock(&metrics->mutex);
    clock_gettime(CLOCK_MONOTONIC, &metrics->end_time);
    pthread_mutex_unlock(&metrics->mutex);
}

void metrics_record_produce(SimulationMetrics *metrics, BufferId buf_id) {
    if (metrics == NULL) {
        return;
    }

    pthread_mutex_lock(&metrics->mutex);
    metrics->produced_count++;
    if (buf_id == BUFFER_A) {
        metrics->buffer_a_pushed++;
    } else if (buf_id == BUFFER_B) {
        metrics->buffer_b_pushed++;
    }
    pthread_mutex_unlock(&metrics->mutex);
}

void metrics_record_consume(SimulationMetrics *metrics, BufferId buf_id) {
    if (metrics == NULL) {
        return;
    }

    pthread_mutex_lock(&metrics->mutex);
    metrics->consumed_count++;
    if (buf_id == BUFFER_A) {
        metrics->buffer_a_popped++;
    } else if (buf_id == BUFFER_B) {
        metrics->buffer_b_popped++;
    }
    pthread_mutex_unlock(&metrics->mutex);
}

void metrics_record_hybrid(SimulationMetrics *metrics, BufferId in_buf, BufferId out_buf) {
    if (metrics == NULL) {
        return;
    }

    pthread_mutex_lock(&metrics->mutex);
    metrics->hybrid_transfer_count++;
    if (in_buf == BUFFER_A) {
        metrics->buffer_a_popped++;
    } else if (in_buf == BUFFER_B) {
        metrics->buffer_b_popped++;
    }
    if (out_buf == BUFFER_A) {
        metrics->buffer_a_pushed++;
    } else if (out_buf == BUFFER_B) {
        metrics->buffer_b_pushed++;
    }
    pthread_mutex_unlock(&metrics->mutex);
}

void metrics_record_wait(SimulationMetrics *metrics, BufferId buf_id, int is_full_wait, double wait_ms) {
    if (metrics == NULL) {
        return;
    }

    pthread_mutex_lock(&metrics->mutex);
    if (buf_id == BUFFER_A) {
        if (is_full_wait) {
            metrics->buffer_a_full_waits++;
        } else {
            metrics->buffer_a_empty_waits++;
        }
    } else if (buf_id == BUFFER_B) {
        if (is_full_wait) {
            metrics->buffer_b_full_waits++;
        } else {
            metrics->buffer_b_empty_waits++;
        }
    }

    if (wait_ms > 0.0) {
        metrics->total_wait_time_ms += wait_ms;
    }
    pthread_mutex_unlock(&metrics->mutex);
}

void metrics_print_summary(SimulationMetrics *metrics) {
    double elapsed_sec = 0.0;

    if (metrics == NULL) {
        return;
    }

    pthread_mutex_lock(&metrics->mutex);

    if (metrics->end_time.tv_sec != 0 || metrics->end_time.tv_nsec != 0) {
        elapsed_sec = timespec_diff_ms(&metrics->start_time, &metrics->end_time) / 1000.0;
    }

    printf("\n================= SIMULASYON METRIKLERI =================\n");
    printf("Gecen Sure              : %.3f sn\n", elapsed_sec);
    printf("Toplam Uretim           : %lld\n", metrics->produced_count);
    printf("Toplam Tuketim          : %lld\n", metrics->consumed_count);
    printf("Toplam Hibrit Aktarim   : %lld\n", metrics->hybrid_transfer_count);
    printf("Toplam Bekleme Suresi   : %.3f ms\n", metrics->total_wait_time_ms);
    printf("---------------------------------------------------------\n");
    printf("Buffer A -> Eklenen: %lld | Cekilen: %lld | Dolu Bekleme: %lld | Bos Bekleme: %lld\n",
           metrics->buffer_a_pushed,
           metrics->buffer_a_popped,
           metrics->buffer_a_full_waits,
           metrics->buffer_a_empty_waits);
    printf("Buffer B -> Eklenen: %lld | Cekilen: %lld | Dolu Bekleme: %lld | Bos Bekleme: %lld\n",
           metrics->buffer_b_pushed,
           metrics->buffer_b_popped,
           metrics->buffer_b_full_waits,
           metrics->buffer_b_empty_waits);
    printf("=========================================================\n");

    pthread_mutex_unlock(&metrics->mutex);
}

void metrics_destroy(SimulationMetrics *metrics) {
    if (metrics == NULL) {
        return;
    }

    pthread_mutex_destroy(&metrics->mutex);
}
