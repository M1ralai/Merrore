/* ============================================================================
 * Sakarya Üniversitesi - İşletim Sistemleri Dönem Projesi
 * consumer.c - Tüketici (Consumer) ve Hibrit (Consumer + Producer) iş parçacığı
 *
 * Görev:
 *   - Tüketici (ör. A>C1): Tampondan veri alır, work_time_ms kadar bekleyerek
 *     işlemeyi simüle eder.
 *   - Hibrit   (ör. B>C3>A): Giriş tamponundan aldığı veriyi işler ve hedef
 *     (çıkış) tamponuna ekler.
 *   - Deney 3 (deadlock_mode = 1): Hibrit, giriş tamponunun kilidini elinde
 *     TUTARKEN çıkış tamponunun kilidini ister (tut-ve-bekle). İki hibrit zıt
 *     yönlerde çalıştığında (A>C3>B ve B>C4>A) kilitler zıt sırada alınır:
 *         C3: lock(A) ... lock(B)      C4: lock(B) ... lock(A)
 *     => döngüsel bekleme (circular wait) => DEADLOCK.
 *   - Normal modda hibrit hiçbir zaman iki kilidi aynı anda tutmaz; böylece
 *     "tut-ve-bekle" koşulu kırılır ve deadlock oluşamaz.
 *   - Tüm kilit alma/bırakma ve tüketim adımları loglanır.
 * ============================================================================ */
#define _GNU_SOURCE

#include <stdlib.h>
#include <semaphore.h>

#include "threads.h"

/* ----------------------------------------------------------------------------
 * Düz tüketici döngüsü: wait(full) -> lock -> al -> unlock -> post(empty) -> işle
 * ---------------------------------------------------------------------------- */
static void run_consumer(ThreadArgs *args) {
    const char *tid = args->cfg->id;
    Buffer *in      = args->in_buf;

    while (!sim_should_stop(args->ctrl)) {
        int item;

        /* 1) Tamponda veri olmasını bekle (tampon boşsa burada bekleriz) */
        if (sync_wait_semaphore(args, in, 0) != 0) {
            break;
        }

        /* 2) Kritik bölge: tampon kilidini al */
        if (sync_lock_buffer(args, in, NULL) != 0) {
            sem_post(&in->full);              /* Ayrılan dolu yuvayı geri ver */
            break;
        }

        if (in->shutdown) {
            sync_unlock_buffer(args, in);
            sem_post(&in->full);
            break;
        }

        /* 3) Dairesel tampondan oku */
        item = buffer_take_locked(in);
        LOG_INFO(tid, "Buffer %c'den %d alindi (doluluk: %d/%d)",
                 in->name, item, in->count, in->capacity);

        /* 4) Kilidi bırak, üreticilere "boş yuva var" sinyali ver */
        sync_unlock_buffer(args, in);
        sem_post(&in->empty);

        args->stats.consumed++;
        metrics_record_consume(args->metrics, (BufferId)in->name);

        /* 5) İşlemeyi simüle et (kilit dışında - diğer thread'leri bloklamaz) */
        LOG_INFO(tid, "Oge tuketiliyor: %d (%d ms isleniyor)", item, args->cfg->work_time_ms);
        if (sim_sleep_ms(args->ctrl, args->cfg->work_time_ms) != 0) {
            LOG_INFO(tid, "Durdurma istegi: %d degerinin islenmesi yarida kesildi", item);
            break;
        }
        LOG_INFO(tid, "Oge tuketildi: %d", item);
    }
}

/* ----------------------------------------------------------------------------
 * Hibrit - NORMAL mod (deadlock'tan kaçınan sürüm)
 *   Girişten al (yalnızca giriş kilidi) -> işle (kilitsiz) -> çıkışa ekle
 *   (yalnızca çıkış kilidi). Aynı anda en fazla bir kilit tutulur.
 * ---------------------------------------------------------------------------- */
static void run_hybrid_normal(ThreadArgs *args) {
    const char *tid = args->cfg->id;
    Buffer *in      = args->in_buf;
    Buffer *out     = args->out_buf;

    while (!sim_should_stop(args->ctrl)) {
        int item, processed;

        /* 1) Girişte veri, çıkışta boş yer ayır (işlenen veri asla askıda kalmasın) */
        if (sync_wait_semaphore(args, in, 0) != 0) {
            break;
        }
        if (sync_wait_semaphore(args, out, 1) != 0) {
            sem_post(&in->full);
            break;
        }

        /* 2) Giriş tamponundan tüket */
        if (sync_lock_buffer(args, in, NULL) != 0) {
            sem_post(&in->full);
            sem_post(&out->empty);
            break;
        }
        item = buffer_take_locked(in);
        LOG_INFO(tid, "Buffer %c'den %d alindi (doluluk: %d/%d)",
                 in->name, item, in->count, in->capacity);
        sync_unlock_buffer(args, in);
        sem_post(&in->empty);
        args->stats.consumed++;

        /* 3) Veriyi işle (kilitsiz bölge) */
        processed = HYBRID_TRANSFORM(item);
        LOG_INFO(tid, "Oge isleniyor: %d -> %d (%d ms)", item, processed,
                 args->cfg->work_time_ms);
        sim_sleep_ms(args->ctrl, args->cfg->work_time_ms);

        /* 4) İşlenen veriyi hedef tampona ekle (yuva önceden ayrıldı) */
        if (sync_lock_buffer(args, out, NULL) != 0) {
            sem_post(&out->empty);
            args->stats.dropped++;
            LOG_WARN(tid, "Durdurma istegi: islenen %d degeri Buffer %c'ye eklenemedi",
                     processed, out->name);
            break;
        }
        buffer_put_locked(out, processed);
        LOG_INFO(tid, "%d -> Buffer %c'ye eklendi (doluluk: %d/%d)",
                 processed, out->name, out->count, out->capacity);
        sync_unlock_buffer(args, out);
        sem_post(&out->full);

        args->stats.transferred++;
        metrics_record_hybrid(args->metrics, (BufferId)in->name, (BufferId)out->name);
    }
}

/* ----------------------------------------------------------------------------
 * Hibrit - DEADLOCK modu (Deney 3)
 *   lock(giriş) -> al -> işle (KİLİT TUTULUYOR) -> lock(çıkış) -> ekle
 *   -> unlock(çıkış) -> unlock(giriş)
 *   Zıt yönlü iki hibrit kilitleri zıt sırada alır => Coffman koşullarının
 *   dördü de (karşılıklı dışlama, tut-ve-bekle, kesintisizlik, döngüsel
 *   bekleme) sağlanır ve deadlock oluşur. sync_lock_buffer, eşik süresi
 *   aşıldığında "DEADLOCK SUPHESI" uyarısı basar; süre dolunca durdurma
 *   bayrağı sayesinde kilitler bırakılır ve program yine temizce kapanır.
 * ---------------------------------------------------------------------------- */
static void run_hybrid_deadlock(ThreadArgs *args) {
    const char *tid = args->cfg->id;
    Buffer *in      = args->in_buf;
    Buffer *out     = args->out_buf;
    int hold_ms     = args->cfg->work_time_ms;

    /* Yarış penceresini genişletmek için ilk kilidi en az belirli süre tut */
    if (hold_ms < DEADLOCK_MIN_WINDOW_MS) {
        hold_ms = DEADLOCK_MIN_WINDOW_MS;
    }

    while (!sim_should_stop(args->ctrl)) {
        int item, processed;

        /* 1) Semafor yuvalarını ayır (mutex tutulmadan - semafor kaynaklı
         *    farklı bir kilitlenme oluşmasın, deney yalnızca mutex sırasını ölçsün) */
        if (sync_wait_semaphore(args, in, 0) != 0) {
            break;
        }
        if (sync_wait_semaphore(args, out, 1) != 0) {
            sem_post(&in->full);
            break;
        }

        /* 2) BİRİNCİ kilit: giriş tamponu */
        if (sync_lock_buffer(args, in, NULL) != 0) {
            sem_post(&in->full);
            sem_post(&out->empty);
            break;
        }
        item = buffer_take_locked(in);
        processed = HYBRID_TRANSFORM(item);
        LOG_INFO(tid, "[DEADLOCK MODU] Buffer %c'den %d alindi, Buffer %c kilidi ELDE TUTULARAK "
                      "isleniyor (%d ms)", in->name, item, in->name, hold_ms);

        /* 3) Kilidi bırakmadan işle (tut-ve-bekle penceresi) */
        sim_sleep_ms(args->ctrl, hold_ms);

        /* 4) İKİNCİ kilit: çıkış tamponu (karşı hibrit ile ZIT sırada) */
        LOG_INFO(tid, "[DEADLOCK MODU] Buffer %c kilidi tutuluyor, Buffer %c kilidi isteniyor",
                 in->name, out->name);
        if (sync_lock_buffer(args, out, in) != 0) {
            /* Durdurma geldi: elimizdeki kilidi ve ayrılmış yuvaları geri ver */
            sync_unlock_buffer(args, in);
            sem_post(&in->empty);     /* Girişten öğe alınmıştı: boş yuva oluştu */
            sem_post(&out->empty);    /* Çıkışta ayrılan yuva kullanılmadı        */
            args->stats.consumed++;
            args->stats.dropped++;
            LOG_WARN(tid, "Durdurma istegi: deadlock beklemesinden cikildi, %d degeri birakildi",
                     processed);
            break;
        }

        /* 5) İki kilit birden tutuluyor: aktarımı tamamla */
        buffer_put_locked(out, processed);
        LOG_INFO(tid, "%d -> Buffer %c'ye eklendi (doluluk: %d/%d)",
                 processed, out->name, out->count, out->capacity);

        /* 6) Kilitleri ters sırada bırak ve semaforları bildir */
        sync_unlock_buffer(args, out);
        sync_unlock_buffer(args, in);
        sem_post(&in->empty);
        sem_post(&out->full);

        args->stats.consumed++;
        args->stats.transferred++;
        metrics_record_hybrid(args->metrics, (BufferId)in->name, (BufferId)out->name);
    }
}

/* ----------------------------------------------------------------------------
 * İş parçacığı giriş noktası: ThreadConfig türüne göre uygun döngüyü seçer
 * ---------------------------------------------------------------------------- */
void *consumer_thread(void *arg) {
    ThreadArgs *args = (ThreadArgs *)arg;
    const char *tid  = args->cfg->id;

    if (args->cfg->type == THREAD_HYBRID) {
        LOG_INFO(tid, "Hibrit basladi: Buffer %c -> %s -> Buffer %c, isleme suresi %d ms, mod: %s",
                 args->in_buf->name, tid, args->out_buf->name, args->cfg->work_time_ms,
                 args->ctrl->deadlock_mode ? "DEADLOCK (zit sirali kilit)" : "NORMAL");

        if (args->ctrl->deadlock_mode) {
            run_hybrid_deadlock(args);
        } else {
            run_hybrid_normal(args);
        }

        LOG_INFO(tid, "Hibrit sonlaniyor (tuketilen: %lld, aktarilan: %lld)",
                 args->stats.consumed, args->stats.transferred);
    } else {
        LOG_INFO(tid, "Tuketici basladi: kaynak Buffer %c, isleme suresi %d ms",
                 args->in_buf->name, args->cfg->work_time_ms);

        run_consumer(args);

        LOG_INFO(tid, "Tuketici sonlaniyor (toplam tuketim: %lld)", args->stats.consumed);
    }

    return NULL;
}
