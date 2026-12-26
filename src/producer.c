/* ============================================================================
 * Sakarya Üniversitesi - İşletim Sistemleri Dönem Projesi
 * producer.c - Üretici (Producer) iş parçacığı
 *
 * Görev:
 *   - Belirtilen milisaniye aralığıyla (usleep) rastgele tamsayılar üretir.
 *   - Üretilen değeri hedef tampona (A veya B) klasik semafor + mutex
 *     protokolüyle ekler:  wait(empty) -> lock(mutex) -> ekle -> unlock -> post(full)
 *   - Kilit alma / bırakma ve üretim adımlarını loglar.
 *   - Simülasyon süresi (t sn) dolduğunda veya durdurma bayrağı kalktığında
 *     tuttuğu kaynakları (kilit / ayrılmış semafor yuvası) geri bırakarak
 *     temizce sonlanır.
 * ============================================================================ */
#define _GNU_SOURCE

#include <stdlib.h>
#include <semaphore.h>

#include "threads.h"

void *producer_thread(void *arg) {
    ThreadArgs *args = (ThreadArgs *)arg;
    const char *tid  = args->cfg->id;
    Buffer *out      = args->out_buf;

    LOG_INFO(tid, "Uretici basladi -> hedef Buffer %c, uretim araligi %d ms",
             out->name, args->cfg->work_time_ms);

    /* Ana üretim döngüsü: süre dolana veya durdurma bayrağı kalkana kadar */
    while (!sim_should_stop(args->ctrl)) {

        /* 1) Rastgele tamsayı üret (rand_r: thread-safe, thread'e özel tohum) */
        int item = (int)(rand_r(&args->seed) % PRODUCER_MAX_VALUE) + 1;
        LOG_INFO(tid, "Oge uretildi: %d", item);

        /* 2) Tamponda boş yer olmasını bekle (tampon doluysa burada bekleriz).
         *    Durdurma gelirse semafor tüketilmeden -1 döner. */
        if (sync_wait_semaphore(args, out, 1) != 0) {
            args->stats.dropped++;
            LOG_INFO(tid, "Durdurma istegi: %d degeri tampona eklenmeden birakildi", item);
            break;
        }

        /* 3) Kritik bölgeye gir: tampon mutex'ini al (loglanır) */
        if (sync_lock_buffer(args, out, NULL) != 0) {
            sem_post(&out->empty);            /* Ayrılan boş yuvayı geri ver */
            args->stats.dropped++;
            break;
        }

        /* Kapanış başladıysa tampona dokunmadan çık (Üye 1'in shutdown protokolü) */
        if (out->shutdown) {
            sync_unlock_buffer(args, out);
            sem_post(&out->empty);
            args->stats.dropped++;
            break;
        }

        /* 4) Dairesel tampona ekle */
        buffer_put_locked(out, item);
        LOG_INFO(tid, "%d -> Buffer %c'ye eklendi (doluluk: %d/%d)",
                 item, out->name, out->count, out->capacity);

        /* 5) Kritik bölgeden çık ve tüketicilere "dolu yuva var" sinyali ver */
        sync_unlock_buffer(args, out);
        sem_post(&out->full);

        /* 6) İstatistik ve ortak metrikleri güncelle */
        args->stats.produced++;
        metrics_record_produce(args->metrics, (BufferId)out->name);

        /* 7) Bir sonraki üretime kadar bekle (usleep tabanlı, durdurmaya duyarlı) */
        if (sim_sleep_ms(args->ctrl, args->cfg->work_time_ms) != 0) {
            break;
        }
    }

    LOG_INFO(tid, "Uretici sonlaniyor (toplam uretim: %lld)", args->stats.produced);
    return NULL;
}
