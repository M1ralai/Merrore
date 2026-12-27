/* ============================================================================
 * Sakarya Üniversitesi - İşletim Sistemleri Dönem Projesi
 * deadlock.h - Deadlock (kilitlenme) tespit modülü
 *
 * Arka planda çalışan bir izleyici (monitor) thread, periyodik olarak bekleme
 * grafiğini (wait-for graph) kurar ve kilitlenme arar:
 *   - Düğüm : iş parçacığı
 *   - Kenar : X -> Y, "X'in beklediği kaynağı Y serbest bırakabilir"
 * Modül üç durumu tespit eder: döngüsel bekleme (circular wait), bloke olmuş
 * thread'ler ve kaynak çekişmesi (resource contention).
 *
 * İzleyici, kimin neyi tuttuğunu ve beklediğini aşağıdaki deadlock_on_*
 * bildirimlerinden öğrenir (çağrılar main.c'deki sync_* yardımcılarındadır).
 * Tamponların kilitlerine hiç dokunmaz (semaforların yalnızca değerini okur);
 * bu yüzden diğer tüm thread'ler kilitlense bile kendisi çalışmaya devam eder.
 * ============================================================================ */
#ifndef DEADLOCK_H
#define DEADLOCK_H

#include "threads.h"

#define DEADLOCK_SCAN_INTERVAL_MS 500  /* İzleyicinin tarama periyodu                    */
#define DEADLOCK_CONFIRM_SCANS    2    /* Döngü bu kadar ardışık taramada görülmeli      */

/* Bir tamponda beklenebilecek üç kaynak */
typedef enum {
    RES_LOCK = 0,    /* mutex: tek sahibi vardır, yalnızca sahibi bırakabilir   */
    RES_EMPTY_SLOT,  /* empty semaforu: tampondan okuyan her thread artırabilir */
    RES_FULL_SLOT,   /* full semaforu: tampona yazan her thread artırabilir     */
    RES_KIND_COUNT
} ResourceKind;

/* ---------------------------------------------------------------------------
 * Yaşam döngüsü (main tarafından çağrılır)
 * --------------------------------------------------------------------------- */

/* Tabloları kurar ve izleyici thread'i başlatır. cfg, ctrl ve bildirilen tamponlar
 * deadlock_stop çağrılana kadar geçerli kalmalıdır. Başarılıysa 0, hata varsa -1 döner. */
int deadlock_start(const SystemConfig *cfg, const SimulationControl *ctrl);

/* İzleyici thread'i durdurur, bitmesini bekler ve belleği serbest bırakır. */
void deadlock_stop(void);

/* Deadlock sayacını, ilk tespitin zamanlarını ve her kaynağın gördüğü çekişmeyi yazdırır
 * (deadlock_stop sonrası). */
void deadlock_print_summary(void);

/* ---------------------------------------------------------------------------
 * Kaynak bildirimleri (thread-safe; izleyici çalışmıyorsa etkisizdir)
 * self, thread'in config_parse ile oluşan kaydıdır.
 * --------------------------------------------------------------------------- */

/* Kaynak hemen alınamadı, thread beklemeye başlıyor. */
void deadlock_on_wait(const ThreadConfig *self, Buffer *buf, ResourceKind kind);

/* Kaynak alındı (beklenerek veya beklenmeden): kilit tutuluyor ya da yuva ayrıldı.
 * Kaynak alınır alınmaz, log yazılmadan ÖNCE çağrılmalıdır; yoksa çıktı yavaş
 * okunduğunda thread hâlâ bekliyor sanılır. */
void deadlock_on_acquire(const ThreadConfig *self, const Buffer *buf, ResourceKind kind);

/* Bekleme, kaynak alınamadan bitti (durdurma isteği veya hata). */
void deadlock_on_cancel(const ThreadConfig *self);

/* Tampon kilidi bırakılıyor. pthread_mutex_unlock'tan ÖNCE çağrılmalıdır; yoksa
 * kilit bir an için iki thread'de birden görünebilir. */
void deadlock_on_release(const ThreadConfig *self, const Buffer *buf);

#endif /* DEADLOCK_H */
