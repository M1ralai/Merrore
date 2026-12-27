# Çoklu İş Parçacıklı Üretici–Tüketici Simülasyonu ve Kilitlenme Tespit Sistemi

Sakarya Üniversitesi, 2026–2027 Güz, İşletim Sistemleri Dönem Projesi

C ve POSIX iş parçacıkları (pthread) ile yazılmış bir üretici–tüketici simülasyonudur. Üretici, tüketici ve hibrit iş parçacıkları iki sınırlı tampon (A ve B) üzerinde çalışır. Tamponlar, bağlantılar ve süreler bir yapılandırma dosyasından okunur. Arka plandaki izleyici, bekleme grafiği (wait-for graph) kurarak kilitlenmeleri çalışma sırasında tespit eder.

## Grup üyeleri

| Üye | GitHub hesabı | Sorumluluk |
|---|---|---|
| Poyraz Efe Özcan | [yurious0](https://github.com/yurious0) | Tampon, yapılandırma ayrıştırıcı, kayıt (log) ve metrik altyapısı, derleme düzeni |
| Ömer Faruk Kaymas | [Ruxer1](https://github.com/Ruxer1) | Üretici, tüketici ve hibrit iş parçacıkları, ana akış, sonlandırma, performans özeti |
| Atahan Demirer | [M1ralai](https://github.com/M1ralai) | Kilitlenme tespit modülü, deney yapılandırmaları, ölçümler ve rapor |

## Derleme

Linux (Windows'ta WSL), `gcc` ve `make` gerekir. macOS'ta derlenmez, çünkü kullanılan `sem_timedwait` ve `pthread_mutex_timedlock` fonksiyonları orada yoktur.

```bash
make
```

Çalıştırılabilir dosya `producer_consumer` adıyla oluşur. `make clean` derleme çıktılarını siler, `make rebuild` sıfırdan derler.

## Çalıştırma

```bash
./producer_consumer <yapılandırma dosyası> [--deadlock] [--log <dosya>]
```

| Seçenek | Anlamı |
|---|---|
| `--deadlock` | Hibritler iki tamponun kilidini birden ve zıt sırada alır (kilitlenme deneyi) |
| `--log <dosya>` | Kayıtları ekrana ek olarak bu dosyaya da yazar |

Program, dosyadaki süre dolunca özet tabloları yazıp kapanır. Ctrl+C ile erken bitirilebilir.

## Deneyler

Her deney 60 saniye sürer.

| Deney | Komut | Beklenen sonuç |
|---|---|---|
| 1. Düşük yük | `./producer_consumer configs/exp1.txt` | Saniyede yaklaşık 180 öğe, kilitlenme yok |
| 2. Yüksek yük | `./producer_consumer configs/exp2.txt` | Saniyede yaklaşık 900 öğe, kilitlenme yok |
| 3. Kilitlenme | `./producer_consumer configs/exp3.txt --deadlock` | Kilitlenme 0,1 saniyede oluşur, 1 saniye civarında tespit edilir |
| 4. Darboğaz | `./producer_consumer configs/exp4.txt` | Saniyede yaklaşık 78 öğe, tüketiciler boş tamponu bekler |
| 5. Döngüsel bağımlılık | `./producer_consumer configs/exp5.txt` | Saniyede yaklaşık 20 öğe, kilitlenme yok |

> **Deney 3 mutlaka `--deadlock` ile çalıştırılmalıdır.** Bu seçenek verilmezse aynı düzende hibritler iki kilidi birden tutmaz ve kilitlenme oluşmaz. Aradaki farkı görmek için iki biçimde de çalıştırılabilir. Deney 5 de `--deadlock` ile kilitlenir.

Sonuçların tamamı ve yorumu [docs/REPORT.pdf](docs/REPORT.pdf) içindedir. Bütün deneylerin terminal görüntüleri [docs/screenshots](docs/screenshots) klasöründedir.

## Yapılandırma dosyası

```
A[22]     // A tamponunun boyutu
B[12]     // B tamponunun boyutu
t:20      // çalışma süresi (saniye)

P1>A      // P1 üreticisi A tamponuna yazar
P2>B
A>C1      // C1 tüketicisi A tamponundan okur
B>C2>A    // C2 hibriti B'den okur, işler ve A'ya yazar

P1:2      // P1 her 2 ms'de bir üretir
P2:3
C1:2      // C1 bir öğeyi 2 ms'de işler
C2:3
```

- `//` ya da `#` ile başlayan kısımlar yorumdur, boş satırlar atlanır.
- Hiçbir iş parçacığının kullanmadığı tampon yazılmayabilir (örneğin yalnızca `A[6]`).
- Dosya BOM'suz UTF-8 ya da ASCII olmalıdır.
- Eksik ya da hatalı dosyada simülasyon başlamaz, hata iletisi yazılır.

## Çıktı

Her satırda saat, başlangıçtan beri geçen süre, önem düzeyi ve iş parçacığı bulunur. Üretim, tüketim, kilit alma ve bırakma, beklemeler ve kilitlenmeler kaydedilir. Kilitlenme anında izleyici şunları yazar (satır başlarındaki saat, düzey ve iş parçacığı bilgisi burada çıkarılmıştır):

```
!!! DEADLOCK #1 TESPIT EDILDI (dongusel bekleme): C3 -> C4 -> C3 | olusma: +0.113 sn, tespit: +1.009 sn
    C3: tutuyor [Buffer A kilidi, Buffer B bos yuva, Buffer A dolu yuva], bekliyor [Buffer B kilidi] (896 ms'dir)
    C4: tutuyor [Buffer B kilidi, Buffer A bos yuva, Buffer B dolu yuva], bekliyor [Buffer A kilidi] (904 ms'dir)
    Ayni deadlock yuzunden bloke olan diger thread'ler: P1 P2 P3 P4 C1 C2 C5
    Kaynak cekismesi: Buffer A kilidi (tutan: C3), bekleyenler: P1 P2 C1 C4
    Kaynak cekismesi: Buffer B kilidi (tutan: C4), bekleyenler: P3 P4 C3
    Kaynak cekismesi: Buffer A dolu yuva, bekleyenler: C5
    Kaynak cekismesi: Buffer B dolu yuva, bekleyenler: C2
```

Program bitince üç özet yazılır:

- **Thread bazlı istatistikler:** her iş parçacığının üretimi, tüketimi, bekleme ve bloke olma süreleri
- **Performans özeti:** verim (throughput), ortalama bekleme ve bloke olma süreleri
- **Deadlock izleyici özeti:** kilitlenme sayacı ve her kaynakta yaşanan çekişme

## Dizin yapısı

```
├── Makefile
├── README.md
├── configs/            Beş deneyin yapılandırma dosyaları
├── docs/
│   ├── REPORT.pdf      Teknik rapor
│   ├── REPORT.tex      Raporun LaTeX kaynağı
│   └── screenshots/    Terminal görüntüleri
└── src/
    ├── main.c          Ana akış, ortak senkronizasyon yardımcıları, performans özeti
    ├── producer.c      Üretici iş parçacığı
    ├── consumer.c      Tüketici ve hibrit iş parçacıkları
    ├── deadlock.c/.h   Kilitlenme tespit modülü
    ├── threads.h       İş parçacıklarının ortak tanımları
    └── common/
        └── utils.c/.h  Tampon, yapılandırma ayrıştırıcı, kayıt ve metrikler
```
