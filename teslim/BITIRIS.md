# B231210071 Z10 ve Z11 bitiriş bulguları

## Z10 KVKK ve kirli veri

`uretici.py` haber başlığı ve gövdesini sabit kelime ve cümle şablonlarından oluşturur. Bir haber sitesi veya kişisel veri kaynağı çağrısı bulunmuyor. `haber_id` sentetik olay kimliğidir. `kaynak` bir yayın kaynağı etiketidir. Haber şemasında IP, TCKN, telefon, e-posta ve kişi/kullanıcı kimliği yoktur. Bu prototipte metin maskelemesi uygulanmadı. Üretici kaynak kodu ve sentetik örnekler bu değerlendirmeyi destekler [K2, K3].

Gerçek haber kullanımında kişi adları ve başka tanımlayıcılar `baslik` ve `metin` içinde yer alabilir. Bir haberin kamuya açık olması saklama veya yeniden işleme için tek başına yeterli değildir. İşleme amacı, hukuki dayanak ve gerekli saklama süresi belirlenir. Gereksiz tanımlayıcılar kalıcı depolama ve indekslemeden önce çıkarılır veya uygun yöntemle maskelenir. Ham metin, indeks, günlük ve yedeklere rol bazlı erişim ve silme politikası uygulanır. Senaryodaki 365 gün kapasite girdisidir. Gerçek kişisel veri için saklama süresi ayrıca gerekçelendirilmelidir [K1, D4].

**Tablo 14. İki milyon ham satırda kalite sayımı**
| Kusur veya işlem | Satır | Ham içindeki pay | Kodun yaptığı |
|---|---|---|---|
| `dropDuplicates(haber_id)` ile elenen | 4.841 | %0,242 | Aynı kimlik grubundan bir satır kalır. Null kimlikler de birleşebilir. |
| Bozuk/null olay zamanı | 0 | %0,000 | Kalan satırda olursa karantina. |
| Boş/null haber_id | 838 | %0,042 | Tekilleştirme sonrası kalanlar karantinaya. |
| Boş/null kaynak | 764 | %0,038 | Tekilleştirme sonrası karantina. |
| Boş/null kategori | 811 | %0,041 | Tekilleştirme sonrası karantina. |
| Boş/null başlık | 809 | %0,040 | Tekilleştirme sonrası karantina. |
| Boş/null metin | 812 | %0,041 | Tekilleştirme sonrası karantina. |
| Karantina | 3.188 | %0,159 | `s3a://islenmis/haber_karantina/` |
| Temiz çıktı | 1.991.971 | %99,599 | 14 zstd dosyası, 63,89 MiB. |

Temiz + karantina + tekilleştirme farkı = 2.000.000 satır. Ham alan sayaçları işlem sırasına göre yeniden toplanamaz. `notlar.md` üreticinin 4.007 tekrar yazdığını aktarıyor. Üretici toplam logu arşivde yoktur ve 4.007 + 837 = 4.844 olduğundan bu açıklama 4.841’i tam uzlaştırmaz. Ayrıca 838 sayacı boş ve null kimlikleri birlikte sayar. Ölçüm CSV’si yalnız tekilleştirme farkını doğrular. Örnek iki tekrar kimliği H00002877 ve H00005243. Boş/null kimlikleri gelecekte tekilleştirmeden önce ayırmak, geçerli kimliklerde birden fazla sürüm varsa hangi satırın kalacağını sıralamayla belirlemek gerekir [K2, K3].

Üç özet CSV’si ayrı ayrı 1.991.971 satıra karşılık gelir. Şekiller mevcut CSV girdilerinden `analiz/grafikler.py` ile yeniden üretildi. Gözlenen günlük desen, senaryonun sentetik saat ve kaynak ağırlıklarını içerir [K5].

## Z10 Grafikleri ve bulgular

**Şekil 2. Kaynaklara, şehirlere ve kaynak türüne göre 14 günlük haber hacmi**
![Repo grafiği](../kanit/grafik1_kaynak_karsilastirma.png)
İstanbul’daki ajans-kuzey 963.881 haberle toplamın %48,39’unu oluştururken, iki ajansın payı %68,46 ve altı kaynağın ortalama günlük kategori çeşitliliği 8,0’dır [K5].

**Şekil 3. Saatlik haber yoğunluğu ve en yoğun beş kategorinin günlük seyri**
![Repo grafiği](../kanit/grafik2_zaman_seyri.png)
11–24 Kasım 2026 toplamında 06.00 UTC (09.00 Türkiye saati) 132.868 haberle zirve, 01.00 UTC 13.176 haberle dip olurken, gündem kategorisi her gün ilk sırada ve toplamda 728.941 haberle %36,59 paydadır [K5].

# 11 Bu sistem nerede kırılır
## Z11 Kırılma noktaları

**Tablo 15. Tetikleyici, gözlenen belirti ve üretim karşılığı**
| Kırılma | Tetikleyici | Belirti ve nerede görüldü | Üretim karşılığı |
|---|---|---|---|
| S3 erişimi | Tek SeaweedFS durduruldu, toplu iş başlatıldı. | `fs.exists` / `getObjectMetadata` akışında `AWSClientIOException`, kök neden `UnknownHostException: s3`. Ham sürücü yığını [K4]. | Çok bölgeli nesne deposu, zaman aşımı ve retry bütçesi, gecikme/başarısız iş alarmı. |
| Kafka erişimi | Tek broker erişimi kesildi. | Üretici günlüğünde `Disconnected` ve `Connection refused`. Ham istemci günlüğü [K9]. | RF 3, min ISR 2, lider devri, birden çok bootstrap, gönderim onayı ve lag izleme. |
| S3 yazımı kesintisi | Delta ve çıplak Parquet yazımı ayrı denemelerde Ctrl+C ile kesildi. | Delta v1 1.992.971 satırla okunabildi. Çıplak Parquet `UNABLE_TO_INFER_SCHEMA`, 0 final ve 8 geçici Parquet dosyası. Özet ve CSV [K3, K6]. | İşlem günlüğü, idempotent tekrar, çıktıyı yayımlamadan bütünlük kontrolü. |
| Geç veri | 2 dk watermark ve %5/%30 yapay geç veri. | Eşik geçildi, 101/599 düşüş; kaynak Spark progress metriği. Özet ve CSV [K3, K8]. | Erken geçici çıktı, düzeltme/yan kanal, kimlik bazlı mutabakat ve alarm gecikmesi takibi. |
| Akış işlemi yeniden başlatma | S3 hedefli Spark işi Ctrl+C, aynı sorgu ve checkpoint ile dönüş. | 38 satır ve 38 tekil çıktı anahtarı. State snapshot kurtarma özeti [K8]. | Checkpoint ve dosya günlüğünü koru. Önce/sonra kabul edilmiş ID’leri ve pencere sayılarını karşılaştır. |
| Sıcak kaynak | Kaynak anahtarına yoğun yük veya büyük join. | Risk analizi. Ham pay %48,37, kova deneyi var. Tepe yük kırılması veya OOM kaydı yok [K3, K5]. | Bölüm lag ve max/medyan görev süresi izle. Bileşik anahtar, küçük boyuta broadcast veya uygun tuzlama dene. |

## Z11 Deney kanıtları ve sınırları

### S3 kesintisi

`kanit/kirilma-deneyi.txt` dosyasında Spark, temiz tabloya başlamadan önce S3A ile dosya durumunu sorgularken hata verir. Yığın `AWSClientIOException` ve `java.net.UnknownHostException: s3` içerir. Bu kanıt yazma ortasında veri dayanıklılığını kapsamaz. `notlar.md` varsayılan ayarlarla 5 dk üzeri bekleme, düşük retry ayarıyla hızlı hata ve servisin geri açılması sonrasındaki kontrolü anlatır. Arşivde bu süre için zaman damgalı ölçüm, exit code kaydı veya sonrasında tam veri mutabakatı yoktur. Kesin süre ve kayıpsız kurtarma çıkarımı yapılmadı [K2, K4].

### Kafka bağlantı kesintisi

`kanit/kirilma-deneyi-akis.txt` üreticinin önce bağlantıyı kaybettiğini ve ardından `kafka:29092` isteğinin reddedildiğini gösterir. Bu, tek broker bağlantısının yazma yolunu kestiğini gösteren istemci kanıtıdır. Broker durdurma/başlatma transkripti, tüketici lag serisi, başarılı yeniden bağlantı ve gönderilen/alınan kimlik farkı yoktur. Kaybın miktarı ve kesinti süresi bu logdan çıkarılamaz [K9].

### Yazma kesintisi karşılaştırması

`kanit/asama4-delta-ozet.txt` ve CSV, Ctrl+C sonrasında Delta’nın v1’de 1.992.971 satırla okunabildiğini ve geçmişte v0/v1 dışında commit görünmediğini gösterir. Çıplak Parquet ayrı test yolunda şema çıkarılamadı. CSV’deki −1 gerçek satır sayısı yerine okuma hatası kodudur. İki deneme atomik tablo yayımlamanın yararını gösterir. Uygulamanın aynı tabloya birden çok sürücüyle eş zamanlı yazması test edilmedi. Üretimde nesne deposuna uygun LogStore ve tek yazıcı veya doğrulanmış eş zamanlı commit düzeni gerekir [K3, K6, D3].

### Akışta geç olay ve yeniden başlatma

2 dk watermark ve 30 s yeniden başlatma ayrı deneylerdir. İlk deneyde ölçülen düşüş ile ikinci deneydeki 38 tekil çıktı satırı birbirini doğrulayan ölçüler değildir. %0,1 kayıp sınırı karşılanmış sayılmaz. Sonraki koşuda üretici teslim onayları, Kafka kimlikleri ve per-batch state sayaçları ayrı kaydedilir. Aynı pencerelerin kesintisiz referans koşu ile sonuçları karşılaştırılır. Pencerenin kapanmasını sağlayacak yeterli daha yeni olay gönderilir ve uyarı gecikmesi ayrıca ölçülür [K8].

%%PAGE

## Kod ve kanıt çapraz kontrolü

| Konu | Karşılaştırılan kaynak | Rapor kararı |
|---|---|---|
| Ölçek ve birim | Senaryo, Aşama 2 özeti, ölçüm CSV’si ve `is/asama2_olcum.py` | Kod 2²⁰’e böler. Dosya boyutlarında MiB, kapasitede GB/TB. Gözlem 2 milyon satır, kapasite varsayımı 600/1.200 haber/s. |
| Z5 süreleri | `notlar.md`, CSV, Aşama 3 özeti ve `is/toplu_is.py` | CSV ve özet 0,73 / 0,59 / 0,45 s ortanca verir. Notlardaki 0,71 / 0,55 / 0,42 s ayrı koşu izi olmadan kullanılmadı. Her ayar üç ölçüm. |
| Bölüm dağılımı | K=8 kodu, `notlar.md`, CSV | Kod ortalamayı yalnız dolu hash kovalarından alır. Kaynak payı %48,37 ise sekiz kovanın tamamı üzerinden teorik alt sınır ≈ 3,87. Kafka bölüm dengesinin ölçülmesi gerekiyor. |
| Tekrar sayıları | Üretici, kalite kodu, CSV ve Aşama 2 özeti | 4.841 toplam ayıklama. 4.007 üretici tekrar iddiası, atılan 837 null varsayımıyla 4.844 eder. Ham üretici logu ve gerçek null/boş ayrımı eksik. |
| Grafikler | Üç toplu CSV, grafik betiği, iki PNG | 6 kaynak, 112 gün–kategori ve 24 saat satırı. Her üç tabloda 1.991.971 haber. Grafikler tekrar çalıştırıldı. Rapor yeniden çizilen kopyaları kullanır. |
| Kaynak ve şehir | S1 CSV ve `is/toplu_is.py` | Ajans 1.363.640, gazete 463.099, portal 165.232 haber. Şehir toplamı İstanbul 1.228.217, Adana 399.759, Ankara 239.265, Sakarya 124.730 haber. Kaynak başına günlük kategori çeşitliliği ortalaması 8,0. |
| Akış kapsamı | Notlar, iki akış betiği ve akış ölçümü | Çalışan S1 kategori hızı/aktif kaynak ve S2 kaynak–kategori yoğunluğu. Sözcük sıklığı ve otomatik alarm uygulanmadı. Kayıp metriği deney penceresine ait. |
| Akış tekrarı ve garanti | Kafka üreticisi, Spark iki akış betiği, Aşama 5 özeti | +5 fark muhtemel uygulama tekrarları. 38/38 yalnız çıktı anahtarını destekler. Üretici onayı, eksik offset, geç ve kirli olayların uçtan uca mutabakatı yok. |
| Kırılma ve tekrar sayısı | Ham S3/Kafka günlükleri, Delta ve akış özetleri, `olcumler.csv` | S3/Kafka ham hata kanıtı bulunuyor. Delta ve restart dosyaları özet kanıt. S3 kurtarma süresi ve Kafka olay kaybı ölçülmedi. Watermark için her koşula bir arşiv sonucu, MongoDB sorgularına 200 ölçüm, arama sorgusu başına 5 çağrı. |
| Servis ve arama | Mongo/ES kaynakları ve Aşama 4 özetleri | MongoDB’nin son haber örneği ve Elasticsearch derlemi ayrı sentetik üretimdir. Canlı akış içinden beslenmezler. |
| KVKK | Üretici şablonu, haber alanları, notlar ve Kurum duyurusu | Laboratuvar verisi sentetik. Maskeleme uygulanmadı. Gerçek haber için hukuki dayanak, minimizasyon ve saklama süresi ayrıca belirlenir. |

## Repo kanıtları

- K1–K3 · [Senaryo](../kanit/senaryo.txt), [repo notları](../notlar.md), [ölçümler](../kanit/olcumler.csv), [Aşama 2](../kanit/asama2-ozet.txt).
- K4–K5 · [S3 kesintisi](../kanit/kirilma-deneyi.txt), [toplu özet](../kanit/asama3-ozet.txt), [Spark planı](../kanit/explain-1.txt), [stages](../kanit/spark-ui-stages.png), [tasks](../kanit/spark-ui-tasks.png), [kaynak](../kanit/veri_s1_kaynak.csv), [günlük](../kanit/veri_s2_gunluk.csv) ve [saatlik](../kanit/veri_s2_saatlik.csv) CSV.
- K6–K9 · [Delta](../kanit/asama4-delta-ozet.txt), [MongoDB](../kanit/asama4-servis-ozet.txt), [Elasticsearch](../kanit/asama4-arama-ozet.txt), [akış deneyleri](../kanit/asama5-akis-ozet.txt), [Kafka bağlantı günlüğü](../kanit/kirilma-deneyi-akis.txt).
- D2–D4 · [Spark Structured Streaming](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html), [Delta LogStore](https://docs.delta.io/delta-storage/) ve [KVKK kamuoyu duyurusu](https://www.kvkk.gov.tr/Icerik/6843/-ALENILESTIRME-HAKKINDA-KAMUOYU-DUYURUSU).

## Ek watermark karşılaştırması

Aynı yerel ortamda 2 dk ayarı 102 / 3.005 girdi (%3,39), 10 dk ayarı 0 / 3.005 girdi (%0,00) düşüş verdi. Bu kısa koşuda 10 dk ayarı %0,1 watermark kayıp sınırını karşıladı. Bu kayıp deneyinde çıktı gecikmesi ölçülmedi. [Yöntem ve kanıtlar](../kanit/watermark-ek-deney/SONUC.md).

## Ek akış çıktı süresi deneyi

Konsol güncellemeleri zamanında olayda 6,27–6,42 s, 9 dk geç olayda 546,27–546,42 s sürdü. Gecikmeli olayların ilk nihai Parquet çıktısı 659,40–659,89 s sürdü. Kontrollü örnekte konsol güncellemelerinin 4/4’ü ve ilk nihai Parquet çıktılarının 0/2’si 600 s içinde görüldü. Harici bildirim ve S3 ağı bu ölçüm kapsamı dışında. [Yöntem ve kanıtlar](../kanit/akis-suresi-deneyi/SONUC.md).
