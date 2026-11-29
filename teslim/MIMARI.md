# Z0 Mimari ve garanti tablosu

Şablon 4 · B231210071

![Canlı akış, toplu hat ve servis katmanının mimari şeması](mimari.png)

Canlı veri yolunun kalıcı çıktısı S3 Parquet ve kontrol noktasıdır. MongoDB toplu CSV özetlerini ve kendi 20.000 adet sentetik son haber örneğini yükler. Elasticsearch 20.000 belgeli ayrı bir sentetik örnek indeksler. Uygulamada akıştan MongoDB’ye veya Elasticsearch’e yazan bir iş bulunmuyor. Kullanıcı katmanı konsol, sorgu betikleri ve statik Python grafiklerinden oluşur [K2, K5, K7, K8].

Sürümler Compose etiketleri, Spark bağımlılık dosyası ve araç Dockerfile’ından alınmıştır. Spark 3.5.3, Scala 2.12 ve Java 17 ile çalışır. Kafka bağlayıcısı 3.5.3, Hadoop AWS 3.3.4 ve Delta Spark 3.2.1’dir. MongoDB’nin imaj etiketi 7.0’dır. Python araçları 3.12-slim imajında çalışır. Grafik üretiminde bu derleme için Matplotlib 3.10.7 kullanıldı. Kibana 8.15.3 isteğe bağlı kit profilidir [K2].

Kitte çoğaltma ve yüksek erişilebilirlik yerel tek düğümle sınırlıdır. Kafka listener’ları PLAINTEXT, S3A HTTP, Elasticsearch güvenliği kapalı ve MongoDB başlangıç yapılandırmasında korumalı bir üretim erişim modeli yoktur. Üretimde TLS, hizmet kimliği, en az yetki, yedek/geri yükleme testi ve erişim kayıtları gerekir. Tablodaki üretim değerleri tasarım hedefidir [K2, D1–D3].

**Tablo 4. Her veri akışı oku için kopya, sıra ve ağ bölünmesi garantisi**
| Ok | Kopya (kit / üretim hedefi) | Sıra | Bölünme veya düğüm kaybı |
|---|---|---|---|
| A · Şablon → üretici | 1 süreç / ≥2 tamponlu işçi | Çağrı sırası. Olay zamanı geriden gelebilir. | Süreç giderse üretim durur. Üretimde onaysız giriş tamponlanır. |
| B · Üretici → Kafka | RF 1 / RF 3, min ISR 2 | Bölüm içi offset, kaynak anahtarı. | Kitte yazma durur. Üretimde lider ve yeterli ISR varsa sürer. |
| C · Kafka → akış Spark | RF 1 / RF 3 | Bölüm içi offset, pencerede küresel sıra yok. | İlerleme durur. Offset ve checkpoint varsa dönebilir. |
| D · Akış Spark → S3 | 1 S3 / çok bölgeli S3 | Mikro-yığın commit’i, satır sırası yok. | S3 yoksa ilerleme durur. Korunan checkpoint ve dosya günlüğüyle döner. |
| E · Üretici → ham S3 | 1 S3 / çok bölgeli S3 | Nesne bazlı, günler arası sıra yok. | Yükleme durur. Üretimde sabit nesne anahtarı ve kontrollü retry gerekir. |
| F · Ham S3 → toplu Spark | 1 S3 / çok bölgeli S3 | Dosya/satır sırası yok. | S3A yeniden dener, sonra hata verir. Retry bütçesi ve alarm gerekir. |
| G · Toplu Spark → S3 ve CSV | 1 S3 + yerel disk / dayanıklı depo | Sorguda açık sort. Parquet’te sıra yok. | Çıplak overwrite yarım kalabilir. Sürümlü yayın gerekir. |
| H · Temiz Parquet → Delta işi ve tablo | 1 S3 / çok bölgeli S3 | Sürüm/commit sırası var. Satır sırası yok. | Commit’siz dosya tabloya girmez. S3 yoksa yazma/okuma aksar. |
| I1 · CSV → MongoDB | 1 düğüm / 3 üyeli replica set | Yükleme sırası yok. | CSV veya MongoDB yoksa özet yüklemesi tamamlanmaz. |
| I2 · Örnek → MongoDB | 1 düğüm / 3 üyeli replica set | `ordered=False`, yazım sırası yok. | Kitte erişim durur. Üretimde çoğunluk ve primary gerekir. |
| J · Örnek → Elasticsearch | 1 primary / ≥2 shard kopyası | Alım sırası yok. BM25 veya açık sort. | Kitte indeks erişimi durur. Üretimde shard kopyası ve quorum gerekir. |
| K · MongoDB → servis sorgusu | 1 / replica set | S2/S3 açık sort. | Kitte hata. Üretimde erişim ve tazelik okuma ilkesine bağlı. |
| L · Elasticsearch → arama sorgusu | 1 / ≥2 shard kopyası | Skor veya açık sort. | Hata veya kısmi sonuç dönebilir. Eksik shard sayısı izlenir. |
| M1 · Akış Spark → konsol | 1 geçici konsol / kalıcı çıktı önerisi | Yığınlar görünür, küresel sıra yok. | Spark/Kafka kesilirse canlı güncelleme durur. |
| M2 · CSV → grafik | 1 yerel / yayımlanan özet deposu | Tarihe/saate göre sıra. | CSV yoksa yeniden çizim durur. Son statik çıktı kalır. |

%%PAGE

## Kaynaklar

- [Compose ürün etiketleri](../docker-compose.yml), [Spark bağımlılıkları](../spark-defaults.conf) ve [Python imajı](../araclar/Dockerfile).
- [Toplu kod](../is/toplu_is.py), [Delta kodu](../is/delta_tablo.py), [akış kodu](../is/akis_iskelet.py), [MongoDB betiği](../araclar/servis_deposu.py) ve [Elasticsearch betiği](../araclar/arama_analiz.py).
- [Kafka üretici ayarları](https://kafka.apache.org/40/configuration/producer-configs/), [Kafka konu ayarları](https://kafka.apache.org/40/configuration/topic-level-configs/), [Spark Structured Streaming](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html) ve [Delta LogStore](https://docs.delta.io/delta-storage/).
