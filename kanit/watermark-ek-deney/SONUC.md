# Z8 Ek watermark karşılaştırması

**Grup B231210071 · Şablon 4.** Koşu saatleri Türkiye saatiyle 29.11.2026 20:54:13 ve 29.11.2026 20:56:06.

| Koşu | Sentetik geç veri | Kafka girdisi | Watermark düşüşü | Ölçülen oran |
|---|---:|---:|---:|---:|
| Önceki arşiv, 2 dk | %5 | 3.005 | 101 | %3,36 |
| Önceki arşiv, 2 dk stres | %30 | 3.005 | 599 | %19,93 |
| Ek yerel kontrol, 2 dk | %5 | 3.005 | 102 | %3,39 |
| Ek yerel koşu, 10 dk | %5 | 3.005 | 0 | %0,00 |

Bu kısa koşuda 10 dk ayarı %0,1 watermark kayıp sınırını karşıladı. 600 saniyelik uyarı hedefini bu deney ölçmedi. Deney tek bir dakikalık girdiyle
Spark’ın `update` çıktısını izledi. Uyarı gönderme zamanı, S3’e nihai pencere kapanışı ve
üretim ölçeğine genelleme için ayrı ölçüm gerekir.

## Yöntem ve sayıların doğrulanması

- Ubuntu WSL2, Java 17, Python 3.12, Kafka 4.0.0 (6 bölüm, RF 1), Spark 3.5.3 ve Kafka bağlayıcısı 3.5.3.
- Her koşuda aynı grup kodu ve %5 geç veri ile hedef 50 olay/s × 60 s. Konular boş ve birbirinden ayrıydı. Spark ilk okuma konumunu kurduktan sonra üretici başlatıldı. Kayıtların bir kısmı üreticide ikinci kez gönderilebilir.
- Orijinal `araclar/uretici.py` ve `is/akis_deney.py` değişmedi. Yerel Kafka adresi, ayrı konu ve yeni kanıt yolu dışarıdan verildi. Sonlandırma, Spark’ın broker’da kayıtlı tüm girdileri okumasından sonra yapıldı.
- Payda Kafka bölüm ofset farkı ve Spark `numInputRows`, pay operatör başına `numRowsDroppedByWatermark` toplamı. Bu sayaçlar olay kimliği bazında uçtan uca teslim garantisi kurmaz.
- Spark batch sayaçları, deney özeti ve Kafka’nın bölüm ofset farkları birbiriyle uyuştu.

## Kanıtlar

- [Birleşik ölçüm CSV’si](olcumler.csv) ve [doğrulama özeti](verified-pair.json).
- [10 dk Spark progress](wm10/spark-progress.jsonl), [deney özeti](wm10/deney-ozeti.txt), [üretici günlüğü](wm10/producer.log).
- [2 dk Spark progress](wm2/spark-progress.jsonl), [deney özeti](wm2/deney-ozeti.txt), [üretici günlüğü](wm2/producer.log).
- [Önceki deney özeti](../asama5-akis-ozet.txt) ve [önceki ölçüm CSV’si](../olcumler.csv).
