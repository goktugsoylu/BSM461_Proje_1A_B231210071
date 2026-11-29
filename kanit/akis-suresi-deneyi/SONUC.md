# Z8 Akış çıktısı süresi

**Grup B231210071 · Şablon 4.** Kontrollü olay gönderimi Türkiye saatiyle 29.11.2026 21:10:35.

| Çıktı | Olay koşulu | Soru | Olaydan çıktıya | Kafka’ya gönderim başlangıcından çıktıya |
|---|---|---|---:|---:|
| Konsol update | Zamanında | s1_kategori | 6,27 s | 6,27 s |
| Konsol update | Zamanında | s2_kaynak | 6,42 s | 6,42 s |
| Konsol update | 9 dk geç | s1_kategori | 546,27 s | 6,27 s |
| Konsol update | 9 dk geç | s2_kaynak | 546,42 s | 6,42 s |
| Yerel Parquet append | 9 dk geç | s1_kategori | 659,89 s | 119,89 s |
| Yerel Parquet append | 9 dk geç | s2_kaynak | 659,40 s | 119,40 s |

Kontrollü örnekte konsol güncellemelerinin 4/4’ü ve ilk nihai Parquet çıktılarının 0/2’si 600 s içinde görüldü. Gerçek e-posta, mesaj veya başka bir bildirim kanalı bu kodda bulunmadığı için bu süreler Spark sorgu çıktısına aittir. Tam senaryo yükü ve S3 ağ gecikmesi ayrıca sınanmalıdır.

## Yöntem

- Ubuntu WSL2 üzerinde Kafka 4.0.0 ve Spark 3.5.3, 10 dk watermark. Arşivdeki `is/akis_iskelet.py` kaynak dosyasıyla iki sorgu çalıştırıldı. Kafka adresi, izleme için sorgu adı önekleri ve dosya hedefi deney çalıştırıcısı tarafından belirlendi.
- Dört sorgu ısındıktan sonra tek kaynaktan 12 zamanında ve 12 sentetik olarak 9 dk geç haber yayımlandı. Kafka 24 kontrol olayının tamamını onayladı. Yeni zaman damgaları düzenli gönderilerek watermark ilerletildi.
- Konsol zamanı, ilgili ilk 12 haber sayımı gözlendiğinde kaydedildi. Nihai çıktı için yerel Parquet dosya işlem kaydı gözlendi ve içindeki satır Spark ile tekrar okunup doğrulandı. Nihai S1 ve ilk kapanan S2 penceresi aynı bitiş zamanına sahiptir. S2’nin diğer kapanışları ile zamanında olayların nihai kapanışı bu kısa koşuda beklenmedi.
- Konsol ve dosya zamanları gözlemcinin görme anıdır. 600 s bütçe için başlangıç olarak olayın zaman damgası kullanıldı. Dokuz dakikalık gecikme zaman damgasına yansıtılmış sentetik süredir.
- Bu süre testi önceki [watermark kayıp deneyine](../watermark-ek-deney/SONUC.md) eklenmiştir.

## Kanıtlar

- [Ölçüm ve doğrulanmış çıktı satırları](latency-result.json)
- [Ölçüm CSV’si](olcumler.csv)
- [Kafka teslim kayıtları](delivery.jsonl)
- [Spark ilerleme kayıtları](spark-progress.jsonl), makineye özgü çıktı yolu kısaltılmıştır.
