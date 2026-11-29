# Şablon 4 sunum akışı

Süre 10 dakika anlatım ve 2 dakika soru. Sunumun ilk slaytı mimari omurgadır. Anlatıcı dağılımı öneridir. Ekip provada teyit eder.

| Dakika | Anlatan | İçerik |
|---|---|---|
| 0–2 | Toplu hat sorumlusu | Kaynak, üretici, Kafka, Spark ve SeaweedFS yolları. MongoDB’nin toplu CSV ve ayrı örnek, Elasticsearch’ün ayrı sentetik derlem aldığı gösterilir. |
| 2–3,5 | Toplu hat sorumlusu | Parquet zstd seçimi ve 1,84 s / 0,18 s ortanca karşılaştırması. Daha küçük gzip ile yerel performans dengesi. |
| 3,5–5 | Bitiriş ve ek deney sorumlusu | Arşivdeki 2 dk sonuçları ve ek 2 dk / 10 dk kıyası. %3,39 ile %0,00. 9 dk geç olayda ilk konsol 546,27–546,42 sn, ilk nihai yerel Parquet 659,40–659,89 sn. |
| 5–7 | Akış hattı sorumlusu | README Bölüm 4 ile iki terminalde konsol demo. Bir S1 ve bir S2 satırını işaretle. [Yedek kayıt dosyası] |
| 7–9 | Bitiriş ve ek deney sorumlusu | S3 ve Kafka günlüklerinden gerçek hata satırları. Delta v1 ve çıplak Parquet farkı. 38 satır / 38 tekil anahtarın kapsamı. |
| 9–10 | Bitiriş ve ek deney sorumlusu | İki ajansın %68,46 payı ve ajans-kuzey %48,39. Z10 Şekil 2. |
| 10–12 | Tüm üyeler | Soru ve cevap. |

## Demo provası

Kapsayıcıları ve iki terminali önceden açın. Bir Spark uygulamasının başlatma süresi sunumda tüketilmesin. Sunumdan önce kısa ekran kaydı alın. Ekranda en az bir S1 ve bir S2 mikro-yığını ile üretici hızı görünür olsun. Gerçek kayıt yolu [____]. Canlı demo açılmazsa aynı çıktıları kayıttan gösterin. Teslim PDF’sine gelmeden slaytın ismini ve demo komutlarını kontrol edin.

## Sorulara kısa yanıtlar

- **2 dk watermark neden seçildi?** Kısa bekleme için denendi. %5 koşulunda %3,36 düşme verdi. Ek 10 dk koşusunda %0,00 watermark kaybı görüldü. Ayrı süre deneyinde erken konsol 600 sn içinde çıktı, ilk nihai yerel Parquet sınırı aştı. Harici uyarı ölçümü yapılmadı.
- **38/38 neyi gösteriyor?** Gözlenen pencere–kategori çıktı anahtarı sayısı çıktı satırı sayısına eşit. Kabul edilen her haberin bir kere sayıldığı sonucuna ulaşmak için kimlik/ofset mutabakatı gerekiyor.
- **6 bölüm tepe yük için yeterli mi?** Dengeli varsayım 200 haber/s/bölüm. Kaynak anahtarı yüzünden sıcak bölüm daha yüksek hız alabilir. 1.200 haber/s yük testi ve topic describe arşivde yok.
- **KVKK için ne yapıldı?** Başlık ve metin sentetik üretildi. Gerçek haberde veri minimizasyonu, hukuki dayanak, uygun maskeleme, erişim ve süre yönetimi gerekir.
