# Temiz klondan Compose doğrulaması

**29 Kasım 2026 · Grup B231210071.** Deney, açık deponun `445238704176dfa7867b03e885ce1f3e69df8b47` commit'inin boş bir Ubuntu WSL2 klasörüne klonlanmasıyla yürütüldü. Docker Engine 28.5.2 ve Compose 2.40.3 ile yeni Docker veri alanı kullanıldı. Yerel test bilgisayarında servis portları döngü adresine bağlandı.

- Compose yapılandırması doğrulandı. Kafka, SeaweedFS, Spark, Elasticsearch ve MongoDB başlatıldı. Çekirdek ve Spark doğrulama betikleri başarıyla çalıştı.
- Haber şablonunda 14 gün ve 2.000.000 hedef kayıtla ham veri üretildi. Z2/Z3/Z4/Z10 depolama ölçüm işi ve Z5 toplu iş başarıyla tamamlandı. Z5'in elle UI inceleme bekleme süresi otomatik testte kullanılmadı.
- Delta sürüm ve zaman yolculuğu, MongoDB servis sorguları ve Elasticsearch analizör karşılaştırması çalıştırıldı.
- Kafka konusunun altı bölüm ve tek kopyayla açıldığı denetlendi. Kontrol üreticisinden gelen haberlerle konsol modunda iki pencere sorgusunun ikisinden de veri satırı görüldü.

Bu otomatik koşu yeniden üretilebilirlik kontrolüdür. Önceki arşiv ölçümleri, kırılma kanıtları ve ayrıca yapılan Z8 deneyleri kendi dizinlerinde saklanır. Deney çıktı dosyaları deneme kopyasında bırakıldı.

- [Koşu özeti](kosu-ozeti.txt)
- [Ortam doğrulama çıktısı](ortam-dogrulama.txt)
- [Seçili iş çıktıları](is-ciktilari.txt)
