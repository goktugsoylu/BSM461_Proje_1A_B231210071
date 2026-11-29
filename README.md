# BSM 461 Şablon 4 Metin ve Haber Akışı Analitiği

Grup **B231210071** · Şube **1A** (SABIS’te doğrulayın) · Sakarya Üniversitesi. Bu depo Türkçe sentetik haberleri toplu işler, Kafka üzerinden canlı pencereler üretir ve MongoDB ile Elasticsearch sorgularını karşılaştırır.

Bitiriş dosyaları [mimari ve garanti tablosu](teslim/MIMARI.md), [Z10 ve Z11 bulguları](teslim/BITIRIS.md), [teslim kontrolü](teslim/TESLIM-KONTROLU.md) ve [başlangıç kiti README arşivi](teslim/README-baslangic-kiti.md). Önceki ölçümler `kanit/` klasöründedir. Aşağıdaki komutlar mevcut dosyalar ve seçeneklerle eşleştirildi. Temiz klonla yapılan Compose kontrolü ve kapsamı [doğrulama kanıtında](kanit/temiz-kurulum/SONUC.md).

## Gereksinimler ve çalışma alanı

- Docker Desktop veya Docker Engine + güncel Compose v2, Linux kapsayıcıları, ilk kurulumda imaj ve Maven paketleri için internet. Boş disk ve kapsayıcı belleği gereksinimleri için [kit notu](teslim/README-baslangic-kiti.md#1-gereksinimler). Düşük bellekte aynı anda tek Spark işi çalıştırın.
- PowerShell, Bash veya WSL kullanın. Komutları repo kökünde çalıştırın. GitHub’daki teslim deposunu ayrı, boş klasöre klonlayın. Deneyleri daha önce kullanılmış Compose birimlerinden ve canlı olarak çalışan diğer `bsm461` kapsayıcılarından yalıtın.
- Ölçüm ve doğrulama işlerini deneme kopyasında çalıştırın. Toplu üretici aynı şablonun eski ham nesnelerini yeniden yazar. Spark betikleri örnek tabloları ve `kanit/` altındaki CSV/özetleri günceller. MongoDB ve Elasticsearch betikleri kendi örnek koleksiyonlarını/indekslerini yeniden oluşturur.

## 1 Ortamı başlat

```sh
docker compose config --quiet
docker compose --profile servis --profile arama up -d --build
docker compose ps -a
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
docker compose exec araclar python araclar/senaryo.py --grup B231210071 --sablon haber
```

Kafka, SeaweedFS ve Elasticsearch için `healthy`, `s3-kur` için başarılı tamamlanma beklenir. MongoDB servisi başlamalıdır. Spark doğrulaması ilk çalıştırmada Maven bağımlılıklarını indirir. Bash kullanıyorsanız iki doğrulama için alternatif `bash dogrula.sh --tam` komutudur. Ortam doğrulamasını teslim için ekran görüntüsüne alın ve kullanılan Docker/Compose sürümlerini kaydedin.

Bu paket çalışma kodunu veya Compose’u değiştirmez. Önceki gruptan gelen kit değişiklikleri arasında araç imajına bağımlılıkların sabitlenmesi ve DuckDB `httpfs` eklentisinin imajda hazırlanması bulunur. Etkin sürümler [mimari notunda](teslim/MIMARI.md) listelenir.

## 2 Geçmiş veri ve toplu hat

```sh
docker compose exec araclar python araclar/uretici.py --grup B231210071 --sablon haber --toplu 2000000 --gun 14
docker compose exec spark spark-submit is/asama2_olcum.py
docker compose exec spark spark-submit is/toplu_is.py --bekle 180
```

İlk komut ham JSONL ve altı satırlık boyut CSV’sini S3’e yazar. İkinci komut Z2/Z3/Z4/Z10 çıktılarını, temiz ve karantina tablolarını üretir. Üçüncü komut S1/S2 özetlerini, `kanit/veri_s*.csv` ve `kanit/explain-1.txt` dosyalarını yazar. Bitimde 180 s açık tutulan Spark UI `http://localhost:4040` adresindedir. Anahtar yollar `s3a://ham/haber/`, `s3a://ham/boyut/haber/kaynaklar.csv`, `s3a://islenmis/haber_temiz/`, `s3a://islenmis/haber_karantina/` ve `s3a://islenmis/haber_ozet/`.

Üretici günleri sistem tarihine bağlar. Mevcut kodda Z4 tek gün kıyası `2026-11-18`, Z5 performans filtresi `tarih >= 2026-11-18`. Yeni üretimde tarih özetlerini kontrol edin. Z4 hedef tarih örnekte yoksa o sorgu boş olabilir. Karşılaştırmayı yeniden ölçmek için yalnız deneme kopyasında Z4’te örnekte olan bir tarih ve Z5’te eşdeğer son yedi gün alt sınırı seçin. Uyarlamayı ve yeni sonuçları tarihli kanıtta belirtin. Tarih değişimi, kaynak ve saatin üretilme biçimini etkileyebilir. Eski özetlerle birebir sayı beklemeyin. Üretici çok nadir son satır tekrarı nedeniyle hedefi biraz aşabilir. Gerçek satır sayısını kullanın.

Grafikleri repo kökünde bilgisayarınızda yeniden üretin. Matplotlib uygulama imajının parçası değildir.

```sh
python -m pip install matplotlib==3.10.7
python -X utf8 analiz/grafikler.py
```

## 3 Delta, MongoDB ve Elasticsearch

```sh
docker compose exec spark spark-submit is/delta_tablo.py --mod surum
docker compose exec araclar python araclar/servis_deposu.py
docker compose exec araclar python araclar/arama_analiz.py
```

Delta `s3a://tablolar/haber_delta` yolunda ilk temiz birimde v0/v1 sürümlerini gösterir. Aynı tabloda tekrar çalıştırmak sürüm numaralarını ilerletir. MongoDB betiği toplu CSV’leri ve 20.000 ayrı sentetik örnek kaydı yükler. Elasticsearch betiği iki analizör için ortak olan kendi 20.000 sentetik haberini yükler. Bu iki örnek canlı Kafka hattından beslenmez.

## 4 Akış demosu

Konu ilk kez ve boş ortamda, üreticiden önce oluşturulur. Var olan konuyu silmeden önce arşivinizi koruyun. Farklı bölüm sayısı veya eski offset’ler varsa temiz laboratuvar ortamı kullanın.

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic haberler --partitions 6 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic haberler
```

Terminal 1’de akışı başlatın. Spark’ın Kafka’ya bağlanıp ilk mikro-yığını başlatmasını bekleyin. Terminal 2’de üreticiyi çalıştırın.

```sh
# Terminal 1
docker compose exec spark spark-submit is/akis_iskelet.py --sablon haber --soru ikisi --cikti konsol --baslangic latest --watermark "2 minutes"
# Terminal 2
docker compose exec araclar python araclar/uretici.py --grup B231210071 --sablon haber --hiz 50 --sure 90 --gec-orani 0.05
```

Konsolda bir dakikalık kategori ve beş dakikalık kaynak–kategori sonuçlarını arayın. Çıktılar iki sorgu adı altında dönüşümlü gelir. Uyarı gecikmesi bu demoda ölçülmez. Bu proje eşik alarmı veya bir saatlik sözcük sıralaması uygulamıyor.

## 5 Watermark ve yeniden başlatma karşılaştırması

Her watermark koşulunu yeni Spark sürecinde çalıştırın. Başka üretici çalışmasın. İlk Kafka mikro-yığınının kurulduğunu Spark UI’dan doğrulayıp üreticiyi sonra başlatın. Deney betiği `latest` kullanır, çıktı `kanit/asama5-akis-ozet.txt` dosyasına eklenir. Üretici ve Spark terminal loglarını ayrı kaydedin. Yeni watermark aralıkları aynı anda çalıştırılmamalıdır.

```sh
# Terminal 1, koşu 1
docker compose exec spark spark-submit is/akis_deney.py --deney gec_05 --gec-etiket "%5" --watermark "2 minutes"
# Terminal 2, koşu 1
docker compose exec araclar python araclar/uretici.py --grup B231210071 --sablon haber --hiz 50 --sure 60 --gec-orani 0.05

# Terminal 1, koşu 2
docker compose exec spark spark-submit is/akis_deney.py --deney gec_30 --gec-etiket "%30" --watermark "2 minutes"
# Terminal 2, koşu 2
docker compose exec araclar python araclar/uretici.py --grup B231210071 --sablon haber --hiz 50 --sure 60 --gec-orani 0.30
```

Yeniden başlatma için tarihli bir etiket seçin ve aşağıdaki komutu aynı etiketle iki kez çalıştırın. İlkinde temiz `haberler` konusu ile üreticiyi ayrı terminalde açın, ilk checkpoint oluştuktan sonra Spark’ı Ctrl+C ile durdurun. İkincisinde aynı konu, `--etiket`, soru, watermark ve sink ile dönün. Açık pencereleri kapatmak için aynı üretici çalıştırmasının kesinti boyunca yeterli yeni olay göndermesini sağlayın. Ayrı üretici süreçlerinde haber ID sayacı sıfırdan başlar. Checkpoint’i temizlemeyin. Yeniden başlatılmış ve kesintisiz referans çıktısını karşılaştırmadan olay düzeyinde kayıp/tekrar sonucu yazmayın.

```sh
docker compose exec spark spark-submit is/akis_iskelet.py --sablon haber --soru s1 --cikti s3 --baslangic earliest --watermark "30 seconds" --etiket restart_kontrol
docker compose exec araclar python araclar/uretici.py --grup B231210071 --sablon haber --hiz 50 --sure 180 --gec-orani 0.05
```

S1 çıktı yolu `s3a://islenmis/akis/restart_kontrol_s1_kategori/`, checkpoint `s3a://islenmis/_checkpoint/restart_kontrol_s1_kategori/`. Sonuç satırlarının tekilliği anahtar `(pencere_baslangic, pencere_bitis, kategori)` üzerinden denetlenir. Uçtan uca kayıp için ayrıca broker kabul listesi, her bölümün ofsetleri, geç/bozuk/tekrar ayrımı ve pencere bazında referans sayımı gerekir.

## 6 Kırılma deneylerinin izi ve durdurma

Mevcut ekip günlükleri `kanit/kirilma-deneyi.txt` ve `kanit/kirilma-deneyi-akis.txt`. Yazma kesintisi için Delta betiğinde `kesinti-delta`, `dogrula-delta`, `kesinti-parquet`, `dogrula-parquet` kipleri vardır. Bunları yalnız yalıtılmış deneme kopyasında ve Bölüm 3’teki Delta başlangıç koşusundan sonra kullanın. Çıplak Parquet yolu ayrı test alanıdır. Sonuç/eşik sınırlamaları [Z11 bulgularında](teslim/BITIRIS.md).

```sh
docker compose --profile servis --profile arama down
```

Bu komut kapsayıcıları kapatır, adlandırılmış birimleri korur. Tam temizliği gerekiyorsa yalnız kaydedilmiş kanıtlar ve silinebilir test birimleri olan ortamda yapın. `down -v` Kafka, S3 ve veritabanı birimlerini siler. Üretim erişimine açmadan önce kimlik doğrulama, TLS, kopyalama ve kalıcı saklama politikaları gerekir.
