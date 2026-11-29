# BSM 461 Grup B231210071 teslim kontrolü

**Son teslim** 11 Aralık 2026 Cuma, 23.59 (Türkiye saati). Kaynak Proje-Odevi.pdf, Bölüm 5. Belgeleri SABIS’e grubun tek bir üyesi yükler.

## Paket içeriği ve değişiklikler

| Dosya | Değişiklik |
|---|---|
| `README.md` | Şablon 4 için başlangıç, deney ve demo adımları yazıldı. |
| `teslim/README-baslangic-kiti.md` | ZIP’teki önceki README birebir kopyalandı. |
| `teslim/MIMARI.md`, `teslim/mimari.png` | Z0 veri akış şeması, ürün sürümleri ve her ok için garanti tablosu eklendi. |
| `teslim/BITIRIS.md` | Z10 ve Z11 metni, kanıt bağlantıları ve çapraz kontrol eklendi. |
| `teslim/SUNUM-AKISI.md` | Bölüm 8.2 zaman planı, demo ve prova notları eklendi. |
| `teslim/TESLIM-KONTROLU.md` | Bu dosya eklendi. |
| ZIP içindeki `SABIS-taslaklari/` | Düzenlenebilir Word raporu, rapor PDF’si ve sunum PDF’si. GitHub klasörünün dışında tutun. |

Çalışma kodları, Compose dosyaları, notlar ve `kanit/` altındaki özgün dosyalar paket kopyasında byte düzeyinde doğrulandı. Grafikler rapor için ayrı alanda mevcut CSV’lerden yeniden çizildi.

## Grup üyelerinin tamamlayacağı işler

- [ ] SABIS’te şube, üç üyenin adı ve öğrenci numarası, grup kodu ve seçilen şablon doğrulandı. Arşiv adı şubeyi 1A gösteriyor.
- [x] Üç üyenin adı ve öğrenci numarası rapor kapağına ve sunumun ilk slaydına yazıldı.
- [x] Z8 slaydına yeni watermark ve akış süreleri eklendi.
- [x] Açık GitHub bağlantısı doğrulandı ve rapor kapağına eklendi. [Proje deposu](https://github.com/goktugsoylu/BSM461_Proje_1A_B231210071).
- [x] Raporun son sayfasına bildirilen katkılar ve ilgili kanıt yolları yazıldı.
- [ ] Üç üye katkı satırını doğruladı, imzaladı ve tarih ekledi. Önceki aşamalarda kullanılan YZ araçları, iş, kapsam ve kontrol sonucu varsa Z12’ye eklendi.
- [ ] Kodu en az yazan üye boş klasöre temiz klon aldı ve yalnız README’yi izledi. Adı [____], tarih [____], sistem ve Docker sürümü [____], sınanan commit [____], sonuç [____], log/ekran görüntüsü [____].
- [x] Boş klonda ortam, toplu üretim, Z2/Z3/Z4, Z5 özetleri, Delta, MongoDB, Elasticsearch ve iki akış sorgusu kontrol edildi. [Koşu kanıtı](../kanit/temiz-kurulum/SONUC.md). Kullanılan tarih uyarlaması ve farklı ölçüm varsa açıkça yazıldı.
- [ ] Kafka konusunun bölüm/RF çıktısı, akış logları ve varsa yeni deney kanıtı `kanit/` altında kaydedildi. Eski kayıtlarla yeni çalışma koşusu karıştırılmadı. Ham ve büyük veri dosyaları GitHub’a eklenmedi.
- [ ] Canlı demo ve kısa yedek ekran kaydı hazır. Her üye bir bölüm anlatacak ve diğer bölümlerdeki tercihleri açıklayabilecek.
- [ ] Açık GitHub deposu adı `BSM461_Proje_1A_B231210071` ve görünürlüğü doğrulandı. Paylaşılan ekran görüntülerinde kişisel dizin adları veya başka kişisel bilgiler varsa yayımlanacak kopyalar ekipçe gözden geçirildi.
- [ ] Son kod ve kanıt commit’i oluşturuldu, doğru dalda açık depoya gönderildi ve `teslim` etiketi bu commit’i gösteriyor.
- [ ] Etiketin gerçek commit kimliği rapor kapağına girildi. PDF’ler yeniden dışa aktarıldı ve iki PDF’deki yer tutucular arandı.
- [ ] Dosya adları `BSM461_Proje_1A_B231210071.pdf` ve `BSM461_Proje_1A_B231210071_sunum.pdf`. Farklı şube doğrulanırsa iki dosya ve depo adı birlikte güncellendi.
- [ ] Raporda ana metin 25 sayfayı aşmıyor, ilk slayt mimari, son rapor sayfası imzalı katkı beyanı. Açık repo ve `teslim` etiketi sunumlar bitene kadar erişilebilir.
- [ ] İki PDF tek grup üyesi tarafından SABIS proje ödevine yüklendi. Yükleme ekranı ve dosyalar kontrol edildi.

## Git etiketi ve rapor kapağı

İşlemleri ZIP içinden çıkan klasörde doğrudan başlatmayın. `teslim/` ve yeni README’yi ekibin gerçek GitHub deposunun temiz klonuna taşıyın,  farkları inceleyin ve takımın yetkili üyesiyle commit/push yapın. Arşivin ZIP yorumunda `fd6119d3b0bb1d3c924874f3de65e6a418cee8eb` bulunur. Bu değer arşiv üstverisidir. Gerçek `teslim` etiketi ve commit’i hâlâ doğrulanacaktır. Rapor ve sunum PDF’lerini SABIS için kod deposu dışında tutmak, raporun kapak hash’i nedeniyle yeni kaynak commit’i üretme döngüsünü önler.

Son dal commit’ini gönderip `git status --short` boş ve `git log -1` beklenen commit’i gösterdiğinde, ekipte yetkili tek üye şu komutları çalıştırır.

```sh
git remote -v
git tag --list teslim
git tag teslim
git push origin refs/tags/teslim
git rev-parse "teslim^{commit}"
git ls-remote --tags origin refs/tags/teslim
```

`git tag --list teslim` önceden var olan etiketi döndürürse yeni etiket oluşturmadan önce ekip gerçek hedefi kontrol etsin. Yönerge teslimden sonra etiketi taşımaya izin vermiyor. Hash [____], açık depo [____], SABIS teslimi [____].

## Ek deney kanıtı

`kanit/watermark-ek-deney/` eklendi. Arşivdeki özgün ölçüm CSV’si ve kodlar korundu. Raporun Bölüm 8’i yeni 2 dk ve 10 dk ölçümlerini içeriyor. Yerel akış deneyi, teslim kontrolündeki temiz Compose kurulumunun veya SABIS yüklemesinin yerine geçmez.
