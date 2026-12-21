# Microsoft Fabric ile Uçtan Uca Veri Mühendisliği: Retail Analytics ve CRM 360°

Miuul Microsoft Fabric Bootcamp kapsamında geliştirdiğimiz proje. İki parçası var:

- **Retail (perakende) kısmı:** Yerel bir SQL Server'daki perakende satış verisini ve birkaç CSV / Excel dosyasını Microsoft Fabric'e taşıyan, Bronze, Silver ve Gold katmanlarından geçiren ve üzerine Direct Lake çalışan bir semantic model kuran yapı. Bu kısmı 12 ders boyunca eğitmenimizle birlikte, adım adım kurduk.
- **CRM kısmı:** Bitirme ödevi olarak bu yapının üzerine benim eklediğim bölüm. CRM verisini (lead, fırsat, aktivite) aynı katmanlardan geçirdim, satışla ilişkilendirdim ve raporu 3 sayfa olacak şekilde yeniden düzenledim.

> **English summary:** An end-to-end data engineering project on Microsoft Fabric. Retail sales data from an on-prem SQL Server plus CSV/Excel files is ingested with a metadata-driven pipeline, refined through a medallion architecture (Bronze, Silver, Gold) with PySpark notebooks, modeled as a Direct Lake star schema and reported in Power BI. A CRM extension (leads, opportunities, activities) links the sales funnel to realized sales. The retail part was built together with our instructor over 12 sessions of the bootcamp; the CRM extension is my capstone work on top of it.

![Summary sayfası](report/screenshots/01_summary.png)

## Mimari

```mermaid
flowchart LR
    subgraph Kaynak
        A[(SQL Server<br/>MiuulRetailSource)]
        B[CSV / Excel]
    end
    A -->|Data Pipeline<br/>metadata ile| C[Bronze]
    B -->|Dataflow Gen2| C
    C -->|NB_Silver<br/>CRM_Silver_NB| D[Silver]
    D -->|NB_Gold<br/>CRM_Gold_NB| E[Gold]
    E -->|Direct Lake| F[Semantic Model<br/>SM_RETAIL_ANALYTICS]
    F --> G[Power BI Raporu]
```

| Katman | Araç | Ne yapıyor |
|---|---|---|
| Kaynak | SQL Server, CSV, Excel | Satış, iade, boyut ve CRM tabloları |
| Yükleme | Data Pipeline, Dataflow Gen2, on-premises data gateway | Metadata tablosundaki aktif tabloları Bronze'a kopyalıyor |
| Bronze | Lakehouse (`MiuulLakeHouse_Bronze`) | Kaynağın ham kopyası, `bronze_` ön ekli tablolar |
| Silver | PySpark notebook (`MiuulLakeHouse_Silver`) | Tip düzeltme, temizlik, standardizasyon, veri kalitesi kontrolleri |
| Gold | PySpark notebook (`MiuulLakeHouse_Gold`) | İş kuralları, maliyet ve kâr hesapları, raporlamaya hazır fact / dimension tabloları |
| Model | Semantic model (Direct Lake) | Yıldız şema, DAX ölçüleri |
| Rapor | Power BI | Summary, Detail ve CRM 360° sayfaları |

## Veri

Veri eğitim için üretilmiş sentetik bir perakende veri seti. Gerçek müşteri ya da satış bilgisi içermiyor.

| Kaynak | Tablo | Satır |
|---|---|---|
| SQL Server | FactSales | 1.200 (400 sipariş) |
| SQL Server | FactReturns | 70 |
| SQL Server | vw_DimDate | 651 |
| SQL Server | DimCustomer | 100 |
| SQL Server | DimProduct | 25 |
| SQL Server | DimStore | 10 |
| SQL Server | CRM_Lead | 150 |
| SQL Server | CRM_Opportunity | 280 |
| SQL Server | CRM_Activity | 200 |
| CSV | DimPaymentMethod | 5 |
| Excel | DimSalesChannel | 4 |

## 1. Kaynak ve metadata tablosu

Hangi tablonun Bronze'a yükleneceğini pipeline'a tek tek yazmak yerine SQL Server'da `dbo.ETL_SourceConfig` adında bir metadata tablosu tutuyorum. Pipeline bu tabloyu okuyor ve `IsActive = 1` olan her satır için kopyalama yapıyor. Şema, kaynak tablo, hedef tablo ve anahtar kolon bilgisi kopyalama pipeline'ına parametre olarak gidiyor. Yeni bir tablo eklemek için pipeline'a dokunmaya gerek kalmıyor.

Eğitimde kurduğumuz yapının üzerine metadata tablosunu kendi kendine güncel tutan birkaç nesne ekledim (`sql/03_metadata_automation`):

| Script | Nesne | Görevi |
|---|---|---|
| 01 | `KeyColumn` kolonu | Tablonun birincil anahtarını metadata'da tutmak için |
| 02 | `trg_AutoSetKeyColumn` | Satır eklenince `KeyColumn`'u tablonun primary key'inden dolduruyor |
| 03 | `usp_ETL_SyncSourceConfig` | Veritabanında olup metadata'da olmayan tabloları ekliyor |
| 04 | `trg_AutoRegisterNewTable` | Yeni tablo oluşturulduğunda (DDL trigger) metadata'ya pasif olarak kaydediyor |
| 05 | `usp_ETL_SetActive` | Tablo adıyla bir satırı aktif ya da pasif yapıyor |

Yeni tablolar bilerek `IsActive = 0` ile geliyor. Böylece yarım kalmış bir tablo yanlışlıkla Bronze'a gitmiyor, hazır olunca tek satırla açıyorum:

```sql
EXEC dbo.usp_ETL_SetActive 'CRM_Lead';
```

## 2. Bronze

- SQL Server tabloları on-premises data gateway üzerinden Data Pipeline ile yükleniyor. Copy aktivitesi hedef tabloya upsert yapıyor, anahtar olarak metadata tablosundaki `KeyColumn` değerini kullanıyor. Pipeline tekrar çalıştığında satırlar çoğalmıyor.
- CSV ve Excel dosyaları Bronze Lakehouse'un `Files` alanında duruyor. Dataflow Gen2 (`DFG2_RETAIL_DIMENSIONS`) bu dosyaları okuyup tabloya yazıyor.
- Tablolar `dbo` şemasında ve `bronze_` ön ekiyle duruyor (`bronze_FactSales`, `bronze_CRM_Lead` gibi).
- Bu katmanda dönüşüm yok, kaynak ne gönderdiyse o.

## 3. Silver

`notebooks/NB_Silver.ipynb` ve `notebooks/CRM_Silver_NB.ipynb`

- Veri tipleri düzeltiliyor, metinlerdeki fazla boşluklar temizleniyor, kategori değerleri standart hale getiriliyor.
- Tarih kolonlarından yıl, ay ve yıl-ay kolonları üretiliyor. Tarih boyutuna hafta sonu, ay başı / ay sonu gibi alanlar ekleniyor.
- Her tablo için yazmadan önce kontrol var: tekrar eden anahtar, boş anahtar, geçersiz tutar ve tarih.
- Fact tablolarındaki anahtarların boyut tablolarında karşılığı olup olmadığı (referans bütünlüğü) kontrol ediliyor.
- Satış ve iade tutarlarının Bronze'dan Silver'a geçerken değişmediği doğrulanıyor.

CRM tarafında hatalı satırları silmedim. Kaynak ile Silver satır sayısının eşit kalması gerektiği için problemleri ayrı bir tabloda (`slv_CRM_DQ_Report`) topladım. Notebook 32 kontrol çalıştırıyor, mevcut veride hepsi geçiyor.

## 4. Gold

`notebooks/NB_Gold.ipynb` ve `notebooks/CRM_Gold_NB.ipynb`

- `gld_FactSales`: ürün maliyeti eklenip `CostAmount` ve `GrossProfitBeforeReturns` hesaplanıyor.
- `gld_FactReturns`: iadenin maliyeti ve kâra etkisi (`ReturnCostAmount`, `ReturnProfitImpact`) hesaplanıyor.
- Boyut tabloları kayıt sayısı ve anahtar kontrollerinden geçip Gold'a yazılıyor.
- `gld_FactCRMLead`, `gld_FactCRMOpportunity`, `gld_FactCRMActivity`: CRM tabloları raporda kolay kullanılsın diye 0/1 bayraklarla (`IsConverted`, `IsWon`, `IsLost`, `IsOpen`, `IsCompleted`) zenginleştiriliyor.

CRM tarafındaki en önemli nokta fırsat ile satışı bağlamaktı. Bir sipariş `gld_FactSales` içinde birden fazla satırda duruyor (her ürün ayrı satır). Fırsatları satışla doğrudan birleştirince 280 fırsat 680 satıra çıkıyor ve tutarlar katlanıyor. Bu yüzden satışları önce `OrderID` bazında topladım, sonra fırsatlarla birleştirdim. Notebook bu farkı da gösteriyor ve join sonrası satır sayısı ile beklenen tutar toplamının değişmediğini kontrol ediyor.

## 5. Orkestrasyon

Bütün akışı `PL_RETAIL_MASTER` adındaki tek bir pipeline sırayla çalıştırıyor:

![PL_RETAIL_MASTER](docs/images/pipeline_master.png)

| Sıra | Aktivite | Tür | Görevi |
|---|---|---|---|
| 1 | `LK_SourceConfig` | Lookup | Metadata tablosundan aktif tabloları okur |
| 2 | `FE_SourceTables` | ForEach | Lookup'tan gelen her tablo için döner |
| 2.1 | `INV_RETAIL_INGES` | Invoke Pipeline | ForEach'in içinde, kopyalama pipeline'ını o tablonun parametreleriyle çağırır |
| 3 | `Excel_CSV_to_Bronze` | Dataflow | CSV ve Excel dosyalarını Bronze'a yükler |
| 4 | `NB_Silver` | Notebook | Perakende tablolarının Silver dönüşümü |
| 5 | `CRM_NB_Silver` | Notebook | CRM tablolarının Silver dönüşümü |
| 6 | `NB_Gold` | Notebook | Perakende tablolarının Gold dönüşümü |
| 7 | `CRM_NB_Gold` | Notebook | CRM tablolarının Gold dönüşümü |

Kopyalama işini yapan pipeline (`MiuulPipline`) tek bir Copy data aktivitesinden oluşuyor ve dört parametre alıyor: `p_SourceSchema`, `p_SourceTable`, `p_TargetTable`, `p_KeyColumn`. Tabloya özel hiçbir şey pipeline'ın içinde yazılı değil, hepsi metadata tablosundan geliyor. Upsert anahtarı da `p_KeyColumn` parametresinden okunuyor, birden fazla kolon varsa virgülle ayrılıyor.

![Kopyalama pipeline'ı](docs/images/pipeline_ingest.png)

CRM notebook'larını mevcut notebook'lardan sonraya koydum, çünkü CRM tarafı müşteri ve tarih boyutlarının ve `gld_FactSales`'in hazır olmasına ihtiyaç duyuyor.

İki pipeline'ın JSON tanımı: [`fabric/PL_RETAIL_MASTER.DataPipeline`](fabric/PL_RETAIL_MASTER.DataPipeline/pipeline-content.json) ve [`fabric/MiuulPipline.DataPipeline`](fabric/MiuulPipline.DataPipeline/pipeline-content.json).

## 6. Semantic model

`SM_RETAIL_ANALYTICS`, Gold Lakehouse üzerinde Direct Lake modunda çalışıyor.

- Yıldız şema: fact tabloları boyutlara çoka-bir ve tek yönlü bağlı. Fact tabloları arasında doğrudan ilişki yok.
- Fırsat tablosunun iki tarihi var. `CreatedDate` aktif, `ClosedDate` pasif ilişkiyle tarih boyutuna bağlı. Kapanış tarihine göre bakmam gereken ölçülerde `USERELATIONSHIP` kullanıyorum.
- Ölçüler ayrı bir `_Measures` tablosunda, CRM ölçüleri `CRM\Lead`, `CRM\Opportunity`, `CRM\Activity` ve `CRM\Sales` klasörlerinde.
- CRM tablolarında ürün, mağaza, kanal ve ödeme bilgisi yok. Bu boyutlardan biri filtrelendiğinde CRM satış ölçüleri yanlış bir sayı göstermek yerine boş dönüyor.

Hangi fact hangi boyuta bağlı:

| Boyut | Satış | İade | Lead | Fırsat | Aktivite |
|---|---|---|---|---|---|
| Müşteri | ✔ | ✔ | ✔ | ✔ | ✔ |
| Tarih | SaleDate | ReturnDate | LeadDate | CreatedDate (aktif), ClosedDate (pasif) | ActivityDate |
| Ürün | ✔ | ✔ | | | |
| Mağaza | ✔ | ✔ | | | |
| Satış kanalı | ✔ | ✔ | | | |
| Ödeme yöntemi | ✔ | ✔ | | | |

CRM ölçülerinin tamamı: [`semantic-model/CRM_Measures.dax`](semantic-model/CRM_Measures.dax). İlişkilerin ayrıntısı: [`semantic-model/relationships.md`](semantic-model/relationships.md).

Modelin tamamı (tablolar, 57 ölçü, ilişkiler) TMDL formatında [`fabric/SM_RETAIL_ANALYTICS.SemanticModel`](fabric/SM_RETAIL_ANALYTICS.SemanticModel) altında.

## 7. Rapor

Üç sayfa var. Sayfalar arasında üstteki butonlarla geçiliyor, Year ve Segment filtreleri sayfalar arasında senkron.

**1 - Summary:** Genel görünüm. Ana KPI'lar, seçime göre değişen özet cümlesi, aylık satış ve marj, segment, kategori, kanal, iade riski ve CRM özeti.

![Summary](report/screenshots/01_summary.png)

**2 - Detail:** Kategori ve marka kırılımı, kanal bazında aylık satış, mağaza, iade ve ödeme yöntemi analizleri, en çok satış yapılan müşteriler.

![Detail](report/screenshots/02_detail.png)

**3 - CRM 360° & Sales Conversion:** Lead dönüşümü, fırsat durumları, CRM kaynaklı satışın toplam satış içindeki payı, kaynak bazında lead performansı, segment bazında fırsat / satış / aktivite matrisi.

![CRM 360](report/screenshots/03_crm_360.png)

Raporda kullandığım tema dosyası: [`report/CRM_Theme.json`](report/CRM_Theme.json). Raporun sayfa ve görsel tanımları (PBIR) [`fabric/Retail_Analytics_CRM.Report`](fabric/Retail_Analytics_CRM.Report) altında.

## Çıkarımlar

Veri sentetik olduğu için buradaki sonuçlar gerçek bir iş kararı için değil, modelin ve raporun ne söyleyebildiğini göstermek için.

**Satış tarafı**

- Toplam satış 1,36M, net satış 1,31M, brüt kâr marjı %88,98. 400 sipariş ve 100 aktif müşteri var.
- İade oranı tutar bazında %1,95. Segmentler içinde en yüksek oran %2,33 ile Loyal segmentinde, rapor bu segmenti "İzlenmeli" olarak işaretliyor.
- Kategoriler birbirine çok yakın, her biri net satışın yaklaşık %20'si. İade oranında ise fark var: Spor %2,29 ile en yüksek, Giyim %1,57 ile en düşük.
- Marj tarafında tablo tersine dönüyor: en yüksek brüt kâr marjı %91,36 ile Spor'da, en düşük %86,78 ile Giyim'de. Yani en çok iade alan kategori aynı zamanda en kârlı olan.
- Müşterilerin en çok satış yapan %20'si net satışın %29,62'sini getiriyor.

**CRM tarafı**

- 150 lead'in 100'ü müşteriye dönmüş (%66,67). Kaynaklar arasında fark küçük, Call Center ve Website biraz önde.
- 280 fırsatın 200'ü kazanılmış, 40'ı kaybedilmiş, 40'ı açık. Sonuçlanan fırsatlarda kazanma oranı %83,33.
- Kazanılan fırsatların getirdiği satış 702.000, toplam satışın %51,49'u. Yani satışın yarısı CRM sürecinden geçmiş müşterilerden geliyor.
- Kazanılan fırsatlarda beklenen tutar 772.200, gerçekleşen 702.000. Gerçekleşme oranı %90,9.
- 40 açık fırsatın beklenen tutarı 180.000.
- Aktivite başına satışta Premium segmenti önde (9.045). Loyal ve Standard segmentlerinde aynı satışa ulaşmak için daha fazla temas gerekiyor.

## Karşılaştığım sorunlar

- **Yeni tablolar metadata'ya düşmüyordu.** İlk trigger sadece `KeyColumn`'u dolduruyordu. Tablo oluşturmayı yakalayan DDL trigger'ı ve geçmişi tamamlayan procedure'ü ekledim.
- **Bir trigger diğerini tetikleyince `KeyColumn` boş kalıyordu.** `TRIGGER_NESTLEVEL()` çağrısını `@@PROCID` ile sınırlayınca düzeldi.
- **Fırsat ile satışı birleştirince satırlar çoğalıyordu.** Satışları önce sipariş bazında toplayarak çözdüm.
- **`OrderID` CRM tarafında BIGINT, satışta INT.** Join'den önce tipleri eşitledim.
- **Ölçü adlarını değiştirince rapordaki görseller kırıldı.** Görsellerdeki alanları yeni adlarla tek tek güncellemek gerekti. Ölçü adını rapora bağlamadan önce netleştirmek gerekiyor.
- **Segment filtresi lead sayısını değiştiriyor.** Dönüşmemiş lead'in müşterisi, dolayısıyla segmenti yok. Segment seçilince sadece dönüşmüş lead'ler kalıyor. Hata değil, ama raporu okurken bilinmesi gerekiyor.

## Repo yapısı

```
├── sql/
│   ├── 01_source_tables/         Kaynak tablolar, view ve metadata tablosu
│   ├── 02_crm_tables/            CRM tabloları
│   └── 03_metadata_automation/   Trigger ve procedure'ler
├── data/                         Dataflow Gen2 ile yüklenen CSV ve Excel
├── notebooks/                    Silver ve Gold notebook'ları (çıktılarıyla)
├── semantic-model/               DAX ölçüleri ve ilişkiler
├── fabric/                       Fabric item tanımları: pipeline, dataflow, lakehouse, notebook, semantic model, rapor
├── report/                       Tema ve rapor ekran görüntüleri
└── docs/images/                  Pipeline ekran görüntüleri
```

## Çalıştırma sırası

1. `sql/01_source_tables` içindeki script'leri numara sırasıyla çalıştır. İlk script veritabanını da oluşturuyor.
2. `sql/02_crm_tables` içindeki script'i çalıştır.
3. `sql/03_metadata_automation` içindeki script'leri sırayla kur, ardından eksik tabloları metadata'ya ekle ve yüklenecekleri aktif yap:

   ```sql
   EXEC dbo.usp_ETL_SyncSourceConfig;
   EXEC dbo.usp_ETL_SetActive 'DimCustomer';
   ```

4. Fabric'te Bronze, Silver ve Gold Lakehouse'larını oluştur. `data` klasöründeki dosyaları Bronze Lakehouse'un `Files` alanına yükle.
5. Notebook'ları içeri al. Silver notebook'larında varsayılan Lakehouse Silver, Gold notebook'larında Gold olmalı. Notebook'lardaki workspace adını kendi workspace'ine göre değiştir.
6. Pipeline'ı 5. bölümdeki sırayla kur ve çalıştır. Kurarken `fabric/` klasöründeki tanımlara bakabilirsin.

## Notlar

- Eğitim ortamında workspace'i Git'e bağlama yetkim yoktu. Pipeline, dataflow, lakehouse, notebook, semantic model ve rapor tanımlarını Fabric REST API'sinden (item definition) tek tek alıp `fabric/` klasörüne koydum. Format, Git entegrasyonunun yazdığıyla aynı. Ayrıntılar: [`fabric/README.md`](fabric/README.md).
- CRM dışındaki kısım 12 ders boyunca eğitmenimizle birlikte yapıldı: kaynak tablolar, metadata tablosu, iki pipeline, Dataflow Gen2, `NB_Silver` ve `NB_Gold` notebook'ları, semantic modelin perakende tarafı ve temel ölçüler. `sql/01_source_tables` ve `sql/02_crm_tables` altındaki script'ler de eğitimde verilen script'ler.
- Benim eklediklerim: `CRM_Silver_NB` ve `CRM_Gold_NB` notebook'ları, pipeline'daki CRM adımları, modeldeki CRM ilişkileri ve ölçüleri, metadata otomasyonu (yeni tabloyu yakalayan DDL trigger'ı, `usp_ETL_SyncSourceConfig` ve `usp_ETL_SetActive` procedure'leri) ve raporun üç sayfalık son hali. Rapor, eğitimde hazırladığımız `Retail_Analytics` raporunu temel alıyor.
