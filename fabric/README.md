# Fabric item tanımları

Bu klasörde `Miuul_Student_2` workspace'indeki item'ların Fabric'in kendi formatındaki tanımları var. Klasör adları Git entegrasyonundaki düzenle aynı: `<item adı>.<item tipi>`.

Eğitim ortamında workspace'i Git'e bağlama yetkim yoktu. Tanımları Fabric REST API'sinin item definition uç noktasından (`getDefinition`) tek tek aldım.

| Klasör | Ne var |
|---|---|
| `PL_RETAIL_MASTER.DataPipeline` | Ana orkestrasyon pipeline'ı |
| `MiuulPipline.DataPipeline` | Parametreli kopyalama pipeline'ı (SQL Server'dan Bronze'a, upsert) |
| `DFG2_RETAIL_DIMENSIONS.Dataflow` | CSV ve Excel dosyalarını Bronze'a yükleyen Dataflow Gen2 (`mashup.pq`) |
| `MiuulLakeHouse_Bronze.Lakehouse`, `..._Silver`, `..._Gold` | Lakehouse metadata'sı |
| `NB_Silver.Notebook`, `CRM_Silver_NB.Notebook` | Silver notebook'ları |
| `NB_Gold.Notebook`, `CRM_Gold_NB.Notebook` | Gold notebook'ları |
| `SM_RETAIL_ANALYTICS.SemanticModel` | Direct Lake semantic model, TMDL formatında |
| `Retail_Analytics_CRM.Report` | Üç sayfalık rapor, PBIR formatında |

## Bilinmesi gerekenler

- Dosyalardaki workspace, lakehouse, notebook ve connection ID'leri benim ortamıma ait. Başka bir workspace'e alırken bunların değişmesi gerekiyor.
- `.platform` dosyalarındaki `logicalId` değeri API'den sıfır olarak geliyor. Bir workspace'i bu klasöre Git ile bağlamadan önce her item'a ayrı bir GUID vermek gerekir.
- Semantic modelin `expressions.tmdl` dosyasındaki SQL analytics endpoint adresini `<SQL_ANALYTICS_ENDPOINT>` ile değiştirdim.
- Lakehouse klasörlerinde sadece metadata var, tablo verisi yok. Tablolar pipeline çalışınca oluşuyor.
- Notebook'ların çıktılı hali [`notebooks/`](../notebooks) klasöründe. Buradaki `notebook-content.py` dosyaları aynı kodun Fabric kaynak formatı.
- Raporun bağlandığı semantic model `Retail_Analytics_CRM.Report/definition.pbir` dosyasında yazıyor.
