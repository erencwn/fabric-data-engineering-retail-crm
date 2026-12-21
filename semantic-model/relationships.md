# SM_RETAIL_ANALYTICS ilişkileri

Model Gold Lakehouse üzerinde Direct Lake modunda çalışıyor. Bütün ilişkiler çoka-bir ve tek yönlü (boyut fact'i filtreliyor). Fact tabloları arasında doğrudan ilişki yok, hepsi ortak boyutlar üzerinden konuşuyor.

## Müşteri

| Fact | Kolon | Boyut | Durum |
|---|---|---|---|
| gld_factsales | CustomerID | gld_dimcustomer[CustomerID] | Aktif |
| gld_factreturns | CustomerID | gld_dimcustomer[CustomerID] | Aktif |
| gld_factcrmlead | CustomerID | gld_dimcustomer[CustomerID] | Aktif |
| gld_factcrmopportunity | CustomerID | gld_dimcustomer[CustomerID] | Aktif |
| gld_factcrmactivity | CustomerID | gld_dimcustomer[CustomerID] | Aktif |

## Tarih

| Fact | Kolon | Boyut | Durum |
|---|---|---|---|
| gld_factsales | SaleDate | gld_dimdate[Date] | Aktif |
| gld_factreturns | ReturnDate | gld_dimdate[Date] | Aktif |
| gld_factcrmlead | LeadDate | gld_dimdate[Date] | Aktif |
| gld_factcrmopportunity | CreatedDate | gld_dimdate[Date] | Aktif |
| gld_factcrmopportunity | ClosedDate | gld_dimdate[Date] | Pasif |
| gld_factcrmactivity | ActivityDate | gld_dimdate[Date] | Aktif |

Fırsat tablosunda iki tarih olduğu için ikisi aynı anda aktif olamıyor. Fırsatın açıldığı tarih (`CreatedDate`) aktif. Kazanılan fırsatın satışını satışın gerçekleştiği ayda göstermek için `ClosedDate` ilişkisini ölçünün içinde `USERELATIONSHIP` ile açıyorum (`CRM Attributed Sales`, `Won Expected Amount`).

## Diğer boyutlar

Satış ve iade tabloları ürün, mağaza, satış kanalı ve ödeme yöntemi boyutlarına kendi ID kolonlarıyla bağlı. CRM tablolarında bu kolonlar yok. Bu yüzden CRM satış ölçüleri bu boyutlardan biri filtrelendiğinde boş dönüyor (`ISCROSSFILTERED` kontrolü).

## Gizlenen kolonlar

CRM tablolarındaki ID kolonları ve 0/1 bayrak kolonları rapor görünümünde gizli. Kullanıcı bunlar yerine ölçüleri görüyor.
