# DataOps Pipeline: Kirli Mağaza Verisi → Temiz PostgreSQL Tablosu

RustFS'teki ham CSV, `spark_client` container'ında **Pandas** ile temizlenir ve
**PostgreSQL** `traindb.public.clean_data_transactions` tablosuna full load edilir.
Akışı **Airflow 3** yönetir. Kod container'lara elle taşınmaz, her şey **Git** üzerinden gelir.
`main`'e yapılan her merge pipeline'ı otomatik tetikler.

## Akış

```
dev ──PR + onay──▶ main
                    │
                    ├─▶ GitDagBundle: Airflow DAG'ları main'den okur
                    └─▶ main_branch_watcher: main'de yeni commit varsa pipeline'ı tetikler
                                    │
                                    ▼
                    dirty_store_transactions_pipeline (SSHOperator → spark_client)
                      1. deploy_code           main'i spark_client'a clone'lar
                      2. install_requirements  paketleri kurar
                      3. clean_and_load        RustFS → Pandas → PostgreSQL
```

## Proje yapısı

```
app/clean_transactions.py                  Temizleme ve yükleme
app/requirements.txt                       Python paketleri
dags/dirty_store_transactions_pipeline.py  Pipeline DAG'ı
dags/main_branch_watcher.py                Merge'ü algılayıp tetikleyen DAG
docker-compose.yaml                        Ortam
```

## Temizleme

- Lokasyon ve ürün kodlarındaki gereksiz karakterler silinir (`New York(` → `New York`).
- Fiyatlardaki `$` kaldırılır ve sayıya çevrilir.
- Tarihler gerçek tarih tipine çevrilir.
- Eksik fiyatlar `SP = MRP − DISCOUNT` kuralıyla tamamlanır. Kullanılamayan satırlar atılır.
- Tekrarlanan satırlar silinir.

**Sonuç:** 37.853 satır → 5.941 temiz satır.

## Kurulum

1. `docker compose up -d --build`
2. RustFS'te (http://localhost:9001) `dataops-bronze` bucket'ını oluştur ve CSV'yi
   `raw/dirty_store_transactions.csv` olarak yükle.
3. Airflow'da şu connection'ları ekle:
   - `spark_ssh_conn` (SSH): `spark_client`, `ssh_train`, extra `{"no_host_key_check": true}`
   - `rustfs_conn` (AWS): `dataops`, extra `{"endpoint_url": "http://rustfs:9000"}`
   - `traindb_conn` (Postgres): `postgres`, veritabanı `traindb`
4. İki DAG'ı da aç (unpause).

Şifreler kodda değil, Airflow connection'larında tutulur.

## Kontrol

```bash
docker compose exec postgres psql -U airflow -d traindb \
  -c "SELECT COUNT(*) FROM clean_data_transactions;"
```

Beklenen: 5.941