# UAS Analisis Big Data: Pipeline Hadoop dan Spark di Docker

Analisis transaksi ritel Dunnhumby "The Complete Journey" (2,59 juta baris) dengan HDFS, YARN/MapReduce, dan Apache Spark yang seluruhnya berjalan di Docker Compose.

**Kelompok:** 8 | **Kelas:** 2023E

| Nama | NIM |
|---|---|
| Permata Witjaksana Putri | 23931554098 |
| Nabila Aulia Arfiani | 22031554051 |
| Maria Sisilia S | 23031554168 |
| Puguh Setya Wibowo | 23031554088 |

## 1. Pertanyaan bisnis

1. Departemen mana yang menyumbang penjualan terbesar? (Spark SQL)
2. Pada jam berapa pelanggan paling ramai berbelanja? (DataFrame API)
3. Apakah kupon berkaitan dengan nilai belanja per keranjang? (DataFrame API)
4. Bagaimana segmentasi rumah tangga berdasarkan RFM? (Spark MLlib, KMeans)

## 2. Arsitektur

```
transaction_data.csv + product.csv
            |
            v
   HDFS (namenode + datanode)  <-- MapReduce (Hadoop Streaming, awk) di YARN
            |
            v
   Spark standalone (master + worker)
   - pembersihan -> Parquet (clean/)
   - 3 analisis + KMeans RFM -> Parquet dan CSV (output/)
            |
            v
   visualisasi.py (pandas + matplotlib) -> hasil/*.png
```

Semua komponen berjalan dalam satu jaringan Docker Compose: `namenode`, `datanode`, `resourcemanager`, `nodemanager`, `spark-master`, `spark-worker`. Image Spark dibangun dari `Dockerfile` karena image resmi tidak menyertakan `numpy` yang dibutuhkan Spark MLlib.

## 3. Struktur folder

```
.
|-- docker-compose.yml     # definisi 6 service
|-- Dockerfile             # image Spark + numpy
|-- config                 # konfigurasi Hadoop (variabel lingkungan)
|-- data/                  # dataset mentah (tidak di-commit) + mapper/reducer awk
|-- jobs/
|   |-- analisis_batch.py  # pembersihan + 3 analisis
|   `-- kmeans_rfm.py      # segmentasi RFM (nilai tambah)
|-- visualisasi.py         # pembuatan grafik dari CSV hasil Spark
|-- hasil/                 # grafik PNG
|-- ss/                    # screenshot bukti eksekusi
`-- README.md
```

## 4. Dataset

- **Sumber:** Dunnhumby, The Complete Journey (Kaggle) - https://www.kaggle.com/datasets/frtgnn/dunnhumby-the-complete-journey
- **Lisensi:** Database Contents License (DbCL) v1.0 - https://opendatacommons.org/licenses/dbcl/1-0/
- **Tanggal unduh:** 04 Desember 2026
- **Berkas dipakai:** `transaction_data.csv` (2.595.732 baris data, 12 kolom, sekitar 135 MB) dan `product.csv`
- Data sudah dianonimkan oleh penyedia (hanya `household_key`).
- **Berkas tidak disertakan di repositori** karena ukurannya. Unduh dari Kaggle, lalu taruh di folder `data/`.

## 5. Prasyarat

- Docker Desktop (Windows/macOS) atau Docker Engine + plugin Compose (Linux)
- RAM minimal 8 GB (alokasikan sekitar 6 GB untuk Docker), disk kosong minimal 20 GB
- Koneksi internet saat pertama kali (unduh image dan build)
- Python 3 dengan `pandas` dan `matplotlib` (hanya untuk `visualisasi.py`)

## 6. Cara menjalankan

Semua perintah dijalankan dari folder proyek (PowerShell).

**1. Taruh dataset** `transaction_data.csv` dan `product.csv` di folder `data/`.

**2. Jalankan klaster (satu perintah):**

```
docker compose up -d --build
docker compose ps
```

Tunggu sekitar 30 detik, lalu cek:
- HDFS: http://localhost:9870 (Live Nodes = 1)
- YARN: http://localhost:8088
- Spark: http://localhost:8080 (1 worker ALIVE)

**3. Tes YARN (opsional):**

```
docker compose exec resourcemanager yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.2.jar pi 10 15
```

**4. Muat data ke HDFS:**

```
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
docker compose exec namenode hdfs dfs -put /data/transaction_data.csv /user/hadoop/raw/
docker compose exec namenode hdfs dfs -put /data/product.csv /user/hadoop/raw/
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

**5. Job MapReduce** (total penjualan per toko, Hadoop Streaming dengan awk):

```
docker compose exec namenode hdfs dfs -rm -r -f /user/hadoop/mr_output
docker compose exec namenode hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar -files /data/mapper.awk,/data/reducer.awk -mapper "awk -f mapper.awk" -reducer "awk -f reducer.awk" -input /user/hadoop/raw/transaction_data.csv -output /user/hadoop/mr_output
docker compose exec namenode sh -c "hdfs dfs -cat /user/hadoop/mr_output/part-00000 | sort -k2 -nr | head -10"
```

**6. Job Spark (pembersihan dan 3 analisis):**

```
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/analisis_batch.py
```

**7. Job Spark MLlib (KMeans RFM):**

```
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/kmeans_rfm.py
```

**8. Ambil hasil dan buat grafik:**

```
docker compose exec namenode hdfs dfs -get /user/hadoop/output/penjualan_departemen_csv /data/
docker compose exec namenode hdfs dfs -get /user/hadoop/output/pola_jam_csv /data/
docker compose exec namenode hdfs dfs -get /user/hadoop/output/kupon_vs_keranjang_csv /data/
docker compose exec namenode hdfs dfs -get /user/hadoop/output/segmen_rfm_csv /data/
pip install pandas matplotlib
python visualisasi.py
```

Grafik tersimpan di `hasil/`.

**Berhenti dan menyalakan lagi:**
- `docker compose stop` / `docker compose start`: data HDFS tetap aman.
- `docker compose down`: **data HDFS ikut terhapus**, ulangi langkah 4 dan seterusnya.

## 7. Struktur data di HDFS

| Path | Isi |
|---|---|
| `/user/hadoop/raw/` | CSV mentah |
| `/user/hadoop/clean/transaksi_bersih` | Data bersih (Parquet) |
| `/user/hadoop/output/` | Hasil analisis (Parquet dan CSV) |
| `/user/hadoop/mr_output/` | Hasil MapReduce |

## 8. Ringkasan hasil

- **Departemen:** GROCERY menyumbang sekitar 51% penjualan (4,09 juta USD dari total 8,06 juta USD).
- **Jam belanja:** puncak pada jam 17.00; jam 15-19 menyumbang sekitar 45% penjualan.
- **Kupon:** rata-rata keranjang berkupon 71,02 USD vs 27,04 USD tanpa kupon, tetapi hanya sekitar 5% keranjang yang berkupon. Ini hubungan, bukan bukti sebab-akibat.
- **Segmen RFM (k=4):** segmen VIP dan Loyal hanya sekitar 36% rumah tangga namun menyumbang sekitar 72% penjualan.

Analisis lengkap ada di laporan.

## 9. Kendala dan solusi

| Kendala | Solusi |
|---|---|
| `read-only file system` saat `docker compose pull` | Disk C: penuh; kosongkan ruang, restart WSL dan Docker |
| Warning `HADOOP_HOME` is not set | Ganti `$HADOOP_HOME` di `config` dengan `/opt/hadoop` |
| `python3` tidak ada di image Hadoop | Mapper dan reducer ditulis dengan awk |
| `No module named 'numpy'` di Spark MLlib | Bangun image Spark sendiri lewat `Dockerfile` |
| File skrip berakhiran CRLF | `.gitattributes` memaksa `LF` |

## 10. Referensi

- Dataset: Dunnhumby, The Complete Journey (Kaggle)
- Dokumentasi Apache Hadoop, Apache Spark, dan Docker
- Panduan proyek UAS Analisis Big Data (Prodi S1 Sains Data, UNESA)


