# Laporan Final Project Data Engineering Nusacodes

**DelayRadar: Tracking Flight Departure Performance with a Medallion Data Pipeline**

## 1. Pendahuluan

### 1.1 Latar Belakang

Keterlambatan keberangkatan adalah salah satu indikator utama kualitas layanan penerbangan, baik dari sisi maskapai maupun bandara. Informasi keterlambatan biasanya tersedia secara *real-time* di papan jadwal, tetapi jarang dikumpulkan dan diolah menjadi data historis yang bisa dibandingkan antar maskapai, antar bandara, atau antar rute.

DelayRadar adalah pipeline data yang mengumpulkan data penerbangan secara berkala, menyimpannya di gudang data, lalu mengolahnya menjadi tabel ringkasan kinerja ketepatan waktu (*on-time performance*).

### 1.2 Tujuan

Project ini bertujuan untuk menganalisis tingkat keterlambatan keberangkatan penerbangan dari **Bandara Soekarno-Hatta (CGK)** dan **Bandara Internasional I Gusti Ngurah Rai (DPS)**, dengan tiga sudut pandang:

1. **Maskapai**: maskapai mana yang paling tepat waktu dan berapa rata-rata keterlambatannya.
2. **Bandara keberangkatan**: perbandingan ketepatan waktu antara CGK dan DPS.
3. **Bandara tujuan**: rute/destinasi mana yang keberangkatannya paling sering terlambat.

### 1.3 Sumber Data

Data bersumber dari endpoint `flights` pada **APILayer – Aviationstack API**. Setiap kali pipeline berjalan, API dipanggil sekali untuk masing-masing bandara keberangkatan (`dep_iata=CGK` dan `dep_iata=DPS`) dengan filter `flight_status=active`.

### 1.4 Batasan

- Data hanya mencakup penerbangan yang **berangkat** dari CGK dan DPS (domestik maupun internasional). Penerbangan yang tiba di kedua bandara tersebut tidak dianalisis.
- Data yang diambil hanya penerbangan dengan status `active` (sedang terbang) pada saat pipeline berjalan, sehingga penerbangan yang dibatalkan atau dialihkan tidak tercakup.
- Setiap pemanggilan API dibatasi **100 penerbangan per bandara** (`limit=100`, tanpa paginasi). Sebagai contoh, pada salah satu uji coba API melaporkan 301 penerbangan aktif dari CGK dan 184 dari DPS, tetapi yang terambil masing-masing hanya 100. Data yang terkumpul merupakan sampel, bukan populasi lengkap.
- Periode pengumpulan data masih singkat, sehingga hasil analisis belum bisa dianggap mewakili kinerja jangka panjang.
- Penerbangan *codeshare* tidak ditangani secara khusus. Satu penerbangan fisik yang dijual dengan beberapa nomor penerbangan dapat tercatat lebih dari sekali, masing-masing atas nama maskapai pemasar (*marketing carrier*).
- Penyebab keterlambatan tidak dianalisis; yang diukur hanya besar keterlambatan keberangkatan (`departure.delay`, dalam menit) sebagaimana dilaporkan oleh API.

## 2. Metode

### 2.1 Teknologi yang Digunakan

| Teknologi | Peran dalam project |
|---|---|
| **Python** (`requests`, `pandas`, `clickhouse-connect`, `python-dotenv`) | Mengambil data dari Aviationstack API, meratakan (*flatten*) JSON, lalu memuatnya ke ClickHouse. |
| **ClickHouse** | Gudang data untuk lapisan raw (bronze), silver, dan gold. |
| **dbt** (`dbt-core` + adapter `dbt-clickhouse`) | Transformasi SQL dari lapisan raw ke silver dan gold. |
| **Prefect** (`prefect[shell]`) | Orkestrasi dan penjadwalan pipeline ELT setiap 2 jam, termasuk *retry* otomatis. |
| **uv** | Manajemen dependensi dan *virtual environment* Python (`pyproject.toml` + `uv.lock`). |

### 2.2 Arsitektur

Project ini memakai pola **ELT (Extract, Load, Transform)** dengan **Medallion Architecture**:

```mermaid
flowchart LR
    API["Aviationstack API<br/>/flights<br/>dep_iata = CGK, DPS"]
    subgraph EL["Extract-Load (Python)"]
        PY["extract-load/src/extract_load/main.py"]
    end
    subgraph CH["ClickHouse"]
        direction LR
        subgraph B["Bronze / Raw"]
            RF[flights]
            RA[airports]
            RL[airlines]
        end
        subgraph S["Silver (dbt)"]
            SF[silver_fct_flights]
            SA[silver_dim_airports]
            SL[silver_dim_airlines]
        end
        subgraph G["Gold (dbt)"]
            G1[gold_fct_airline_ontime_performance]
            G2[gold_fct_airport_departure_delays]
            G3[gold_fct_departure_delays_by_arrival_airport]
        end
    end
    PF["Prefect<br/>cron: 0 */2 * * *"]

    API --> PY --> B
    RF --> SF
    RA --> SA
    RL --> SL
    SF --> G1 & G2 & G3
    SL --> G1
    SA --> G2 & G3
    PF -. menjalankan .-> PY
    PF -. menjalankan .-> S
```

1. **Bronze (raw)**: data apa adanya dari API, *append-only*. Setiap eksekusi pipeline menambah baris baru dan tidak menimpa data lama.
2. **Silver**: data yang sudah dibersihkan, diberi nilai *default*, dideduplikasi, dan diperkaya dengan kategori ketepatan waktu.
3. **Gold**: tabel agregat yang siap dipakai untuk analisis dan pelaporan.

### 2.3 Struktur Repository

```
delay-radar/
├── extract-load/                    # Tahap Extract & Load (project uv terpisah)
│   └── src/extract_load/
│       ├── main.py                  # Skrip produksi
│       └── main.ipynb               # Notebook eksplorasi
├── delay_radar_transformation/      # Tahap Transform (project dbt)
│   ├── dbt_project.yml
│   ├── profiles.yml                 # Koneksi ClickHouse via environment variable
│   └── models/
│       ├── silver/                  # sources.yml + 3 model silver
│       └── gold/                    # 3 model gold
├── src/delay_radar/                 # Orkestrasi
│   ├── orchestrate.py               # Flow & deployment Prefect
│   └── run_pipeline.sh              # Menjalankan extract-load lalu dbt build
└── pyproject.toml                   # Dependensi dbt + Prefect
```

### 2.4 Extract & Load (Bronze Layer)

Diimplementasikan di [`extract-load/src/extract_load/main.py`](extract-load/src/extract_load/main.py):

1. **Koneksi**: membuat koneksi ke ClickHouse dari *environment variable*, lalu membuat database raw (`CLICKHOUSE_DATABASE`) jika belum ada.
2. **Extract**: fungsi `fetch_flights()` memanggil API untuk `CGK` dan `DPS` (`limit=100`, `flight_status=active`).
3. **Flatten**: respons JSON yang bersarang diratakan dengan `pd.json_normalize`, sehingga kunci seperti `departure.delay` atau `airline.iata` menjadi kolom. `reindex` dipakai agar kolom yang tidak dikirim API tetap ada sebagai kolom kosong dan tidak menimbulkan `KeyError`.
4. **Pemisahan entitas**: dari satu respons dibentuk tiga DataFrame:
   - `flights`: data penerbangan (tanggal, bandara asal/tujuan, status, delay, jadwal/estimasi/aktual keberangkatan, nomor penerbangan, maskapai).
   - `airports`: data bandara **tujuan** (IATA, ICAO, nama, zona waktu), dideduplikasi.
   - `airlines`: data maskapai (IATA, ICAO, nama), dideduplikasi.
5. **Metadata**: semua baris dalam satu *batch* diberi `ingested_at` (UTC) yang sama, sehingga setiap *polling* bisa dibedakan.
6. **Load**: tabel dibuat dengan skema eksplisit (`RAW_TABLES`) lalu diisi dengan `client.insert`.

Keputusan desain pada lapisan raw:

- **Engine `MergeTree` *append-only***. Semua hasil *polling* disimpan, dan deduplikasi dilakukan di lapisan silver.
- **Kolom `Nullable`**, kecuali kolom kunci pengurutan (`flight_date`, `departure_airport_iata`, `ingested_at`), karena ClickHouse tidak mengizinkan kunci pengurutan bernilai `NULL`. Nilai kosong pada kolom tersebut diganti string kosong (`NON_NULL_DEFAULTS`).
- **Timestamp disimpan sebagai `String`**. Aviationstack memberi label `+00:00` pada waktu yang sebenarnya merupakan waktu lokal bandara, sehingga *parsing* ditunda ke tahap transformasi agar tidak terjadi konversi zona waktu yang salah.
- **Konversi baris manual** (`to_rows`). Pandas mengubah kolom integer yang memiliki nilai kosong menjadi `float`/`NaN`, jadi konversi dilakukan dengan Python biasa: `NaN` menjadi `None` dan `departure_delay` menjadi `int`.

### 2.5 Transformasi – Silver Layer

Model dbt di [`delay_radar_transformation/models/silver/`](delay_radar_transformation/models/silver/) membaca tabel raw melalui source `delay_radar_raw` dan dimaterialisasi sebagai `table` di skema `silver`.

| Model | Grain | Transformasi utama |
|---|---|---|
| `silver_dim_airlines` | 1 baris per `airline_iata` | Membuang baris tanpa kode IATA, `trimBoth` + `NULLIF` untuk string kosong, nilai *default* (`XX`, `XXX`, `Unknown`), deduplikasi dengan `row_number()`. |
| `silver_dim_airports` | 1 baris per `airport_iata` | Sama seperti di atas untuk data bandara (IATA, ICAO, nama, zona waktu). |
| `silver_fct_flights` | 1 baris per penerbangan (`flight_iata` + bandara asal + jadwal keberangkatan) | Pembersihan dan nilai *default*, `departure_delay` kosong dianggap 0, pembuatan `flight_id`, klasifikasi `punctuality_status`, dan deduplikasi antar-*polling*. |

**Klasifikasi ketepatan waktu** (`punctuality_status`) memakai ambang 15 menit yang umum dipakai di industri penerbangan:

| Status | Keterlambatan keberangkatan |
|---|---|
| `ON_TIME` | < 15 menit |
| `MINOR_DELAY` | 15 – 44 menit |
| `MAJOR_DELAY` | 45 – 179 menit |
| `SEVERE_DELAY` | ≥ 180 menit |

**Deduplikasi penerbangan.** Karena pipeline berjalan setiap 2 jam, satu penerbangan bisa terambil di beberapa *polling*. Baris dikelompokkan per `(flight_iata, departure_airport_iata, scheduled_departure)`. Baris yang sudah memiliki `actual_departure` diprioritaskan, lalu dipilih `actual_departure` terbaru.

### 2.6 Transformasi – Gold Layer

Model di [`delay_radar_transformation/models/gold/`](delay_radar_transformation/models/gold/) menggabungkan `silver_fct_flights` dengan tabel dimensi dan menghasilkan metrik yang sama untuk tiga sudut pandang:

| Model | Dimensi | Join |
|---|---|---|
| `gold_fct_airline_ontime_performance` | Maskapai | `airline_iata` → `silver_dim_airlines` |
| `gold_fct_airport_departure_delays` | Bandara keberangkatan | `departure_airport_iata` → `silver_dim_airports` |
| `gold_fct_departure_delays_by_arrival_airport` | Bandara tujuan | `arrival_airport_iata` → `silver_dim_airports` |

Metrik pada setiap tabel gold:

- `on_time_flights`: jumlah penerbangan yang sudah memiliki `actual_departure` **dan** berstatus `ON_TIME`.
- `all_flights`: jumlah seluruh penerbangan.
- `on_time_rate_pct`: `on_time_flights / all_flights × 100`, dibulatkan 2 desimal.
- `average_delay_mins`: rata-rata `departure_delay` dalam menit.

Hasil diurutkan berdasarkan `on_time_rate_pct` (tertinggi), lalu `all_flights` (terbanyak), lalu `average_delay_mins` (terendah).

### 2.7 Orkestrasi

Orkestrasi ada di [`src/delay_radar/`](src/delay_radar/):

- [`run_pipeline.sh`](src/delay_radar/run_pipeline.sh) mengaktifkan *virtual environment* `extract-load`, menjalankan `main.py`, lalu berpindah ke *virtual environment* utama dan menjalankan `dbt build` di folder `delay_radar_transformation`.
- [`orchestrate.py`](src/delay_radar/orchestrate.py) membungkus skrip tersebut dalam Prefect *task* `run_elt_pipeline` (menggunakan `ShellOperation`, dengan **2 kali retry** dan jeda 10 detik) di dalam *flow* `DelayRadar ELT Pipeline`. *Flow* ini di-*serve* sebagai *deployment* dengan jadwal cron **`0 */2 * * *`** (setiap 2 jam).

```mermaid
sequenceDiagram
    participant P as Prefect (cron 2 jam)
    participant S as run_pipeline.sh
    participant E as extract_load/main.py
    participant A as Aviationstack API
    participant C as ClickHouse
    participant D as dbt build
    P->>S: run_elt_pipeline (retry 2x)
    S->>E: python main.py
    E->>A: GET /flights (CGK, DPS)
    A-->>E: JSON penerbangan aktif
    E->>C: INSERT raw flights / airports / airlines
    S->>D: dbt build
    D->>C: CREATE silver_* lalu gold_*
```

## 3. Hasil

Pipeline menghasilkan tiga tabel gold yang menjawab pertanyaan pada bagian Tujuan:

| Pertanyaan | Tabel |
|---|---|
| Maskapai mana yang paling tepat waktu dari CGK/DPS? | `gold_fct_airline_ontime_performance` |
| Bagaimana perbandingan ketepatan waktu CGK dan DPS? | `gold_fct_airport_departure_delays` |
| Ke destinasi mana keberangkatan paling sering terlambat? | `gold_fct_departure_delays_by_arrival_airport` |

Contoh kueri analisis:

```sql
-- 10 maskapai dengan tingkat ketepatan waktu tertinggi (minimal 5 penerbangan)
SELECT airline_name, all_flights, on_time_rate_pct, average_delay_mins
FROM gold_fct_airline_ontime_performance
WHERE all_flights >= 5
ORDER BY on_time_rate_pct DESC
LIMIT 10;
```

Sebagai gambaran volume data, satu kali eksekusi *extract-load* pada uji coba memuat **200 baris** ke `flights` (100 dari CGK, 100 dari DPS), **31 baris** ke `airports`, dan **61 baris** ke `airlines`.

## 4. Cara Menjalankan

### 4.1 Prasyarat

- Python ≥ 3.12 dan [uv](https://docs.astral.sh/uv/)
- Server ClickHouse yang dapat diakses
- *Access key* Aviationstack

### 4.2 Konfigurasi

Buat file `extract-load/.env`:

```
CLICKHOUSE_HOST=...
CLICKHOUSE_PORT=8123
CLICKHOUSE_USERNAME=...
CLICKHOUSE_PASSWORD=...
CLICKHOUSE_DATABASE=delay_radar_raw
AVIATIONSTACK_FLIGHTS_URL=https://api.aviationstack.com/v1/flights
AVIATIONSTACK_ACCESS_KEY=...
```

dbt membaca koneksi dari *environment variable* yang dirujuk di `profiles.yml`. Variabel ini harus diekspor di *shell* yang menjalankan pipeline:

```
DBT_HOST, DBT_PORT, DBT_USER, DBT_PASSWORD, DBT_SCHEMA
```

`CLICKHOUSE_DATABASE` harus sama dengan nama database pada `models/silver/sources.yml` (`delay_radar_raw`).

### 4.3 Instalasi

```bash
uv sync
```

```bash
cd extract-load && uv sync
```

### 4.4 Eksekusi

Menjalankan pipeline sekali secara manual (harus dari folder `src/delay_radar`, karena `run_pipeline.sh` memakai path relatif):

```bash
cd src/delay_radar && bash run_pipeline.sh
```

Menjalankan *deployment* Prefect terjadwal (setiap 2 jam):

```bash
cd src/delay_radar && uv run python orchestrate.py
```

## 5. Keterbatasan Implementasi dan Pengembangan Selanjutnya

1. **Paginasi API**: menambahkan iterasi `offset` agar semua penerbangan aktif terambil, bukan hanya 100 pertama per bandara.
2. **Dimensi bandara**: tabel `airports` saat ini hanya diisi dari bandara **tujuan**. CGK dan DPS baru muncul di `silver_dim_airports` jika ada penerbangan yang menuju ke sana, padahal `gold_fct_airport_departure_delays` memakai *inner join* ke tabel ini. Data bandara keberangkatan (`departure.*`) sebaiknya ikut dimuat.
3. **Pengujian data**: folder `tests/` masih kosong dan belum ada definisi test di YAML. Test dbt seperti `unique`, `not_null`, `relationships`, dan `accepted_values` (untuk `punctuality_status`) perlu ditambahkan agar `dbt build` juga memvalidasi kualitas data.
4. **Parsing timestamp**: kolom jadwal/aktual keberangkatan masih bertipe `String`. Perlu di-*parse* menjadi `DateTime` dengan zona waktu lokal bandara (lihat catatan di bagian 2.4) agar analisis per jam/hari bisa dilakukan.
5. **`flight_id` deterministik**: `flight_id` dibuat dengan `generateUUIDv4()`, sehingga nilainya berubah setiap kali `dbt build`. Kunci berbasis *hash* dari kolom deduplikasi akan lebih stabil.
6. **Model inkremental**: semua model dimaterialisasi sebagai `table` (dibangun ulang penuh). Seiring bertambahnya data raw, materialisasi `incremental` akan lebih efisien.
7. **Penanganan codeshare**: memanfaatkan informasi codeshare dari API agar satu penerbangan fisik hanya dihitung sekali, atas nama maskapai operator.
8. **Visualisasi**: menghubungkan tabel gold ke *tools* BI (misalnya Metabase atau Superset) untuk dasbor ketepatan waktu.
