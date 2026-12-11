# Global air network: hubs and longest routes (OpenFlights)

Big Data project: an end-to-end pipeline on Onyxia (SSP Cloud) with S3 storage, Apache Spark, an independent DuckDB verification and a pandas / DuckDB / Spark benchmark.

## Authors
- Arthur SOUPIRON
- Pierre PROUT

## Research question
Which are the 10 best-connected airports in the world, measured by the number of distinct direct destinations, and which are the 10 longest direct routes?

The answer can be checked independently: DuckDB recounts the destinations from the raw files, and the distances can be compared with gcmap.com.

## Dataset
| | |
|---|---|
| Name | OpenFlights: `airports.dat`, `routes.dat`, `airlines.dat` |
| URL | https://openflights.org/data.php (files: https://github.com/jpatokal/openflights/tree/master/data) |
| Licence | Open Database License (ODbL) 1.0 |
| Download date | 11/12/2026 |
| Size | 3.9 MB in total (1,127,225 + 2,377,148 + 396,896 bytes) |
| Integrity | SHA-256 checksums stored next to the raw files (`SHA256SUMS`) |

## Requirements
- An Onyxia (SSP Cloud) account with its personal S3 bucket (named after the Onyxia username).
- A **VSCode-PySpark** or **Jupyter-PySpark** service: Python 3, PySpark, the pre-configured `mc` client (alias `s3`), and `kubectl` for the optional Kubernetes step.
- `pip install -r src/requirements.txt` if DuckDB is missing from the image.

## S3 layout
| Data | Path |
|---|---|
| Raw | `s3://<BUCKET>/bigdata_project/raw/openflights/` (3 `.dat` files + `SHA256SUMS`) |
| Clean (Parquet) | `s3://<BUCKET>/bigdata_project/processed/clean/{airports,airlines,routes}/` |
| Results | `s3://<BUCKET>/bigdata_project/processed/results/{top_hubs,longest_routes}[_csv]/` |

## Repository layout
| Path | Content |
|---|---|
| `src/00_download_to_s3.sh` | Step 0: download the raw files, compute checksums, upload to S3 |
| `src/01_clean.py` | Step 1: Spark cleaning, raw → clean Parquet |
| `src/02_analyze.py` | Step 2: Spark analysis, clean → results (top hubs, longest routes) |
| `src/03_verify.py` | Step 3: independent verification with DuckDB from the raw files |
| `src/04_benchmark.py` | Step 4: pandas / DuckDB / Spark timings on the same computation |
| `src/run_pipeline.sh` | Runs steps 0 to 3 in order, logs in `logs/` |
| `src/common.py`, `src/config.env` | Shared Spark session, S3 paths and variables |
| `k8s/verify-job.yaml` | Kubernetes Job that runs step 3 in a separate pod |
| `evidence/` | Execution screenshots, numbered in pipeline order |
| `docs/BigData_Report_OpenFlights.docx` | Project report |

## How to reproduce
```bash
git clone https://github.com/ArthurSoupiron/bigdata_project.git && cd bigdata_project
export BUCKET=<onyxia_username>
bash src/run_pipeline.sh          # steps 0 to 3, logs in logs/
```

Step by step (each step overwrites its output, so a failed step can be re-run on its own):
```bash
cd src && source config.env
bash 00_download_to_s3.sh                                   # 0. ingestion into S3 raw
python 01_clean.py                                          # 1. Spark cleaning -> processed/clean
python 02_analyze.py                                        # 2. Spark analysis -> processed/results
python 03_verify.py "s3://$BUCKET/$RAW_PREFIX" \
  --results "s3://$BUCKET/$RESULTS_PREFIX/top_hubs"         # 3. DuckDB verification
mc cp "s3/$BUCKET/$RAW_PREFIX/routes.dat" ~/work/routes.dat
python 04_benchmark.py ~/work/routes.dat --runs 5 --scale 10   # 4. benchmark
```

Verification in a separate Kubernetes pod (optional): run the commands at the top of `k8s/verify-job.yaml` to create the ConfigMap and the Secret, then:
```bash
kubectl apply -f k8s/verify-job.yaml
kubectl logs job/openflights-verify
```
To run it again: `kubectl delete job openflights-verify`, then `apply` again.

## Results (run of 11/12/2026)
**Top 10 airports by distinct direct destinations**

| Rank | IATA | Airport | Destinations |
|---:|---|---|---:|
| 1 | FRA | Frankfurt am Main | 239 |
| 2 | CDG | Paris Charles de Gaulle | 237 |
| 3 | AMS | Amsterdam Schiphol | 232 |
| 4 | ISL | Istanbul Atatürk | 226 |
| 5 | ATL | Atlanta Hartsfield-Jackson | 217 |
| 6 | ORD | Chicago O'Hare | 206 |
| 7 | PEK | Beijing Capital | 205 |
| 8 | MUC | Munich | 191 |
| 9 | DME | Moscow Domodedovo | 189 |
| 10 | DFW | Dallas-Fort Worth | 187 |

All 10 counts are confirmed by DuckDB (`evidence/08_step3_duckdb_verification.png`).

**Longest real direct route:** Sydney (SYD) – Dallas-Fort Worth (DFW), 13,808 km, confirmed by DuckDB and consistent with gcmap.com. The two longer routes in the Spark output (Lusaka and Ndola to "Los Alamitos Army Air Field", Zambia) come from a wrong airport record in OpenFlights (airport 5613), which is explained in the report.

**Benchmark** (routes ×10, about 24 MB, average of 5 runs): DuckDB 0.530 s, pandas 5.387 s, Spark local[4] 8.196 s (plus 11.088 s of Spark start-up).

## Evidence
| File | Content |
|---|---|
| `01_step0_ingestion_run1.png` | Step 0, first run: download, checksums, upload |
| `02_step0_ingestion_run2.png` | Step 0, second run: same checksums (reproducible) |
| `03_step0_s3_raw_listing.png` | Raw zone on S3 |
| `04_step1_cleaning_log.png` | Step 1 log: cleaned row counts |
| `05_s3_clean_and_results_listing.png` | Clean and results zones on S3 |
| `06_step2_analysis_output.png` | Step 2 output: top hubs and longest routes |
| `07_step2_analysis_log.png` | Step 2 log and writes to S3 |
| `08_step3_duckdb_verification.png` | Step 3: DuckDB check, 10/10 OK |
| `09_step4_benchmark.png` | Step 4: benchmark results |
