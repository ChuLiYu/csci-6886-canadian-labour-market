# Canadian labour-market analysis

Deliverable 2 for Big Data Analytics. Sanisha Shrestha and Liyu Chu.

This study covers British Columbia, Alberta, Quebec and Ontario in 2023–2025. It maps LFS occupation codes 05, 11, 12 and 16 to NOC 111, 212, 213 and 313. Spark produces the monthly aggregates. Pandas independently implements the same calculation for verification and a single-host runtime comparison.

## Start here

| Location | What to open |
| --- | --- |
| [Viva guide](docs/VIVA.md) | Rehearsal, live demo, expected output and recorded fallback |
| [PowerPoint](deliverables/Deliverable%202%20-%20Canadian%20Labour%20Market%20Analysis.pptx) | Final slides with English speaker notes |
| [English presentation script](deliverables/presentation-script.md) | The slide-by-slide narration |
| [Word report](deliverables/Implementation%20and%20Evaluation%20Report.docx) · [PDF report](deliverables/Implementation%20and%20Evaluation%20Report.pdf) | Implementation and evaluation |
| [demo/](demo/) | Runnable demo and optional Jupyter notebook |
| [src/](src/) | Spark and Pandas analysis, thread benchmark and independent verification |
| [results/](results/) | Published aggregates, benchmark observations and input hashes |

## Team editing on Google Drive

- [Word report on Google Drive](https://docs.google.com/document/d/1j_NEyjwHavtsOeHyqranVjLrx_Xpi7i9/edit)
- [PowerPoint on Google Drive](https://docs.google.com/presentation/d/1hvowSSiOIQGdKHGTI4P8PSs8ACr6Ak47/edit)

## Reproduce the full analysis

Use Python 3.12 and Java 17. Run the [environment setup](docs/VIVA.md#1-prepare-the-demo) from the repository root, then obtain the four Statistics Canada archives. For the exact project snapshot, copy the ZIPs from the course deliverable's `Data snapshot` folder into `$DATA_DIR/raw` and skip the downloads.

~~~sh
export DATA_DIR="$PWD/data"
mkdir -p "$DATA_DIR/raw" "$DATA_DIR/lfs"
for survey_year in 2023 2024 2025; do
  curl -fL "https://www150.statcan.gc.ca/n1/pub/71m0001x/2021001/hist/$survey_year-CSV.zip" \
    -o "$DATA_DIR/raw/$survey_year.zip"
done
curl -fL "https://www150.statcan.gc.ca/n1/tbl/csv/14100444-eng.zip" -o "$DATA_DIR/raw/jvws.zip"
~~~

Published archives can change. For exact reproduction, the four checksums must match [snapshot.sha256](results/snapshot.sha256). Run the check and extract into a clean `lfs` directory when switching snapshots.

~~~sh
SNAPSHOT_MANIFEST="$PWD/results/snapshot.sha256"
(cd "$DATA_DIR/raw" && shasum -a 256 -c "$SNAPSHOT_MANIFEST")
for survey_year in 2023 2024 2025; do
  unzip -jo "$DATA_DIR/raw/$survey_year.zip" 'pub*.csv' -d "$DATA_DIR/lfs"
done
python src/analysis.py "$DATA_DIR"
~~~

- [Statistics Canada Labour Force Survey PUMF (71M0001X)](https://www150.statcan.gc.ca/n1/pub/71m0001x/71m0001x2021001-eng.htm)
- [Statistics Canada Job Vacancy and Wage Survey (Table 14-10-0444-01)](https://www150.statcan.gc.ca/t1/tbl1/en/tv.action?pid=1410044401)

Generated outputs go into `$DATA_DIR/result`. The published figures below use the archived project snapshot.

## Read the outputs

- `annual.csv` contains 48 province–occupation–year cells. Employee pay is the weighted mean in nominal CAD per hour. Employment includes self-employment and averages twelve monthly weighted totals. The group's Q4 vacancy share divides by all-occupation vacancies in that province and quarter. JVWS offered hourly pay is a separate measure. One unreliable offered-wage cell is blank and retains its F flag.
- `spark4-3.csv` contains the Spark monthly aggregates. `input_manifest.csv` records file sizes, hashes and data-quality checks.
- `holdout.csv` and `metrics.json` show the 2025 holdout. The grouped estimate was fitted on 2023–2024. The comparisons use a pooled estimate and 2024 group means. Errors weight all 16 held-out cells equally.
- `timings.csv` records 27 observations. Wall time includes process and Spark startup, data reading, processing, collection, writing and cleanup. Downloads and audit checks run outside the timer. Each timed output is compared with the keyed Pandas reference. Each run starts a fresh process, with the operating system file cache left in place. Spark uses four shuffle partitions with adaptive execution disabled. `environment.json` records the versions and platform.
- `thread_tuning.csv` adds 36 measurements over the full input. It compares Pandas to Spark local[1], local[2], local[4], local[6] and local[8], both with fresh processes and after a warm-up in a reused process. Repeat with `SPARK_LOCAL_IP=127.0.0.1 python src/tune_threads.py "$DATA_DIR"`. Each test rereads the CSVs and writes a result with the same Spark shuffle settings. Spark reuses its session in the second protocol. OS file caching stays enabled, with no Spark DataFrame caching.
- [verify_snapshot.py](src/verify_snapshot.py) independently checks one LFS cell from the raw data and all 48 published JVWS vacancy counts. Run `python src/verify_snapshot.py "$DATA_DIR" results`.

LFS respondents can recur in different months. The record count describes survey records. We use a 30-record reporting threshold for wages and did not estimate survey uncertainty or statistical significance.

## AI use and team review

OpenAI Codex assisted with implementation, debugging, data checks, charts and presentation and report drafts. Both team members independently reviewed and verified the code, validation outputs, reproducibility scripts, and visual results, rehearsed the live demonstration, and confirmed the equal division of responsibilities.
