# Canadian labour-market analysis

Deliverable 2 for Big Data Analytics. Sanisha Shrestha and Liyu Chu.

This study covers British Columbia, Alberta, Quebec and Ontario in 2023–2025. It maps LFS occupation codes 05, 11, 12 and 16 to NOC 111, 212, 213 and 313. Spark produces the monthly aggregates. Pandas independently implements the same calculation for verification and a single-host runtime comparison.

## Set up the inputs

Use Python 3.12, Java 17 and a few gigabytes of disk space. Set JAVA_HOME to the Java 17 installation. Run these commands from this directory in a POSIX shell.

~~~sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt

DATA_DIR="$PWD/data"
mkdir -p "$DATA_DIR/raw" "$DATA_DIR/lfs"
for survey_year in 2023 2024 2025; do
  curl -fL "https://www150.statcan.gc.ca/n1/pub/71m0001x/2021001/hist/$survey_year-CSV.zip" \
    -o "$DATA_DIR/raw/$survey_year.zip"
  unzip -jo "$DATA_DIR/raw/$survey_year.zip" 'pub*.csv' -d "$DATA_DIR/lfs"
done
curl -fL "https://www150.statcan.gc.ca/n1/tbl/csv/14100444-eng.zip" -o "$DATA_DIR/raw/jvws.zip"
SPARK_LOCAL_IP=127.0.0.1 python analysis.py "$DATA_DIR"
~~~

- [Statistics Canada Labour Force Survey PUMF (71M0001X)](https://www150.statcan.gc.ca/n1/pub/71m0001x/71m0001x2021001-eng.htm)
- [Statistics Canada Job Vacancy and Wage Survey (Table 14-10-0444-01)](https://www150.statcan.gc.ca/t1/tbl1/en/tv.action?pid=1410044401)

Public-source archives can change with revisions. Archive hashes are in `results/snapshot.sha256`. The manifest also records the hashes and sizes of the monthly inputs used. The local deliverable preserves the original ZIP files in the sibling folder `Data snapshot`. To reproduce that exact snapshot, use those four archives in `$DATA_DIR/raw` in place of the downloads above. Clear old extracted inputs before switching snapshots.

## Viva demo

~~~sh
mkdir -p "$DATA_DIR/result"
SPARK_LOCAL_IP=127.0.0.1 python analysis.py "$DATA_DIR" \
  --worker spark4 --years 1 --output "$DATA_DIR/result/demo.csv"
python -c 'import pandas as pd, sys; d = pd.read_csv(sys.argv[1]); print("Cells:", len(d)); q = d.query("SURVYEAR == 2023 and SURVMNTH == 1 and PROV == 35").copy(); q["employee_hourly_pay"] = q.weighted_cents / q.wage_weight / 100; print(q[["NOC_43", "n", "wage_n", "employment", "employee_hourly_pay"]].to_string(index=False))' "$DATA_DIR/result/demo.csv"
~~~

Show the Spark read, filter and group aggregation in `spark_monthly`, followed by the 192-cell output and the four Ontario rows. The presentation's sample uses January 2025 from the full run. The one-year demo uses January 2023.

If you have Jupyter, open `viva.ipynb` using the same Python environment. The notebook defaults to the `data` folder. Export `DATA_DIR` before launching Jupyter if your inputs are stored elsewhere. Set `JAVA_HOME` and `SPARK_LOCAL_IP` as for the command-line demo.

## Read the outputs

- `annual.csv` contains 48 province–occupation–year cells. Employee pay is the weighted mean in nominal CAD per hour. Employment includes self-employment and averages twelve monthly weighted totals. The group's Q4 vacancy share divides by all-occupation vacancies in that province and quarter. JVWS offered hourly pay is a separate measure. One unreliable offered-wage cell is blank and retains its F flag.
- `spark4-3.csv` contains the Spark monthly aggregates. `input_manifest.csv` records file sizes, hashes and data-quality checks.
- `holdout.csv` and `metrics.json` show the 2025 holdout. The grouped estimate was fitted on 2023–2024. The comparisons use a pooled estimate and 2024 group means. Errors weight all 16 held-out cells equally.
- `timings.csv` records 27 observations. Wall time includes process and Spark startup, data reading, processing, collection, writing and cleanup. Downloads and audit checks run outside the timer. Each timed output is compared with the keyed Pandas reference. Each run starts a fresh process, with the operating system file cache left in place. Spark uses four shuffle partitions with adaptive execution disabled. `environment.json` records the versions and platform.
- `thread_tuning.csv` adds 36 measurements over the full input. It compares Pandas to Spark local[1], local[2], local[4], local[6] and local[8], both with fresh processes and after a warm-up in a reused process. Repeat with `SPARK_LOCAL_IP=127.0.0.1 python tune_threads.py "$DATA_DIR"`. Each test rereads the CSVs and writes a result with the same Spark shuffle settings. Spark reuses its session in the second protocol. OS file caching stays enabled, with no Spark DataFrame caching.
- `verify_snapshot.py` independently checks one LFS cell from the raw data and all 48 published JVWS vacancy counts. Run `python verify_snapshot.py "$DATA_DIR" results`.

LFS respondents can recur in different months. The record count describes survey records. We use a 30-record reporting threshold for wages and did not estimate survey uncertainty or statistical significance.

## AI use and team review

OpenAI Codex assisted with implementation, debugging, data checks, charts and presentation and report drafts. Each team member should verify the code, rehearse the demo and confirm the actual contribution breakdown before submission.
