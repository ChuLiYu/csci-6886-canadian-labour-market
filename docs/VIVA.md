# Viva and live demo guide

Use this guide with the [PowerPoint](../deliverables/Deliverable%202%20-%20Canadian%20Labour%20Market%20Analysis.pptx) and [English speaker script](../deliverables/presentation-script.md). Aim for a three-minute demo walkthrough during rehearsal. Open slide 12, a terminal at the repository root, and [the Spark transformation](../src/analysis.py) before presenting.

## 1. Prepare the demo

Run from the repository root. Install Python 3.12 and Java 17 before rehearsal. On macOS, the command below selects an installed Java 17. On Linux, set `JAVA_HOME` to the Java 17 installation and skip that line.

~~~sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
export SPARK_LOCAL_IP=127.0.0.1
"$JAVA_HOME/bin/java" -version
export DATA_DIR="$PWD/data"
mkdir -p "$DATA_DIR/raw" "$DATA_DIR/lfs"
~~~

Copy `2023.zip` from the course deliverable's `Data snapshot` folder into `$DATA_DIR/raw`. If that copy is unavailable, download the official archive using the command below. Use a matching archive to reproduce the submitted demo. If the published ZIP has changed and you cannot get the project copy, use the recorded option in step 4.

~~~sh
# Run this download only if you need the official copy.
curl -fL 'https://www150.statcan.gc.ca/n1/pub/71m0001x/2021001/hist/2023-CSV.zip' \
  -o "$DATA_DIR/raw/2023.zip"
~~~

~~~sh
SNAPSHOT_MANIFEST="$PWD/results/snapshot.sha256"
(cd "$DATA_DIR/raw" && awk '$2 == "2023.zip"' "$SNAPSHOT_MANIFEST" | shasum -a 256 -c)
~~~

When the check says `2023.zip: OK`, extract the 12 monthly files and run both modes once. Once prepared, the live demo uses local files. The recorded mode uses the committed results and the Python environment.

~~~sh
unzip -jo "$DATA_DIR/raw/2023.zip" 'pub*.csv' -d "$DATA_DIR/lfs"
python -m demo.run_demo
python -m demo.run_demo --recorded
~~~

Both commands should print the table below. Reopen the same virtual environment and export the same variables if you switch terminals.

## 2. Walk through Spark and show the result

| Rehearsal time | On screen | English cue |
| --- | --- | --- |
| 0:00–0:30 | Slide 12, then run `python -m demo.run_demo` | “This live run reads twelve monthly Labour Force Survey files for 2023 and uses four local Spark worker threads.” |
| 0:30–1:20 | In [analysis.py](../src/analysis.py), show `spark_monthly` while the command runs | “Spark reads the CSVs, casts the fields and filters to employed records in scope with positive survey weights. It groups by year, month, province and occupation. For employee pay, we divide weighted wage cents by the eligible survey weights and convert to dollars.” |
| 1:20–2:05 | Return to the terminal and point to 192 cells and the four Ontario rows | “Twelve months, four provinces and four occupations give us 192 groups. Here are the four groups for Ontario in January 2023. The engineering group has a weighted employment estimate of 108,250 and average employee pay of 51 dollars and 50 cents per hour.” |
| 2:05–3:00 | Show slides 10 and 11 if discussing performance | “With fresh processes, Pandas took 4.42 seconds and the fastest Spark configuration took 10.93 seconds. With reused processes, Spark with six threads took 2.64 seconds and Pandas took 4.13 seconds. Both engines read the same input and their results were checked against each other.” |

The live program uses January 2023 for its example. Slide 3 shows January 2025 from the full three-year run. The live command writes `$DATA_DIR/result/demo.csv`.

| NOC | Ontario occupation in January 2023 | Employed records | Wage records | Weighted employment | Employee pay (CAD/h) |
| --- | --- | ---: | ---: | ---: | ---: |
| 111 | Finance | 567 | 457 | 220,227 | 44.79 |
| 212 | Applied sciences | 1,033 | 894 | 431,230 | 49.49 |
| 213 | Engineering | 284 | 257 | 108,250 | 51.50 |
| 313 | Nursing and allied health | 461 | 447 | 148,786 | 41.14 |

If asked to show the CSV behind the terminal table, print the header and filter to the same four rows. The CSV includes the weight total and weighted wage in cents used to compute employee pay.

~~~sh
awk -F, 'NR == 1 || ($1 == 2023 && $2 == 1 && $3 == 35)' "$DATA_DIR/result/demo.csv"
~~~

## 3. Find the evidence for questions

- **Why are employment and wage counts different?** Employment includes self-employed records. Employee pay uses records from employees with positive hourly pay. The weighted estimate and the sample count measure different quantities.
- **What did the holdout show?** On the 16 province–occupation cells in 2025, the 2024 baseline had lower mean absolute error than the grouped 2023–2024 estimate, at CAD 2.12 versus CAD 3.23 per hour. See slide 9 and [metrics.json](../results/metrics.json).
- **When did Spark win?** Six local threads were fastest with a reused Spark session on this machine. Each timed run reread the CSVs, Spark DataFrames were uncached, and the operating system file cache stayed enabled. The displayed times are medians of three runs. See [thread_tuning.csv](../results/thread_tuning.csv). To repeat the comparison outside the talk, prepare the full dataset using the [README](../README.md#reproduce-the-full-analysis) and run `python src/tune_threads.py "$DATA_DIR"`. Choose a subset of settings with `--threads 4 6`.
- **Can employee pay and vacancy pay be combined?** They come from different surveys. LFS estimates hourly pay for employees. JVWS estimates offered wages for open positions. The report presents them separately.

## 4. Use the recorded fallback or notebook

If Spark fails to start or the demo files are unavailable, show the same four rows from the submitted Spark results.

~~~sh
python -m demo.run_demo --recorded
~~~

Say “I’m showing the saved Spark results from our full run, filtered to the same 2023 demo.” If the Python environment also fails, open this guide's expected output table or the committed [monthly aggregates](../results/spark4-3.csv).

For the notebook version, open [viva.ipynb](../demo/viva.ipynb) in a Jupyter session launched from the repo root with the same Python environment and setup variables. Use **Run All**. Set `recorded = True` in the first code cell to use the saved results.
