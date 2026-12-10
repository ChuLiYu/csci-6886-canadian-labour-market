"""Reproduce the four-province LFS and JVWS analysis and local benchmark."""

import argparse
import hashlib
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

# Approved study scope: 4 Canadian provinces (StatCan PROV codes) and 4 occupation groups (LFS NOC_43 -> 3-digit NOC 2021)
PROVINCES = {59: "British Columbia", 48: "Alberta", 24: "Quebec", 35: "Ontario"}
NOC = {5: 111, 11: 212, 12: 213, 16: 313}
# Minimal 8 LFS columns needed for filtering, survey-weighted employment, and employee hourly pay (HRLYEARN is in cents)
COLS = ["SURVYEAR", "SURVMNTH", "LFSSTAT", "PROV", "NOC_43", "COWMAIN", "HRLYEARN", "FINALWT"]
KEY = ["SURVYEAR", "SURVMNTH", "PROV", "NOC_43"]
SUMS = ["n", "wage_n", "employment", "wage_weight", "weighted_cents"]
ANNUAL = ["year", "province", "noc"]


def paths_for(root: Path, years: int) -> list[Path]:
    return [root / f"pub{month:02}{year % 100:02}.csv"
            for year in range(2023, 2023 + years) for month in range(1, 13)]


def audit(root: Path) -> pd.DataFrame:
    """Validate all 36 monthly LFS files: date alignment, unique REC_NUM, SHA-256 fingerprint, and missing/invalid values."""
    records = []
    for i, path in enumerate(paths_for(root, 3)):
        x = pd.read_csv(path, usecols=["SURVYEAR", "SURVMNTH", "REC_NUM", *COLS[2:]], dtype=float)
        assert (x.SURVYEAR == 2023 + i // 12).all() and (x.SURVMNTH == i % 12 + 1).all(), path
        assert x.REC_NUM.notna().all() and not x.REC_NUM.duplicated().any(), path
        # LFSSTAT 1/2 = employed (at work or absent); COWMAIN 1/2 = public or private employee (excludes self-employed for wages)
        eligible = x.LFSSTAT.isin([1, 2]) & x.PROV.isin(PROVINCES) & x.NOC_43.isin(NOC)
        employees = eligible & x.COWMAIN.isin([1, 2])
        records.append(dict(file=path.name, rows=len(x), bytes=path.stat().st_size,
                            sha256=hashlib.file_digest(path.open("rb"), "sha256").hexdigest(),
                            bad_weight=int((eligible & ~(x.FINALWT > 0)).sum()),
                            missing_employee_wage=int((employees & x.HRLYEARN.isna()).sum()),
                            nonpositive_employee_wage=int((employees & (x.HRLYEARN <= 0)).sum())))
    manifest = pd.DataFrame(records)
    assert len(manifest) == 36 and manifest.sha256.is_unique
    return manifest


def pandas_monthly(paths: list[Path]) -> pd.DataFrame:
    """Independent Pandas implementation of monthly aggregation, used both for exact verification and runtime comparison."""
    outputs = []
    for path in paths:
        frame = pd.read_csv(path, usecols=COLS, dtype=float)
        x = frame.loc[frame.LFSSTAT.isin([1, 2]) & frame.PROV.isin(PROVINCES)
                      & frame.NOC_43.isin(NOC) & (frame.FINALWT > 0)].copy()
        valid = x.COWMAIN.isin([1, 2]) & (x.HRLYEARN > 0)
        x["n"], x["wage_n"] = 1, valid.astype(int)
        x["employment"], x["wage_weight"] = x.FINALWT, x.FINALWT.where(valid, 0)
        x["weighted_cents"] = (x.FINALWT * x.HRLYEARN).where(valid, 0)
        outputs.append(x.groupby(KEY, as_index=False)[SUMS].sum())
    return pd.concat(outputs, ignore_index=True)


def spark_session(threads: int):
    """Create a deterministic local SparkSession (UI off, fixed 4 shuffle partitions, AQE off for fair benchmarking)."""
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master(f"local[{threads}]").appName("LFS grouped estimates")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.adaptive.enabled", "false").config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.driver.host", "127.0.0.1").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def spark_monthly(paths: list[Path], threads: int, out: Path, session=None) -> None:
    """Core PySpark pipeline: explicit-schema CSV read -> select/cast -> filter -> survey-weighted groupBy/agg."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructField, StructType, StringType

    import csv
    with paths[0].open() as source:
        header = next(csv.reader(source))
    spark = session if session is not None else spark_session(threads)
    try:
        # Read CSVs with an explicit string schema to skip expensive schema inference, then cast only the 8 needed columns
        schema = StructType([StructField(name, StringType()) for name in header])
        raw = spark.read.option("header", True).option("enforceSchema", False).schema(schema).csv(
            [str(path) for path in paths])
        frame = raw.select(*(F.col(c).cast("double").alias(c) for c in COLS))
        # Filter to employed respondents in the 4 provinces and 4 NOC groups with positive survey weight
        x = frame.filter(F.col("LFSSTAT").isin(1, 2) & F.col("PROV").isin(*PROVINCES)
                         & F.col("NOC_43").isin(*NOC) & (F.col("FINALWT") > 0))
        valid = F.col("COWMAIN").isin(1, 2) & (F.col("HRLYEARN") > 0)
        # Aggregate into month x province x occupation cells (576 rows across 36 months)
        grouped = x.groupBy(*KEY).agg(
            F.count("*").alias("n"),
            F.sum(F.when(valid, 1).otherwise(0)).alias("wage_n"),
            F.sum("FINALWT").alias("employment"),
            F.sum(F.when(valid, F.col("FINALWT")).otherwise(0)).alias("wage_weight"),
            F.sum(F.when(valid, F.col("FINALWT") * F.col("HRLYEARN")).otherwise(0)).alias("weighted_cents"))
        pd.DataFrame([r.asDict() for r in grouped.orderBy(*KEY).collect()]).to_csv(out, index=False)
    finally:
        if session is None:
            spark.stop()


def annualize(monthly: pd.DataFrame) -> pd.DataFrame:
    """Roll up 576 monthly cells into 48 annual cells (12-month avg employment; >=30 wage records reporting threshold)."""
    assert len(monthly) == 576 and not monthly.duplicated(KEY).any()
    grouped = monthly.groupby(["SURVYEAR", "PROV", "NOC_43"])
    assert (grouped.size() == 12).all()
    annual = grouped[SUMS].sum().reset_index().rename(columns={"SURVYEAR": "year", "PROV": "province", "NOC_43": "noc"})
    annual["province"] = annual.province.map(PROVINCES)
    annual["noc"] = annual.noc.map(NOC)
    annual["avg_monthly_employment"] = annual.employment / 12
    annual["mean_hourly_pay"] = (annual.weighted_cents / annual.wage_weight / 100).where(annual.wage_n >= 30)
    return annual.drop(columns="employment")


def vacancy_table(archive: Path) -> pd.DataFrame:
    """Stream-parse JVWS Table 14-10-0444-01 in chunks for Q4 (October) vacancies and offered wages, preserving StatCan flags."""
    from zipfile import ZipFile

    records = []
    with ZipFile(archive) as zipped, zipped.open("14100444.csv") as file:
        for chunk in pd.read_csv(file, chunksize=200_000, low_memory=False, dtype={"REF_DATE": str}):
            noc_col = next(c for c in chunk.columns if "National Occupational Classification" in c)
            selected = chunk.loc[chunk.REF_DATE.isin(["2023-10", "2024-10", "2025-10"])
                                 & chunk.GEO.isin(PROVINCES.values())].copy()
            selected["noc"] = selected[noc_col].str.extract(r"\[(\d{3})\]\s*$")[0].astype(float)
            selected.loc[selected[noc_col].eq("Total, all occupations"), "noc"] = -1
            selected = selected[selected.noc.isin([*NOC.values(), -1])].copy()
            selected["year"] = selected.REF_DATE.str[:4].astype(int)
            records.append(selected.rename(columns={"GEO": "province"})[[*ANNUAL, "Statistics", "VALUE", "STATUS"]])
    filtered = pd.concat(records, ignore_index=True)
    filtered["stat"] = filtered.Statistics.map({"Job vacancies": "q4_vacancies",
                                                "Average offered hourly wage": "q4_offered_pay"})
    filtered = filtered[filtered.stat.notna()].copy()
    assert not filtered.duplicated([*ANNUAL, "stat"]).any(), filtered[filtered.duplicated([*ANNUAL, "stat"], keep=False)]
    filtered.loc[filtered.STATUS.isin(["F", "x", "..", "..."]), "VALUE"] = np.nan
    total = filtered[(filtered.noc == -1) & (filtered.stat == "q4_vacancies")].set_index(["year", "province"]).VALUE
    assert len(total) == 12 and (total > 0).all(), filtered
    filtered = filtered[filtered.noc != -1]
    assert len(filtered) == 96, filtered
    values = filtered.pivot(index=ANNUAL, columns="stat", values="VALUE")
    flags = filtered.pivot(index=ANNUAL, columns="stat", values="STATUS").add_suffix("_status")
    result = values.join(flags).join(total.rename("all_occupation_q4_vacancies"), on=["year", "province"])
    result["q4_vacancy_share_pct"] = 100 * result.q4_vacancies / result.all_occupation_q4_vacancies
    return result.reset_index()


def evaluate(annual: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """Temporal holdout check: fit weighted group means on 2023-2024 and score MAE/RMSE on the 16 held-out 2025 cells."""
    train, test = annual[annual.year < 2025], annual[annual.year == 2025]
    eligible = train[train.mean_hourly_pay.notna()]
    if len(eligible) != 32 or test.mean_hourly_pay.isna().any():
        raise ValueError("Suppressed wage cells require a revised holdout protocol")
    # Primary model: 2023-2024 survey-weighted province x NOC mean
    sums = eligible.groupby(["province", "noc"])[["weighted_cents", "wage_weight"]].sum()
    prediction = (sums.weighted_cents / sums.wage_weight / 100).rename("historical_pay")
    validation = test[[*ANNUAL, "mean_hourly_pay"]].join(prediction, on=["province", "noc"])
    # Benchmark 1: single pooled mean across all groups; Benchmark 2: latest-year (2024) group mean
    validation["pooled_baseline"] = eligible.weighted_cents.sum() / eligible.wage_weight.sum() / 100
    validation["latest_year_baseline"] = validation.join(
        train[train.year == 2024].set_index(["province", "noc"]).mean_hourly_pay.rename("lag"), on=["province", "noc"]).lag
    metrics = {}
    for model in ["historical_pay", "pooled_baseline", "latest_year_baseline"]:
        err = validation[model] - validation.mean_hourly_pay
        metrics[model] = {"mae": float(err.abs().mean()), "rmse": float(np.sqrt((err ** 2).mean()))}
    return validation, metrics


def save_analysis(root: Path, out: Path) -> None:
    annual = annualize(pd.read_csv(out / "spark4-3.csv"))
    vacancy = vacancy_table(root / "raw" / "jvws.zip")
    joined = annual.merge(vacancy, on=ANNUAL, how="outer", validate="one_to_one", indicator=True)
    assert len(joined) == 48 and (joined._merge == "both").all()
    joined.drop(columns="_merge").to_csv(out / "annual.csv", index=False)
    validation, metrics = evaluate(annual)
    validation.to_csv(out / "holdout.csv", index=False)
    (out / "metrics.json").write_text(json.dumps(metrics, indent=2))


def run(root: Path, repetitions: int, phase: str) -> None:
    out = root / "result"
    out.mkdir(exist_ok=True)
    if phase == "analysis":
        save_analysis(root, out)
        return
    manifest = audit(root / "lfs")
    manifest.to_csv(out / "input_manifest.csv", index=False)
    for path in sorted((root / "raw").glob("*.zip")):
        with path.open("rb") as source:
            print(f"{hashlib.file_digest(source, 'sha256').hexdigest()}  {path.name}", flush=True)
    monthly = pandas_monthly(paths_for(root / "lfs", 3)).sort_values(KEY)
    (out / "environment.json").write_text(json.dumps({
        "machine": platform.machine(), "os": platform.platform(),
        "python": platform.python_version(), "pandas": pd.__version__, "spark": "4.0.1",
        "java": subprocess.run(
            [str(Path(os.environ["JAVA_HOME"]) / "bin" / "java") if "JAVA_HOME" in os.environ else "java", "-version"],
            text=True, capture_output=True, check=True,
        ).stderr,
    }, indent=2))
    timings = []
    for repeat in range(repetitions):
        modes = ["pandas", "spark1", "spark4"]
        modes = modes[repeat % 3:] + modes[:repeat % 3]
        for years in range(1, 4):
            for mode in modes:
                target = out / f"{mode}-{years}.csv"
                start = time.perf_counter()
                subprocess.run([sys.executable, __file__, str(root), "--worker", mode,
                                "--years", str(years), "--output", str(target)], check=True)
                elapsed = time.perf_counter() - start
                actual = pd.read_csv(target).sort_values(KEY).reset_index(drop=True)
                expected = monthly[monthly.SURVYEAR < 2023 + years].reset_index(drop=True)
                pd.testing.assert_frame_equal(actual[KEY + ["n", "wage_n"]], expected[KEY + ["n", "wage_n"]],
                                              check_dtype=False, check_exact=True)
                np.testing.assert_allclose(actual[SUMS[2:]], expected[SUMS[2:]], rtol=1e-9, atol=1e-6)
                timings.append(dict(repeat=repeat + 1, years=years, mode=mode, seconds=elapsed,
                                    rows=int(manifest.iloc[:12 * years].rows.sum())))
                pd.DataFrame(timings).to_csv(out / "timings.csv", index=False)
                print(timings[-1], flush=True)
    if phase == "all":
        save_analysis(root, out)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("--worker", choices=["pandas", "spark", "spark1", "spark4"])
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--years", type=int, choices=[1, 2, 3], default=3)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--phase", choices=["analysis", "benchmark", "all"], default="all")
    args = parser.parse_args()
    if not args.worker:
        run(args.root.resolve(), args.repetitions, args.phase)
    elif args.worker == "pandas":
        pandas_monthly(paths_for(args.root / "lfs", args.years)).sort_values(KEY).to_csv(args.output, index=False)
    else:
        threads = args.threads if args.worker == "spark" else int(args.worker[-1])
        if threads < 1:
            parser.error("--threads must be positive")
        spark_monthly(paths_for(args.root / "lfs", args.years), threads, args.output)


if __name__ == "__main__":
    main()
