"""Run the one-year Spark demo or show the corresponding published results."""

import argparse
import os
from pathlib import Path

import pandas as pd

from src.analysis import KEY, NOC, PROVINCES, paths_for, spark_monthly

REPO_ROOT = Path(__file__).resolve().parents[1]
OCCUPATIONS = {
    111: "Finance",
    212: "Applied sciences",
    213: "Engineering",
    313: "Nursing and allied health",
}


def default_data_dir() -> Path:
    return Path(os.environ.get("DATA_DIR", REPO_ROOT / "data")).expanduser().resolve()


def run_live(data_dir: Path, output: Path, threads: int = 4) -> pd.DataFrame:
    paths = paths_for(data_dir.resolve() / "lfs", 1)
    missing = [path.name for path in paths if not path.is_file()]
    if missing:
        raise FileNotFoundError(
            f"Missing 2023 CSVs in {paths[0].parent}: {', '.join(missing)}. "
            "See docs/VIVA.md to prepare the inputs."
        )

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    output.parent.mkdir(parents=True, exist_ok=True)
    spark_monthly(paths, threads, output)
    return pd.read_csv(output)


def load_recorded() -> pd.DataFrame:
    results = pd.read_csv(REPO_ROOT / "results" / "spark4-3.csv")
    return results.loc[results.SURVYEAR.eq(2023)]


def summarize(results: pd.DataFrame) -> pd.DataFrame:
    expected_count = 12 * len(PROVINCES) * len(NOC)
    if len(results) != expected_count or results.duplicated(KEY).any():
        raise ValueError(f"Expected {expected_count} unique monthly cells from 2023")

    sample = results.loc[
        results.SURVYEAR.eq(2023) & results.SURVMNTH.eq(1) & results.PROV.eq(35)
    ].sort_values("NOC_43").copy()
    if set(sample.NOC_43) != set(NOC) or not sample.wage_weight.gt(0).all():
        raise ValueError("Expected four Ontario occupation groups with positive wage weights")

    return pd.DataFrame({
        "NOC": sample.NOC_43.map(NOC),
        "Occupation": sample.NOC_43.map(NOC).map(OCCUPATIONS),
        "Employed records": sample.n,
        "Wage records": sample.wage_n,
        "Weighted employment": sample.employment,
        "Employee pay (CAD/h)": (sample.weighted_cents / sample.wage_weight / 100).round(2),
    }).reset_index(drop=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=default_data_dir())
    parser.add_argument("--threads", type=int, default=4, help="Spark local worker threads")
    parser.add_argument("--recorded", action="store_true", help="read the published results")
    args = parser.parse_args()
    if args.threads < 1:
        parser.error("--threads must be positive")

    if args.recorded:
        print("Recorded Spark results from the repository (2023 subset)", flush=True)
        results = load_recorded()
    else:
        output = args.data_dir / "result" / "demo.csv"
        print(f"Running Spark local[{args.threads}] on the 12 monthly 2023 LFS CSVs", flush=True)
        try:
            results = run_live(args.data_dir, output, args.threads)
        except FileNotFoundError as error:
            parser.exit(1, f"{error}\n")
        print(f"Output CSV: {output}")

    sample = summarize(results)
    print(f"{len(results)} aggregated month–province–occupation cells")
    print("\nOntario | January 2023")
    print(sample.to_string(index=False, formatters={
        "Weighted employment": "{:,.0f}".format,
        "Employee pay (CAD/h)": "{:.2f}".format,
    }))


if __name__ == "__main__":
    main()
