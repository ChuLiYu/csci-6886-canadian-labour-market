"""Compare local Spark thread counts against Pandas on the full CSV workload."""

import argparse
import subprocess
import sys
from pathlib import Path
from time import perf_counter

import numpy as np
import pandas as pd

from analysis import KEY, SUMS, pandas_monthly, paths_for, spark_monthly, spark_session


def verify(output: Path, reference: pd.DataFrame) -> None:
    actual = pd.read_csv(output).sort_values(KEY).reset_index(drop=True)
    pd.testing.assert_frame_equal(actual[KEY + SUMS[:2]], reference[KEY + SUMS[:2]],
                                  check_dtype=False, check_exact=True)
    np.testing.assert_allclose(actual[SUMS[2:]], reference[SUMS[2:]], rtol=1e-9, atol=1e-6)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data", type=Path)
    parser.add_argument("--threads", type=int, nargs="+", default=[1, 2, 4, 6, 8])
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if min(args.threads) < 1 or len(set(args.threads)) != len(args.threads) or args.repeats < 1:
        parser.error("Provide unique positive thread counts and a positive number of repeats")
    paths = paths_for(args.data / "lfs", 3)
    reference = pandas_monthly(paths).sort_values(KEY).reset_index(drop=True)
    output = args.data / "result"
    output.mkdir(exist_ok=True)
    artifact = output / "thread-output.csv"
    measurements = []
    cases = [0, *args.threads]

    def record(protocol: str, threads: int, repeat: int, start: float) -> None:
        elapsed = perf_counter() - start
        verify(artifact, reference)
        row = dict(protocol=protocol, engine="spark" if threads else "pandas",
                   threads=threads, repeat=repeat, seconds=elapsed, groups=len(reference))
        measurements.append(row)
        pd.DataFrame(measurements).to_csv(output / "thread_tuning.csv", index=False)
        print(row, flush=True)

    # Protocol 1 (cold_process): fresh Python + JVM startup per run (captures startup overhead)
    for i in range(args.repeats):
        rotated = cases[i % len(cases):] + cases[:i % len(cases)]
        for threads in rotated:
            cmd = [sys.executable, str(Path(__file__).with_name("analysis.py")), str(args.data),
                   "--worker", "spark" if threads else "pandas", "--threads", str(threads),
                   "--years", "3", "--output", str(artifact)]
            start = perf_counter()
            subprocess.run(cmd, check=True)
            record("cold_process", threads, i + 1, start)

    # Protocol 2 (reused_process): 1 untimed warm-up pass followed by 3 timed runs in the same SparkSession
    for threads in cases:
        session = spark_session(threads) if threads else None
        try:
            for repeat in range(args.repeats + 1):
                start = perf_counter()
                if session is None:
                    pandas_monthly(paths).sort_values(KEY).to_csv(artifact, index=False)
                else:
                    spark_monthly(paths, threads, artifact, session=session)
                if repeat:
                    record("reused_process", threads, repeat, start)
                else:
                    verify(artifact, reference)
        finally:
            if session is not None:
                session.stop()
    artifact.unlink()


if __name__ == "__main__":
    main()
