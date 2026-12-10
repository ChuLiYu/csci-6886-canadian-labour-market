"""Independently check a sampled LFS cell and the 48 JVWS vacancy values."""

import csv
import io
import re
import sys
from decimal import Decimal
from pathlib import Path
from zipfile import ZipFile


def verify_lfs(data: Path, results: Path) -> None:
    """Recompute one sample cell (Ontario Engineering, Jan 2025) from raw CSV using exact Decimal arithmetic."""
    employment = employee_weight = weighted_wage = Decimal(0)
    employed = employees = 0
    with (data / "lfs/pub0125.csv").open(newline="") as file:
        for row in csv.DictReader(file):
            if row["PROV"] != "35" or row["NOC_43"].zfill(2) != "12" or row["LFSSTAT"] not in {"1", "2"}:
                continue
            weight = Decimal(row["FINALWT"])
            if weight <= 0:
                continue
            employment += weight
            employed += 1
            if row["COWMAIN"] in {"1", "2"} and row["HRLYEARN"].strip() and Decimal(row["HRLYEARN"]) > 0:
                employee_weight += weight
                weighted_wage += Decimal(row["HRLYEARN"]) * weight
                employees += 1

    with (results / "spark4-3.csv").open(newline="") as file:
        row = next(row for row in csv.DictReader(file)
                   if tuple(float(row[k]) for k in ("SURVYEAR", "SURVMNTH", "PROV", "NOC_43")) == (2025, 1, 35, 12))
    assert int(row["n"]) == employed and int(row["wage_n"]) == employees
    assert abs(Decimal(row["employment"]) - employment) < Decimal("0.000001")
    assert abs(Decimal(row["wage_weight"]) - employee_weight) < Decimal("0.000001")
    assert abs(Decimal(row["weighted_cents"]) - weighted_wage) < Decimal("0.01")
    print(f"Ontario engineering, January 2025: {employed} employed records, {employees} wage records, "
          f"{employment} weighted employment, CAD {weighted_wage / employee_weight / 100:.2f}/hour.")


def verify_vacancies(data: Path, results: Path) -> None:
    """Cross-check all 48 province-occupation Q4 vacancy counts in annual.csv against raw JVWS table 14100444.csv."""
    with (results / "annual.csv").open(newline="") as file:
        expected = {(f"{int(float(row['year']))}-10", row["province"], str(int(float(row["noc"])))): Decimal(row["q4_vacancies"])
                    for row in csv.DictReader(file)}
    with ZipFile(data / "raw/jvws.zip") as zip_file, zip_file.open("14100444.csv") as source:
        for row in csv.DictReader(io.TextIOWrapper(source, encoding="utf-8-sig", newline="")):
            if row["Statistics"] != "Job vacancies":
                continue
            occupation = next(value for key, value in row.items() if "National Occupational Classification" in key)
            code = re.search(r"\[(\d{3})\]$", occupation)
            if code is None:
                continue
            key = (row["REF_DATE"], row["GEO"], code[1])
            if key in expected:
                assert Decimal(row["VALUE"]) == expected.pop(key), key
                if not expected:
                    break
    assert not expected, expected
    print("All 48 province–occupation Q4 vacancy counts match the source table.")


if __name__ == "__main__":
    data_root, result_root = map(Path, sys.argv[1:])
    verify_lfs(data_root, result_root)
    verify_vacancies(data_root, result_root)
