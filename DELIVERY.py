#!/usr/bin/env python
"""Project file report.

Counts what is in the repository. It does not run the test suite and it does
not measure throughput, latency or accuracy, so it prints nothing about them.
Run the tests with `python3 -m pytest tests`.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parent
GROUPS = [
    ("PRODUCTION CODE", sorted((ROOT / "core_pipeline").glob("*.py"))),
    ("TESTS", sorted((ROOT / "tests").glob("test_*.py"))),
    ("DOCUMENTATION", sorted(p for p in [ROOT / "README.md", ROOT / "PROJECT_SUMMARY.md"] if p.is_file())),
]


def count_lines(path):
    return path.read_text(encoding="utf-8", errors="ignore").count("\n") + 1


def main():
    print("=" * 70)
    print("XAUUSD DATA PIPELINE - FILE REPORT")
    print("=" * 70)
    total = 0
    for title, files in GROUPS:
        print(f"\n{title}")
        subtotal = 0
        for path in files:
            lines = count_lines(path)
            subtotal += lines
            print(f"  {path.name:34s} {lines:5d} lines")
        print(f"  {'subtotal':34s} {subtotal:5d} lines")
        total += subtotal
    print("\n" + "=" * 70)
    print(f"TOTAL {total} lines")
    print("=" * 70)
    print("\nNot reported here, because this script does not measure it:")
    print("  test results      -> python3 -m pytest tests")
    print("  throughput        -> not measured in this repository")
    print("  latency           -> not measured in this repository")
    print("  sentiment accuracy-> no labelled set in this repository")


if __name__ == "__main__":
    main()
