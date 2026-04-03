import csv
from collections.abc import Generator
from pathlib import Path

from parser_base.schemas import ParseRequest


def csv_reader(path: str | Path) -> Generator[ParseRequest, None, None]:
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=";")
        next(reader)  # skip header
        for row in reader:
            name, oem, *_ = row
            if not oem.strip():
                continue
            yield ParseRequest(name=name.strip(), oem=oem.strip())
