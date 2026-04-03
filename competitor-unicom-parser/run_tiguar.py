#!/usr/bin/env python3
"""
Runner for TiguarAnalogies parsing.
Patches parser_uniqom to use a new DB and the Tiguar CSV.
"""

import sys
from pathlib import Path

# Patch paths BEFORE importing parser
import parser_uniqom
parser_uniqom.DB_PATH = Path(__file__).parent / "uniqom_tiguar.db"
parser_uniqom.INPUT_CSV = Path(__file__).parent / "input" / "TiguarAnalogies.brendtable.csv"
parser_uniqom.LOG_FILE = Path(__file__).parent / "parser_tiguar.log"

# Re-setup file logging to use new log file
import logging
for handler in parser_uniqom.logger.handlers[:]:
    if isinstance(handler, logging.FileHandler):
        parser_uniqom.logger.removeHandler(handler)
        handler.close()

fh = logging.FileHandler(parser_uniqom.LOG_FILE, encoding="utf-8")
fh.setLevel(logging.DEBUG)
fh.setFormatter(parser_uniqom.fmt)
parser_uniqom.logger.addHandler(fh)

if __name__ == "__main__":
    parser_uniqom.main()
