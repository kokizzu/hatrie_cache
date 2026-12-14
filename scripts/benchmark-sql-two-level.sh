#!/bin/sh
set -eu

PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/sql_two_level_benchmark.py
