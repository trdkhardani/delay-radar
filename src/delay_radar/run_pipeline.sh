#!/bin/bash

# Extract-Load
source ../../extract-load/.venv/bin/activate
python ../../extract-load/src/extract_load/main.py

# Transform
source ../../.venv/bin/activate
cd ../../delay_radar_transformation/
dbt build