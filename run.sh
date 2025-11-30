#!/bin/bash

# Example:
# ./run.sh --dataset_A data/a.parquet --dataset_B data/b.parquet --output out --top_x 10

spark-submit \
  --master local[*] \
  src/main.py \
  "$@"
