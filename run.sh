#!/bin/bash
# Usage example:
# ./run.sh --dataset_A data/dataset_A.parquet --dataset_B data/dataset_B.parquet --output data/output --top_x 10

echo ""
echo "============================================================"
echo "PySpark Job Configuration"
echo "============================================================"
echo "Master: local[*]"
echo "============================================================"
echo ""

# Run PySpark job with py-files to distribute custom modules
spark-submit \
    --master local[*] \
    --py-files src/rdd_processing.py,src/spark_context.py,src/utils.py \
    src/main.py "$@"

# Check exit status
if [ $? -ne 0 ]; then
    echo ""
    echo "[ERROR] Spark job failed with error code $?"
    exit 1
fi

echo ""
echo "[SUCCESS] Spark job completed successfully!"