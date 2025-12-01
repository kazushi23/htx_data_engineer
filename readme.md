a) The code must be style checked by Flake8 python linter e.g.
https://github.com/PyCQA/flake8. (5 marks)

<!-- pip install flake8 -->

./run.sh \
  --dataset_A data/dataset_A.parquet \
  --dataset_B data/dataset_B.parquet \
  --output data/output \
  --top_x 10

Other Advanced PySpark Techniques
Beyond salting, several other techniques are used to optimize PySpark jobs:
Broadcast Join: If one DataFrame is small enough to fit into memory, broadcasting it to all worker nodes avoids a costly shuffle of the larger DataFrame. Spark can automatically decide to do this using Adaptive Query Execution (AQE) or a BROADCAST hint.
Adaptive Query Execution (AQE): A Spark 3.x feature that dynamically optimizes query execution at runtime based on statistics collected during execution. It can handle skewed joins automatically using hints, coalesce partitions, and change sort merge joins to broadcast hash joins.
Optimal Partitioning: Choosing the right number of partitions (typically 2-4 times the number of CPU cores in the cluster) ensures efficient parallel processing and good cluster resource utilization.
Bucketing: Pre-partitioning and sorting data by specific keys into fixed numbers of files (buckets). This can avoid shuffles during future joins or aggregations on the bucketing key, as co-located buckets on different nodes can be joined directly.
Caching/Persisting: Persisting intermediate results that are reused across multiple stages in memory (or disk) prevents redundant computations and data re-reading. 
Salting