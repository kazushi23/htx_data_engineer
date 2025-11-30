a) The code must be style checked by Flake8 python linter e.g.
https://github.com/PyCQA/flake8. (5 marks)

<!-- pip install flake8 -->

./run.sh \
  --dataset_A data/dataset_A.parquet \
  --dataset_B data/dataset_B.parquet \
  --output data/output \
  --top_x 10
