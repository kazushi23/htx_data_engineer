# src/main.py
import yaml
import argparse
from spark_context import get_spark_session
from rdd_processing import (
    load_parquet_rdd,
    compute_item_ranking
)


def load_config():
    with open("config/settings.yaml") as f:
        return yaml.safe_load(f)


def parse_args():
    parser = argparse.ArgumentParser(description="PySpark Item Ranking Job")

    parser\
        .add_argument("--dataset_A", type=str,
                      help="Path to Parquet dataset A"
                      )
    parser\
        .add_argument("--dataset_B", type=str,
                      help="Path to Parquet dataset B"
                      )
    parser\
        .add_argument("--output", type=str,
                      help="Output directory for ranked items"
                      )
    parser\
        .add_argument("--top_x", type=int,
                      help="Top X items to return"
                      )

    return parser.parse_args()


def main():
    cfg = load_config()
    args = parse_args()

    # Merge CLI overrides into config
    dataset_A_path = args.dataset_A or cfg["paths"]["dataset_A"]
    # dataset_B_path = args.dataset_B or cfg["paths"]["dataset_B"]
    output_path = args.output or cfg["paths"]["output"]
    top_x = args.top_x or cfg["job"]["top_x"]

    spark = get_spark_session("config/config.json")

    rdd_A = load_parquet_rdd(spark, dataset_A_path)
    # rdd_B = load_parquet_rdd(spark, dataset_B_path)

    rdd_ranked = compute_item_ranking(rdd_A, top_x=top_x)
    for item in rdd_ranked.collect():
        print(item)

    df_cols = ["geographical_location_oid", "item_rank", "item_name"]
    df_out = rdd_ranked.toDF(df_cols)

    df_out.write.mode("overwrite").parquet(output_path)

    spark.stop()


if __name__ == "__main__":
    main()
