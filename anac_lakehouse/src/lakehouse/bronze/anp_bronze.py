import logging
import sys

from anac_lakehouse.pipelines.landing_to_bronze import LandingToBronze
from anac_lakehouse.pipelines.models.l2b import LandingToBronzeConfig
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def bronze_anp(spark: SparkSession, catalog: str):
    l2b = LandingToBronze(
        spark,
        config=LandingToBronzeConfig(
            source_path=f"/Volumes/{catalog}/landing/landing/anp_qav",
            checkpoint_path=f"/Volumes/{catalog}/system/checkpoints/anp_qav",
            target_table=f"{catalog}.bronze.anp_qav",
            schema_evolution_mode="addNewColumns",
            reader_options={
                "header": "true",
                "sep": ";",
                "encoding": "UTF-8",
            },
        ),
    )

    l2b.run()


def main():
    # Databricks chama main() sem argumentos quando roda via python_wheel_task;
    # os parâmetros do job chegam por sys.argv aqui dentro.
    catalog = sys.argv[1]
    spark = SparkSession.builder.getOrCreate()

    bronze_anp(spark, catalog)


if __name__ == "__main__":
    main()
