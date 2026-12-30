import logging
import sys

from anac_lakehouse.ml.features._common import create_or_replace_feature_table
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

FEATURE_TABLE_COMMENT = (
    "Modelo/fabricante da aeronave por sk_aeronave (gold.dim_aeronave). O join "
    "voo->aeronave já é ponto-no-tempo por construção no fato_voo (SCD2 via "
    "apply_changes), então aqui é só um lookup por chave (sem timestamp_lookup_key). "
    "Herda a limitação sintética do fato_voo (ver docs/bus_matrix.md, decisão 1): a "
    "associação voo->aeronave é inventada, então o valor preditivo real dessa feature é "
    "artificial -- mantida só pra cumprir o requisito e exercitar o pipeline."
)


def build_aeronave(spark: SparkSession, catalog: str):
    features = spark.table(f"{catalog}.gold.dim_aeronave").select("sk_aeronave", "modelo", "fabricante")

    create_or_replace_feature_table(
        spark,
        table_name=f"{catalog}.ml.aeronave_modelo_fabricante",
        df=features,
        primary_keys=["sk_aeronave"],
        description=FEATURE_TABLE_COMMENT,
    )


def main():
    # Databricks chama main() sem argumentos quando roda via python_wheel_task;
    # os parâmetros do job chegam por sys.argv aqui dentro.
    catalog = sys.argv[1]
    spark = SparkSession.builder.getOrCreate()

    build_aeronave(spark, catalog)


if __name__ == "__main__":
    main()
