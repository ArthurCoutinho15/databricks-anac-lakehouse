import logging
import sys

from databricks.feature_engineering import FeatureEngineeringClient
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

FEATURE_TABLE_COMMENT = (
    "Preço médio do QAV por município e ano (anuário ANP). Chave = (ano, sk_municipio) -- "
    "não é lookup por timestamp: no training set, o ano usado no join é "
    "year(partida_prevista) - 1, porque o anuário da ANP só é publicado depois que o ano "
    "fecha -- usar o preço do mesmo ano do voo seria vazamento sutil/otimista."
)


def build_preco_qav(spark: SparkSession, catalog: str):
    features = spark.table(f"{catalog}.gold.fato_qav_municipio_ano").select(
        "ano", "sk_municipio", "preco_medio_qav_brl_l"
    )

    fe = FeatureEngineeringClient()
    table_name = f"{catalog}.ml.preco_qav_municipio_ano"

    if spark.catalog.tableExists(table_name):
        fe.write_table(name=table_name, df=features, mode="overwrite")
    else:
        fe.create_table(
            name=table_name,
            primary_keys=["ano", "sk_municipio"],
            df=features,
            description=FEATURE_TABLE_COMMENT,
        )


def main():
    # Databricks chama main() sem argumentos quando roda via python_wheel_task;
    # os parâmetros do job chegam por sys.argv aqui dentro.
    catalog = sys.argv[1]
    spark = SparkSession.builder.getOrCreate()

    build_preco_qav(spark, catalog)


if __name__ == "__main__":
    main()
