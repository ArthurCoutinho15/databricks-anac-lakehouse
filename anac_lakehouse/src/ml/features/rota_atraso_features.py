import logging
import sys

from databricks.feature_engineering import FeatureEngineeringClient
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

FEATURE_TABLE_COMMENT = (
    "Taxa de atraso >15min da rota (origem+destino+companhia) nos 30 dias estritamente "
    "anteriores à partida_prevista do voo, calculada via window function (rangeBetween) "
    "para garantir ponto-no-tempo -- nunca inclui o próprio voo nem voos futuros."
)


def build_taxa_atraso_rota(spark: SparkSession, catalog: str):
    fato_voo = spark.table(f"{catalog}.gold.fato_voo")

    voos_validos = (
        fato_voo.where("cancelado = false and atraso_partida_min is not null")
        .withColumn("atrasou_15min", (F.col("atraso_partida_min") > 15).cast("int"))
        .withColumn("partida_epoch", F.col("partida_prevista").cast("long"))
    )

    janela_30d_anteriores = (
        Window.partitionBy("icao_aerodromo_origem", "icao_aerodromo_destino", "icao_companhia")
        .orderBy("partida_epoch")
        .rangeBetween(-30 * 86400, -1)
    )

    features = voos_validos.select(
        "chave_voo",
        "partida_prevista",
        F.avg("atrasou_15min").over(janela_30d_anteriores).alias("taxa_atraso_rota_30d"),
    )

    fe = FeatureEngineeringClient()
    table_name = f"{catalog}.ml.taxa_atraso_rota_30d"

    if spark.catalog.tableExists(table_name):
        fe.write_table(name=table_name, df=features, mode="overwrite")
    else:
        fe.create_table(
            name=table_name,
            primary_keys=["chave_voo"],
            df=features,
            description=FEATURE_TABLE_COMMENT,
        )


def main():
    # Databricks chama main() sem argumentos quando roda via python_wheel_task;
    # os parâmetros do job chegam por sys.argv aqui dentro.
    catalog = sys.argv[1]
    spark = SparkSession.builder.getOrCreate()

    build_taxa_atraso_rota(spark, catalog)


if __name__ == "__main__":
    main()
