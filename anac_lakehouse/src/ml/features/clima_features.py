import logging
import sys

from anac_lakehouse.ml.features._common import create_or_replace_feature_table
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

FEATURE_TABLE_COMMENT = (
    "Histórico de clima observado por aeroporto x hora (Open-Meteo). Usada em dois papéis no "
    "training set -- clima_origem (timestamp_lookup_key=partida_prevista) e clima_destino "
    "(timestamp_lookup_key=chegada_prevista) -- o ponto-no-tempo ('registro anterior ou igual "
    "ao horário do voo') é resolvido pelo próprio FeatureLookup no create_training_set, não por "
    "uma agregação pré-calculada aqui. 'Clima previsto' é uma aproximação documentada: só temos "
    "o histórico observado do Open-Meteo, não uma fonte real de previsão."
)


def build_clima_aeroporto(spark: SparkSession, catalog: str):
    features = spark.table(f"{catalog}.gold.fato_clima_aeroporto_hora").select(
        "icao",
        "data_hora",
        "temperatura_c",
        "precipitacao_mm",
        "vento_kmh",
        "cobertura_nuvens_pct",
    )

    create_or_replace_feature_table(
        spark,
        table_name=f"{catalog}.ml.clima_aeroporto_hora",
        df=features,
        primary_keys=["icao", "data_hora"],
        timestamp_keys=["data_hora"],
        description=FEATURE_TABLE_COMMENT,
    )


def main():
    # Databricks chama main() sem argumentos quando roda via python_wheel_task;
    # os parâmetros do job chegam por sys.argv aqui dentro.
    catalog = sys.argv[1]
    spark = SparkSession.builder.getOrCreate()

    build_clima_aeroporto(spark, catalog)


if __name__ == "__main__":
    main()
