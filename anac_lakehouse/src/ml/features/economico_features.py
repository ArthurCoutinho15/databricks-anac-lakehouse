import logging
import sys

from databricks.feature_engineering import FeatureEngineeringClient
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

FEATURE_TABLE_COMMENT = (
    "Cotação diária do dólar (venda, série BCB SGS 1 -- 'dolar_venda'). Lookup "
    "ponto-no-tempo via timestamp_lookup_key=data no create_training_set: pega a "
    "cotação mais recente anterior ou igual à partida_prevista do voo, o que resolve, na "
    "hora da feature, o forward-fill nos dias sem pregão (fins de semana/feriados) que "
    "tinha ficado pendente na Silver/Gold."
)


def build_cambio_dolar(spark: SparkSession, catalog: str):
    features = (
        spark.table(f"{catalog}.gold.fato_indicador_economico_dia")
        .where("serie_nome = 'dolar_venda'")
        .select("data", "valor")
        .withColumnRenamed("valor", "cambio_dolar_venda")
    )

    fe = FeatureEngineeringClient()
    table_name = f"{catalog}.ml.cambio_dolar_venda"

    if spark.catalog.tableExists(table_name):
        fe.write_table(name=table_name, df=features, mode="overwrite")
    else:
        fe.create_table(
            name=table_name,
            primary_keys=["data"],
            timestamp_keys=["data"],
            df=features,
            description=FEATURE_TABLE_COMMENT,
        )


def main():
    # Databricks chama main() sem argumentos quando roda via python_wheel_task;
    # os parâmetros do job chegam por sys.argv aqui dentro.
    catalog = sys.argv[1]
    spark = SparkSession.builder.getOrCreate()

    build_cambio_dolar(spark, catalog)


if __name__ == "__main__":
    main()
