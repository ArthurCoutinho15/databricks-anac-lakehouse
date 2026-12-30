import logging
import sys

from anac_lakehouse.ml.features._common import create_or_replace_feature_table
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

FEATURE_TABLE_COMMENT = (
    "Cotação diária do dólar (venda, série BCB SGS 1 -- 'dolar_venda'). Lookup "
    "ponto-no-tempo via timestamp_lookup_key=data no create_training_set: pega a "
    "cotação mais recente anterior ou igual à partida_prevista do voo, o que resolve, na "
    "hora da feature, o forward-fill nos dias sem pregão (fins de semana/feriados) que "
    "tinha ficado pendente na Silver/Gold. serie_nome entra como chave de entidade (fica "
    "constante 'dolar_venda' após o filtro) porque a API de Feature Engineering exige "
    "pelo menos uma primary key que não seja a timeseries key -- 'data' sozinha não basta."
)


def build_cambio_dolar(spark: SparkSession, catalog: str):
    features = (
        spark.table(f"{catalog}.gold.fato_indicador_economico_dia")
        .where("serie_nome = 'dolar_venda'")
        .select("serie_nome", "data", "valor")
        .withColumnRenamed("valor", "cambio_dolar_venda")
    )

    create_or_replace_feature_table(
        spark,
        table_name=f"{catalog}.ml.cambio_dolar_venda",
        df=features,
        primary_keys=["serie_nome", "data"],
        timestamp_keys=["data"],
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
