import logging
import sys

import holidays
from databricks.feature_engineering import FeatureEngineeringClient
from pyspark.sql import Row, SparkSession
from pyspark.sql.types import BooleanType, DateType, StructField, StructType

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

FEATURE_TABLE_COMMENT = (
    "feriado (biblioteca holidays, Brasil, offline) e alta_temporada (heurística: "
    "dezembro/janeiro e julho -- férias escolares/fim de ano, não uma fonte oficial de "
    "calendário turístico) por data. dia_semana/mes/hora_partida NÃO entram aqui -- são "
    "derivados direto de gold.dim_data/dim_hora/partida_prevista na hora de montar o "
    "training set, sem precisar de lookup, pois são puramente derivados da própria data "
    "do voo (sem fonte externa, sem risco de vazamento)."
)

_ALTA_TEMPORADA_MESES = {1, 7, 12}

_SCHEMA = StructType(
    [
        StructField("data", DateType(), nullable=False),
        StructField("feriado", BooleanType(), nullable=False),
        StructField("alta_temporada", BooleanType(), nullable=False),
    ]
)


def build_calendario(spark: SparkSession, catalog: str):
    datas = [row.data for row in spark.table(f"{catalog}.gold.dim_data").select("data").distinct().collect()]
    feriados_br = holidays.Brazil(years={d.year for d in datas})

    rows = [Row(data=d, feriado=d in feriados_br, alta_temporada=d.month in _ALTA_TEMPORADA_MESES) for d in datas]
    features = spark.createDataFrame(rows, schema=_SCHEMA)

    fe = FeatureEngineeringClient()
    table_name = f"{catalog}.ml.calendario_feriado"

    if spark.catalog.tableExists(table_name):
        fe.write_table(name=table_name, df=features, mode="overwrite")
    else:
        fe.create_table(
            name=table_name,
            primary_keys=["data"],
            df=features,
            description=FEATURE_TABLE_COMMENT,
        )


def main():
    # Databricks chama main() sem argumentos quando roda via python_wheel_task;
    # os parâmetros do job chegam por sys.argv aqui dentro.
    catalog = sys.argv[1]
    spark = SparkSession.builder.getOrCreate()

    build_calendario(spark, catalog)


if __name__ == "__main__":
    main()
