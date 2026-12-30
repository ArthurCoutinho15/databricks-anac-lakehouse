import logging
import sys

from anac_lakehouse.ml.training.build_training_set import LABEL_COLUMN, build_training_set
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger(__name__)


def validate(spark: SparkSession, catalog: str):
    """Smoke test do training set: sem persistir nada, só loga saúde dos dados.

    Mesma lógica de "testar cada feature table isoladamente antes de montar o training
    set" (docs/ml_plan.md) aplicada ao training set inteiro, antes de treinar qualquer
    modelo em cima dele.
    """
    df = build_training_set(spark, catalog).load_df()
    colunas_features = [c for c in df.columns if c != LABEL_COLUMN]

    # cache()/persist() não rodam em serverless (PERSIST TABLE not supported) -- junta
    # tudo numa única passada de agregação em vez de contar o df várias vezes.
    agregados = df.select(
        F.count("*").alias("total"),
        F.sum(F.col(LABEL_COLUMN)).alias("positivos"),
        *[F.sum(F.col(c).isNull().cast("int")).alias(f"nulos__{c}") for c in colunas_features],
    ).first()

    total = agregados["total"]
    positivos = agregados["positivos"]
    logger.info("Training set: %d linhas, %.4f%% positivos (%s=1)", total, 100 * positivos / total, LABEL_COLUMN)

    for coluna in colunas_features:
        qtd_nulos = agregados[f"nulos__{coluna}"]
        if qtd_nulos:
            logger.info("Coluna %s: %d nulos (%.4f%%)", coluna, qtd_nulos, 100 * qtd_nulos / total)


def main():
    # Databricks chama main() sem argumentos quando roda via python_wheel_task;
    # os parâmetros do job chegam por sys.argv aqui dentro.
    catalog = sys.argv[1]
    spark = SparkSession.builder.getOrCreate()

    validate(spark, catalog)


if __name__ == "__main__":
    main()
