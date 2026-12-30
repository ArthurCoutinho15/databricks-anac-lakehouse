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
    df.cache()

    total = df.count()
    positivos = df.where(F.col(LABEL_COLUMN) == 1).count()
    logger.info("Training set: %d linhas, %.4f%% positivos (%s=1)", total, 100 * positivos / total, LABEL_COLUMN)

    nulos = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns if c != LABEL_COLUMN]).first()
    for coluna in df.columns:
        if coluna == LABEL_COLUMN:
            continue
        qtd_nulos = nulos[coluna]
        if qtd_nulos:
            logger.info("Coluna %s: %d nulos (%.4f%%)", coluna, qtd_nulos, 100 * qtd_nulos / total)

    df.unpersist()


def main():
    # Databricks chama main() sem argumentos quando roda via python_wheel_task;
    # os parâmetros do job chegam por sys.argv aqui dentro.
    catalog = sys.argv[1]
    spark = SparkSession.builder.getOrCreate()

    validate(spark, catalog)


if __name__ == "__main__":
    main()
