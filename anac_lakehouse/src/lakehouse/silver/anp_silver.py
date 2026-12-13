"""Silver do ANP: preço médio do QAV ao consumidor, por município e ano.

Pendência consciente (igual a BCB): essa tabela é anual e por município (só 11 capitais
cobertas) -- "descer" pra granularidade diária de voo é trabalho de Gold, não de Silver,
e o DESAFIO pede pra não inventar dado nesse processo (ex.: repetir o valor do ano pra
todos os dias dele, documentando a escolha).

`spark` é injetado pelo runtime do Lakeflow Declarative Pipelines, não precisa importar.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog", "anac")
BRONZE_TABLE = f"{CATALOG}.bronze.anp_qav"

_COLUMN_RENAMES = {
    "muinicípios_selecionados": "municipio",
    "preço_médio_do_querosene_de_aviação_ao_consumidor": "preco_medio_qav_brl_l",
}

_BUSINESS_KEY = ["municipio", "ano"]

_VALID_QAV_CONDITION = "municipio IS NOT NULL AND ano IS NOT NULL"


def _read_and_standardize() -> DataFrame:
    df = spark.readStream.table(BRONZE_TABLE)

    df = df.withColumnsRenamed(_COLUMN_RENAMES)

    df = (
        df.withColumn("ano", F.col("ano").cast("int"))
        # "1,736" -> "1.736": a ANP publica com vírgula decimal, não ponto.
        .withColumn("preco_medio_qav_brl_l", F.regexp_replace(F.col("preco_medio_qav_brl_l"), ",", ".").cast("double"))
    )

    df = df.drop("_metadata", "_row_hash")

    # withWatermark exige TIMESTAMP; a granularidade aqui é só o ano, então watermarka
    # numa coluna auxiliar (1º de janeiro do ano) e descarta ela depois.
    df = df.withColumn("_ano_ts", F.to_timestamp(F.make_date(F.col("ano"), F.lit(1), F.lit(1))))
    df = df.withWatermark("_ano_ts", "3 years").dropDuplicatesWithinWatermark(_BUSINESS_KEY)
    df = df.drop("_ano_ts")

    return df


@dp.table(
    name="anp_qav",
    comment=(
        "Preço médio do QAV ao consumidor, por município e ano (ANP). Granularidade anual/"
        "município -- ver pendência de alinhamento com voo diário no topo do arquivo."
    ),
)
# drop: sem municipio ou ano a linha não identifica nem junta com nada.
@dp.expect_or_drop("tem_municipio", "municipio IS NOT NULL")
@dp.expect_or_drop("tem_ano", "ano IS NOT NULL")
def silver_anp_qav():
    return _read_and_standardize()


@dp.table(
    name="anp_qav_quarantine",
    comment="Registros do ANP sem municipio ou ano -- quarentena em vez de descarte.",
)
def silver_anp_qav_quarantine():
    return _read_and_standardize().filter(f"NOT ({_VALID_QAV_CONDITION})")
