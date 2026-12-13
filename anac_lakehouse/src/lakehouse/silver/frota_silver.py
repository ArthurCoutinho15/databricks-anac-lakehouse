"""Silver da frota: SCD2 de verdade via AUTO CDC (apply_changes) sobre o feed sintético.

Ao contrário das outras Silvers do projeto, aqui não tem _read_and_standardize +
expect_or_drop manual: apply_changes já resolve duplicata (mesma chave + mesmo
sequence_by é idempotente) e fora-de-ordem (aplica os eventos na ordem de sequence_by,
não na ordem de chegada) nativamente -- é literalmente o que esse recurso existe pra
fazer. sequence_num é o sequence_by, não event_ts, porque é a fonte de verdade da
ordem real que o gerador garante (ver src/clients/frota_generator.py); event_ts é
propositalmente corrompido em ~2% dos eventos pra simular clock skew.

`spark` é injetado pelo runtime do Lakeflow Declarative Pipelines, não precisa importar.
"""

import pyspark.pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog", "anac")
BRONZE_TABLE = f"{CATALOG}.bronze.frota"

_VALID_EVENT_CONDITION = "aircraft_id IS NOT NULL AND sequence_num IS NOT NULL"


def _read_bronze() -> DataFrame:
    return spark.readStream.table(BRONZE_TABLE).drop("_metadata", "_row_hash")


@dp.view(name="frota_cdc_source")
def frota_cdc_source():
    df = _read_bronze().filter(_VALID_EVENT_CONDITION)
    return (
        df.withColumnRenamed("aircraft_id", "id_aeronave")
        .withColumn("event_ts", F.to_timestamp(F.col("event_ts")))
        .withColumn("sequence_num", F.col("sequence_num").cast("long"))
        .withColumn("assentos", F.col("assentos").cast("int"))
        .withColumn("ano_fabricacao", F.col("ano_fabricacao").cast("int"))
    )


dp.create_streaming_table(
    name="aeronave",
    comment="Cadastro de aeronaves com histórico SCD2 (via AUTO CDC), ponto-no-tempo por id_aeronave.",
    expect_all_or_drop={
        "tem_id_aeronave": "id_aeronave IS NOT NULL",
        "tem_sequence_num": "sequence_num IS NOT NULL",
    },
)

dp.apply_changes(
    target="aeronave",
    source="frota_cdc_source",
    keys=["id_aeronave"],
    sequence_by="sequence_num",
    apply_as_deletes="operation = 'DELETE'",
    except_column_list=["operation"],
    stored_as_scd_type=2,
)


@dp.table(
    name="aeronave_quarantine",
    comment="Eventos de frota sem id_aeronave ou sequence_num -- quarentena em vez de descarte.",
)
def silver_aeronave_quarantine():
    return _read_bronze().filter(f"NOT ({_VALID_EVENT_CONDITION})")
