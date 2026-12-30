from databricks.feature_engineering import FeatureEngineeringClient, FeatureLookup
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

LABEL_COLUMN = "atrasou_15min"

_CLIMA_FEATURE_NAMES = ["temperatura_c", "precipitacao_mm", "vento_kmh", "cobertura_nuvens_pct"]

# Colunas que só existem na spine pra servir de chave de lookup (FeatureLookup) ou de
# filtro -- não são features nem o alvo, então saem do training set final.
_LOOKUP_KEY_COLUMNS = [
    "icao_aerodromo_origem",
    "icao_aerodromo_destino",
    "sk_aeronave",
    "data_partida",
    "ano_qav",
    "serie_nome",
    "sk_municipio_origem",
    "chegada_prevista",
]


def _resolver_municipio_origem(spark: SparkSession, catalog: str, fato_voo: DataFrame) -> DataFrame:
    dim_aeroporto = spark.table(f"{catalog}.gold.dim_aeroporto").select("sk_aeroporto", "municipio")
    dim_municipio = spark.table(f"{catalog}.gold.dim_municipio")

    return (
        fato_voo.select("chave_voo", "sk_aeroporto_origem")
        .join(dim_aeroporto, fato_voo["sk_aeroporto_origem"] == dim_aeroporto["sk_aeroporto"], "left")
        .join(dim_municipio, "municipio", "left")
        .select(
            "chave_voo",
            F.coalesce(dim_municipio["sk_municipio"], F.lit("-1")).alias("sk_municipio_origem"),
        )
    )


def _build_spine(spark: SparkSession, catalog: str) -> DataFrame:
    """Voos válidos pro alvo + todas as chaves de lookup, nenhuma feature calculada aqui.

    hora_partida/dia_semana/mes entram direto (sem feature table) -- são puramente
    derivados de partida_prevista, sem risco de vazamento. feriado/alta_temporada, por
    outro lado, vêm de ml.calendario_feriado via FeatureLookup (dependem de uma fonte
    externa -- a biblioteca holidays).
    """
    fato_voo = spark.table(f"{catalog}.gold.fato_voo")
    municipio_origem = _resolver_municipio_origem(spark, catalog, fato_voo)

    return (
        fato_voo.where("cancelado = false and atraso_partida_min is not null")
        .withColumn(LABEL_COLUMN, (F.col("atraso_partida_min") > 15).cast("int"))
        .withColumn("data_partida", F.to_date("partida_prevista"))
        .withColumn("hora_partida", F.hour("partida_prevista"))
        .withColumn("dia_semana", F.dayofweek("partida_prevista"))
        .withColumn("mes", F.month("partida_prevista"))
        .withColumn("ano_qav", F.year("partida_prevista") - 1)
        .withColumn("serie_nome", F.lit("dolar_venda"))
        .join(municipio_origem, "chave_voo", "left")
        .select(
            "chave_voo",
            "partida_prevista",
            "chegada_prevista",
            "icao_aerodromo_origem",
            "icao_aerodromo_destino",
            "sk_aeronave",
            "data_partida",
            "hora_partida",
            "dia_semana",
            "mes",
            "ano_qav",
            "serie_nome",
            "sk_municipio_origem",
            LABEL_COLUMN,
        )
    )


def _feature_lookups(catalog: str) -> list[FeatureLookup]:
    return [
        FeatureLookup(
            table_name=f"{catalog}.ml.taxa_atraso_rota_30d",
            lookup_key=["chave_voo"],
            feature_names=["taxa_atraso_rota_30d"],
        ),
        # clima_origem/clima_destino: mesma feature table em dois papéis (igual
        # dim_aeroporto no fato_voo), cada um com seu próprio timestamp_lookup_key --
        # é o FeatureLookup, não uma agregação pré-calculada, que resolve "registro
        # anterior ou igual ao horário do voo".
        FeatureLookup(
            table_name=f"{catalog}.ml.clima_aeroporto_hora",
            lookup_key=["icao_aerodromo_origem"],
            timestamp_lookup_key="partida_prevista",
            feature_names=_CLIMA_FEATURE_NAMES,
            rename_outputs={name: f"clima_origem_{name}" for name in _CLIMA_FEATURE_NAMES},
        ),
        FeatureLookup(
            table_name=f"{catalog}.ml.clima_aeroporto_hora",
            lookup_key=["icao_aerodromo_destino"],
            timestamp_lookup_key="chegada_prevista",
            feature_names=_CLIMA_FEATURE_NAMES,
            rename_outputs={name: f"clima_destino_{name}" for name in _CLIMA_FEATURE_NAMES},
        ),
        FeatureLookup(
            table_name=f"{catalog}.ml.calendario_feriado",
            lookup_key=["data_partida"],
            feature_names=["feriado", "alta_temporada"],
        ),
        # ano_qav já é year(partida_prevista) - 1 na spine -- o lookup em si é só uma
        # igualdade de chave, não timestamp_lookup_key (ver qav_features.py).
        FeatureLookup(
            table_name=f"{catalog}.ml.cambio_dolar_venda",
            lookup_key=["serie_nome"],
            timestamp_lookup_key="partida_prevista",
            feature_names=["cambio_dolar_venda"],
        ),
        FeatureLookup(
            table_name=f"{catalog}.ml.preco_qav_municipio_ano",
            lookup_key=["ano_qav", "sk_municipio_origem"],
            feature_names=["preco_medio_qav_brl_l"],
        ),
        FeatureLookup(
            table_name=f"{catalog}.ml.aeronave_modelo_fabricante",
            lookup_key=["sk_aeronave"],
            feature_names=["modelo", "fabricante"],
        ),
    ]


def build_training_set(spark: SparkSession, catalog: str):
    """Monta o TrainingSet com ponto-no-tempo garantido pelos FeatureLookups.

    partida_prevista e chave_voo ficam no resultado (load_df()) de propósito: o split
    temporal do próximo passo ordena por partida_prevista, e chave_voo serve pra
    rastrear previsões de volta ao voo no batch scoring.
    """
    spine = _build_spine(spark, catalog)
    fe = FeatureEngineeringClient()

    return fe.create_training_set(
        df=spine,
        feature_lookups=_feature_lookups(catalog),
        label=LABEL_COLUMN,
        exclude_columns=_LOOKUP_KEY_COLUMNS,
    )
