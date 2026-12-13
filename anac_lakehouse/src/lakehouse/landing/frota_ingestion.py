import json
import logging
import sys
from datetime import UTC, date, datetime
from pathlib import Path

from anac_lakehouse.clients.frota_generator import FrotaGenerator

LANDING_SCHEMA = "landing"
LANDING_VOLUME = "landing"

_DEFAULT_N_AIRCRAFT = 200
_DEFAULT_START_DATE = date(2023, 1, 1)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger(__name__)


def frota_ingestion(catalog: str, n_aircraft: int) -> None:
    dest_dir = Path(f"/Volumes/{catalog}/{LANDING_SCHEMA}/{LANDING_VOLUME}/frota")
    generator = FrotaGenerator()
    end_date = datetime.now(tz=UTC).date()

    events = generator.generate_batch(n_aircraft, _DEFAULT_START_DATE, end_date)

    # Cada execução é um "lote" novo -- nome com timestamp pra não sobrescrever o
    # anterior e o Auto Loader enxergar como arquivo novo, igual fizemos com as fontes
    # de snapshot diário (OurAirports).
    run_ts = datetime.now(tz=UTC).strftime("%Y%m%dT%H%M%S")
    partition_dir = dest_dir / f"lote={run_ts}"
    partition_dir.mkdir(parents=True, exist_ok=True)
    dest_path = partition_dir / "frota.jsonl"

    # JSON Lines, mesmo formato das outras fontes geradas via API (Open-Meteo/BCB).
    dest_path.write_text("\n".join(json.dumps(event) for event in events))
    logger.info("Gravado: %s (%d eventos)", dest_path, len(events))


def main():
    # Databricks chama main() sem argumentos quando roda via python_wheel_task;
    # os parâmetros do job chegam por sys.argv aqui dentro.
    catalog = sys.argv[1]
    n_aircraft = int(sys.argv[2]) if len(sys.argv) > 2 else _DEFAULT_N_AIRCRAFT

    frota_ingestion(catalog, n_aircraft)


if __name__ == "__main__":
    main()
