import logging
import random
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from faker import Faker

logger = logging.getLogger(__name__)

fake = Faker("pt_BR")

# ICAO reais das companhias que já aparecem na VRA (AZU=Azul, GLO=Gol, TAM=LATAM Brasil,
# ACN=Azul Conecta) -- assim a frota sintética junta de verdade com fato_voo na Gold.
COMPANHIAS_ICAO = ["AZU", "GLO", "TAM", "ACN"]

# (modelo, fabricante, assentos) -- pool pequeno e realista, não exaustivo.
AIRCRAFT_MODELS = [
    ("A320", "Airbus", 180),
    ("A321", "Airbus", 220),
    ("A319", "Airbus", 140),
    ("B737-800", "Boeing", 189),
    ("E195", "Embraer", 118),
    ("E175", "Embraer", 88),
    ("ATR72-600", "ATR", 70),
]

_MATRICULA_PREFIXES = ["PP", "PR", "PT", "PS"]

# Probabilidades do gerador -- ver DESAFIO.md ("regras do gerador").
_DUPLICATE_RATE = 0.02
_OUT_OF_ORDER_RATE = 0.02
_RETIREMENT_RATE = 0.10
_MAX_COMPANY_CHANGES = 3


@dataclass
class _AircraftLifecycle:
    aircraft_id: str
    matricula: str
    modelo: str
    fabricante: str
    assentos: int
    ano_fabricacao: int


class FrotaGenerator:
    """Gerador sintético do cadastro de frota, simulando um feed de CDC.

    Cada aeronave nasce com um INSERT, pode trocar de companhia algumas vezes (UPDATE,
    base do histórico SCD2 que a Silver vai materializar com APPLY CHANGES) e, com
    chance pequena, é aposentada (DELETE). `sequence_num` é a fonte de verdade da ordem
    real dos eventos por aeronave -- é o que sobrevive à corrupção proposital de
    duplicatas e eventos fora de ordem, imitando um feed de CDC de verdade.
    """

    def __init__(self, seed: int | None = None):
        if seed is not None:
            random.seed(seed)
            Faker.seed(seed)

    @staticmethod
    def _random_matricula() -> str:
        prefix = random.choice(_MATRICULA_PREFIXES)
        suffix = fake.lexify(text="???", letters="ABCDEFGHIJKLMNOPQRSTUVWXYZ")
        return f"{prefix}{suffix}"

    @staticmethod
    def _random_timestamp_between(start: date, end: date) -> datetime:
        delta_days = (end - start).days
        offset = timedelta(days=random.randint(0, max(delta_days, 0)), seconds=random.randint(0, 86399))
        return datetime.combine(start, datetime.min.time(), tzinfo=UTC) + offset

    def _new_aircraft(self, start_date: date) -> tuple[_AircraftLifecycle, list[dict]]:
        modelo, fabricante, assentos = random.choice(AIRCRAFT_MODELS)
        aircraft = _AircraftLifecycle(
            aircraft_id=str(uuid.uuid4()),
            matricula=self._random_matricula(),
            modelo=modelo,
            fabricante=fabricante,
            assentos=assentos,
            ano_fabricacao=random.randint(1995, start_date.year),
        )
        return aircraft, []

    def _event(
        self, aircraft: _AircraftLifecycle, companhia_icao: str, operation: str, sequence_num: int, event_ts: datetime
    ) -> dict:
        return {
            "aircraft_id": aircraft.aircraft_id,
            "matricula": aircraft.matricula,
            "modelo": aircraft.modelo,
            "fabricante": aircraft.fabricante,
            "assentos": aircraft.assentos,
            "companhia_icao": companhia_icao,
            "ano_fabricacao": aircraft.ano_fabricacao,
            "operation": operation,
            "sequence_num": sequence_num,
            "event_ts": event_ts.isoformat(),
        }

    def _lifecycle_events(self, start_date: date, end_date: date) -> list[dict]:
        """Gera a sequência de eventos (em ordem lógica correta) de uma aeronave."""
        aircraft, events = self._new_aircraft(start_date)
        sequence_num = 1
        event_ts = self._random_timestamp_between(start_date, end_date)
        companhia_icao = random.choice(COMPANHIAS_ICAO)

        events.append(self._event(aircraft, companhia_icao, "INSERT", sequence_num, event_ts))

        num_changes = random.randint(0, _MAX_COMPANY_CHANGES)
        for _ in range(num_changes):
            sequence_num += 1
            event_ts = event_ts + timedelta(days=random.randint(30, 400))
            if event_ts.date() > end_date:
                break
            companhia_icao = random.choice([c for c in COMPANHIAS_ICAO if c != companhia_icao])
            events.append(self._event(aircraft, companhia_icao, "UPDATE", sequence_num, event_ts))

        if random.random() < _RETIREMENT_RATE:
            sequence_num += 1
            event_ts = event_ts + timedelta(days=random.randint(30, 400))
            if event_ts.date() <= end_date:
                events.append(self._event(aircraft, companhia_icao, "DELETE", sequence_num, event_ts))

        return self._apply_out_of_order(events)

    @staticmethod
    def _apply_out_of_order(events: list[dict]) -> list[dict]:
        """Troca o event_ts entre dois eventos adjacentes (por sequence_num) da mesma
        aeronave, invertendo a ordem cronológica de verdade. sequence_num continua
        correto -- é a fonte confiável de ordem; só o event_ts "mente" nesse par.

        Um deslocamento pequeno e fixo não garantiria a inversão (o intervalo mínimo
        entre eventos de uma aeronave já é de 30 dias), por isso o swap direto.
        """
        if len(events) < 2 or random.random() >= _OUT_OF_ORDER_RATE:
            return events
        events = [dict(e) for e in events]
        i = random.randint(0, len(events) - 2)
        events[i]["event_ts"], events[i + 1]["event_ts"] = events[i + 1]["event_ts"], events[i]["event_ts"]
        return events

    @staticmethod
    def _apply_duplicates(events: list[dict]) -> list[dict]:
        """Duplica ~2% dos eventos (cópia idêntica, mesmo sequence_num/event_ts)."""
        duplicates = [dict(e) for e in events if random.random() < _DUPLICATE_RATE]
        combined = events + duplicates
        random.shuffle(combined)
        return combined

    def generate_batch(self, n_aircraft: int, start_date: date, end_date: date) -> list[dict]:
        """Gera o histórico completo de n_aircraft aeronaves, já com duplicata e
        fora-de-ordem injetados -- pronto pra gravar como landing."""
        all_events: list[dict] = []
        for _ in range(n_aircraft):
            all_events.extend(self._lifecycle_events(start_date, end_date))

        all_events = self._apply_duplicates(all_events)

        logger.info("Gerados %d eventos de frota para %d aeronaves", len(all_events), n_aircraft)
        return all_events
