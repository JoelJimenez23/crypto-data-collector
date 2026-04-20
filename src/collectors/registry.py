"""Registro de tipos de colectores.

Este es el ÚNICO lugar donde hay que registrar una clase de colector.
Para añadir una nueva fuente (p.ej. oro vía Oanda):

    from .oanda_collector import OandaCollector

    COLLECTORS = {
        "binance": BinanceCollector,
        "oanda": OandaCollector,      # <- nueva línea
    }
"""
from __future__ import annotations

from typing import Any

from ..storage.base import BaseStorage
from .base import BaseCollector
from .binance_collector import BinanceCollector

# Mapa: nombre del `type` en config.yaml  ->  clase del colector.
COLLECTORS: dict[str, type[BaseCollector]] = {
    "binance": BinanceCollector,
}


def create_collector(
    source_config: dict[str, Any],
    storage: BaseStorage,
) -> BaseCollector:
    """Instancia el colector correspondiente según la configuración."""
    type_name = source_config["type"]

    if type_name not in COLLECTORS:
        available = ", ".join(sorted(COLLECTORS)) or "(ninguno)"
        raise ValueError(
            f"Tipo de colector desconocido: '{type_name}'. "
            f"Disponibles: {available}."
        )

    cls = COLLECTORS[type_name]
    return cls(
        name=source_config["name"],
        params=source_config.get("params", {}),
        storage=storage,
    )
