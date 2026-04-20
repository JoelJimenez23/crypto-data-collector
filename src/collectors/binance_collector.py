"""Colector de datos vía WebSocket de Binance Spot.

Streams soportados:
  * trade        : cada trade (tick-level) con timestamp en ms (recomendado)
  * bookTicker   : mejor bid/ask (muy alta frecuencia)
  * ticker       : estadísticas rolling 24h (1 update/segundo)
  * kline_<int>  : velas, p.ej. kline_1s, kline_1m, kline_5m ...

Documentación de Binance:
https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md
"""
from __future__ import annotations

import json
import time
from typing import Any

import websockets

from .base import BaseCollector


class BinanceCollector(BaseCollector):
    """Colector para el endpoint público de Binance Spot."""

    BASE_URL: str = "wss://stream.binance.com:9443/ws"

    # --- Ciclo principal --------------------------------------------

    async def _connect_and_consume(self) -> None:
        symbol = self._require("symbol").lower()
        stream = self.params.get("stream", "trade")
        url = f"{self.BASE_URL}/{symbol}@{stream}"

        self.logger.info("Conectando a %s", url)

        async with websockets.connect(
            url,
            ping_interval=20,
            ping_timeout=10,
            close_timeout=5,
            max_queue=1024,
        ) as ws:
            self.logger.info("Conectado: %s (%s)", self.name, stream)

            async for raw_message in ws:
                record = self._parse(raw_message, stream)
                if record is not None:
                    await self.storage.write(self.name, record)

    # --- Helpers ----------------------------------------------------

    def _require(self, key: str) -> str:
        value = self.params.get(key)
        if not value:
            raise ValueError(f"'{self.name}' requiere el parámetro '{key}'.")
        return str(value)

    def _parse(self, raw: str | bytes, stream: str) -> dict[str, Any] | None:
        """Convierte un mensaje crudo en un registro normalizado.

        Todos los registros incluyen la clave `timestamp_ms` (int, UTC).
        """
        try:
            data = json.loads(raw)
        except (TypeError, ValueError):
            self.logger.warning("Mensaje no-JSON descartado.")
            return None

        # --- trade ---------------------------------------------------
        if stream == "trade":
            return {
                "timestamp_ms": int(data["T"]),      # trade time
                "event_time_ms": int(data["E"]),     # event time
                "symbol": data["s"],
                "price": data["p"],
                "quantity": data["q"],
                "trade_id": data["t"],
                "is_buyer_maker": data["m"],
            }

        # --- bookTicker (no trae timestamp en el payload) -----------
        if stream == "bookTicker":
            return {
                "timestamp_ms": int(time.time() * 1000),  # tiempo de recepción
                "symbol": data["s"],
                "update_id": data["u"],
                "bid_price": data["b"],
                "bid_qty": data["B"],
                "ask_price": data["a"],
                "ask_qty": data["A"],
            }

        # --- ticker 24h ---------------------------------------------
        if stream == "ticker":
            return {
                "timestamp_ms": int(data["E"]),
                "symbol": data["s"],
                "last_price": data["c"],
                "open": data["o"],
                "high": data["h"],
                "low": data["l"],
                "volume": data["v"],
                "quote_volume": data["q"],
                "num_trades": data["n"],
            }

        # --- klines (kline_1m, kline_1s, etc.) ----------------------
        if stream.startswith("kline"):
            k = data["k"]
            return {
                "timestamp_ms": int(data["E"]),
                "symbol": data["s"],
                "interval": k["i"],
                "open_time_ms": int(k["t"]),
                "close_time_ms": int(k["T"]),
                "open": k["o"],
                "high": k["h"],
                "low": k["l"],
                "close": k["c"],
                "volume": k["v"],
                "num_trades": k["n"],
                "is_closed": k["x"],
            }

        self.logger.warning("Stream desconocido: %s", stream)
        return None
