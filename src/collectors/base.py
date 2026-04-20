"""Clase base abstracta para todos los colectores.

Para agregar una nueva fuente de datos (oro, petróleo, forex, etc.):
  1) Crea una nueva clase que herede de BaseCollector.
  2) Implementa el método async `_connect_and_consume()`.
  3) Regístrala en `registry.py`.
"""
from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod
from typing import Any

from ..storage.base import BaseStorage


class BaseCollector(ABC):
    """Colector genérico con loop de reconexión y backoff exponencial."""

    # Backoff (segundos) para la reconexión automática.
    INITIAL_BACKOFF: float = 1.0
    MAX_BACKOFF: float = 60.0
    BACKOFF_FACTOR: float = 2.0

    def __init__(
        self,
        name: str,
        params: dict[str, Any],
        storage: BaseStorage,
        logger: logging.Logger | None = None,
    ) -> None:
        self.name = name
        self.params = params
        self.storage = storage
        self.logger = logger or logging.getLogger(f"collector.{name}")
        self._running: bool = False

    # ---- API pública ------------------------------------------------

    async def run(self) -> None:
        """Bucle principal: conecta, consume, y reconecta si se cae."""
        self._running = True
        backoff = self.INITIAL_BACKOFF

        while self._running:
            try:
                await self._connect_and_consume()
                # Si termina limpio (server cerró la conexión), reintentamos
                # sin penalización.
                backoff = self.INITIAL_BACKOFF
                if self._running:
                    self.logger.warning(
                        "Conexión cerrada limpiamente; reconectando en %.1fs", backoff
                    )
                    await asyncio.sleep(backoff)
            except asyncio.CancelledError:
                self.logger.info("Colector cancelado.")
                raise
            except Exception as exc:  # noqa: BLE001
                self.logger.error(
                    "Error en %s: %s. Reintentando en %.1fs",
                    self.name, exc, backoff,
                    exc_info=self.logger.isEnabledFor(logging.DEBUG),
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * self.BACKOFF_FACTOR, self.MAX_BACKOFF)

    def stop(self) -> None:
        """Señala al colector que deje de reconectar."""
        self._running = False

    # ---- Hook que las subclases deben implementar -------------------

    @abstractmethod
    async def _connect_and_consume(self) -> None:
        """Abre el websocket, lee mensajes y llama a `self.storage.write()`.

        Debe levantar una excepción si ocurre un error (para que el
        bucle de reconexión la maneje), o retornar cuando el socket
        se cierre limpiamente.
        """
        raise NotImplementedError
