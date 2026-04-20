"""Interfaz abstracta de almacenamiento."""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any


class BaseStorage(ABC):
    """Contrato mínimo de un backend de almacenamiento."""

    @abstractmethod
    async def start(self) -> None:
        """Inicializa recursos (tareas de fondo, conexiones, etc.)."""

    @abstractmethod
    async def stop(self) -> None:
        """Libera recursos de forma ordenada y asegura flush a disco."""

    @abstractmethod
    async def write(self, source_name: str, record: dict[str, Any]) -> None:
        """Encola un registro para persistirlo."""
