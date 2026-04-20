"""Almacenamiento en CSV con cola asíncrona y rotación por fecha.

La cola desacopla la recepción por websocket de la escritura a disco, de
modo que aunque el disco sea lento nunca se pierden mensajes del socket.
"""
from __future__ import annotations

import asyncio
import csv
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, IO

from .base import BaseStorage

_SENTINEL = object()  # Marca para detener el writer loop.


class CSVStorage(BaseStorage):
    """Escribe un archivo CSV por cada `source_name`, con rotación por fecha."""

    def __init__(
        self,
        output_dir: str | Path,
        rotation: str = "daily",
        flush_every: int = 1,
    ) -> None:
        if rotation not in ("daily", "hourly"):
            raise ValueError(f"rotation inválido: {rotation!r}")

        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.rotation = rotation
        self.flush_every = max(1, int(flush_every))

        self._queue: asyncio.Queue = asyncio.Queue(maxsize=10_000)
        # key (source_name) -> dict con el archivo abierto
        self._files: dict[str, dict[str, Any]] = {}
        self._writer_task: asyncio.Task | None = None
        self._logger = logging.getLogger("storage.csv")
        self._pending_since_flush: int = 0

    # ---- API pública -----------------------------------------------

    async def start(self) -> None:
        if self._writer_task is None:
            self._writer_task = asyncio.create_task(
                self._writer_loop(), name="csv-writer"
            )

    async def stop(self) -> None:
        if self._writer_task is None:
            return
        await self._queue.put(_SENTINEL)
        try:
            await self._writer_task
        finally:
            self._close_all_files()
            self._writer_task = None

    async def write(self, source_name: str, record: dict[str, Any]) -> None:
        await self._queue.put((source_name, record))

    # ---- Loop interno ----------------------------------------------

    async def _writer_loop(self) -> None:
        while True:
            item = await self._queue.get()
            if item is _SENTINEL:
                # Vacía cualquier cosa que quedó en la cola antes de salir.
                while not self._queue.empty():
                    leftover = self._queue.get_nowait()
                    if leftover is _SENTINEL:
                        continue
                    self._write_sync(*leftover)
                self._flush_all()
                return

            source_name, record = item
            try:
                self._write_sync(source_name, record)
            except Exception:  # noqa: BLE001
                self._logger.exception("Error escribiendo registro de %s", source_name)

    # ---- Lógica de archivos ----------------------------------------

    def _rotation_suffix(self) -> str:
        now = datetime.now(timezone.utc)
        if self.rotation == "hourly":
            return now.strftime("%Y%m%d_%H")
        return now.strftime("%Y%m%d")

    def _file_path(self, source_name: str, suffix: str) -> Path:
        return self.output_dir / f"{source_name}_{suffix}.csv"

    def _open_file(self, source_name: str, suffix: str, fieldnames: list[str]) -> dict[str, Any]:
        path = self._file_path(source_name, suffix)
        is_new = not path.exists() or path.stat().st_size == 0
        fh: IO = path.open("a", newline="", encoding="utf-8")
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        if is_new:
            writer.writeheader()
            fh.flush()
        self._logger.info("Abriendo archivo %s (nuevo=%s)", path, is_new)
        return {"fh": fh, "writer": writer, "suffix": suffix, "fieldnames": fieldnames}

    def _write_sync(self, source_name: str, record: dict[str, Any]) -> None:
        suffix = self._rotation_suffix()
        entry = self._files.get(source_name)

        # Rotación: si cambió la fecha/hora, cerramos y abrimos de nuevo.
        if entry is not None and entry["suffix"] != suffix:
            self._logger.info("Rotando archivo de %s", source_name)
            entry["fh"].close()
            entry = None

        if entry is None:
            fieldnames = list(record.keys())
            entry = self._open_file(source_name, suffix, fieldnames)
            self._files[source_name] = entry

        # Asegúrate de que el registro tenga los mismos campos que el header.
        # Si aparece un campo nuevo, lo ignoramos para no romper el CSV.
        row = {k: record.get(k, "") for k in entry["fieldnames"]}
        entry["writer"].writerow(row)

        self._pending_since_flush += 1
        if self._pending_since_flush >= self.flush_every:
            entry["fh"].flush()
            self._pending_since_flush = 0

    def _flush_all(self) -> None:
        for entry in self._files.values():
            try:
                entry["fh"].flush()
            except Exception:  # noqa: BLE001
                pass

    def _close_all_files(self) -> None:
        for entry in self._files.values():
            try:
                entry["fh"].flush()
                entry["fh"].close()
            except Exception:  # noqa: BLE001
                pass
        self._files.clear()
