"""Punto de entrada: orquesta la configuración, el storage y los colectores."""
from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from pathlib import Path

from src.collectors.registry import create_collector
from src.config_loader import load_config
from src.storage.csv_storage import CSVStorage


def setup_logging(cfg: dict) -> None:
    level_name = cfg.get("level", "INFO").upper()
    level = getattr(logging, level_name, logging.INFO)

    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]

    log_file = cfg.get("file")
    if log_file:
        Path(log_file).parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))

    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        handlers=handlers,
        force=True,
    )


async def run(config_path: str) -> int:
    config = load_config(config_path)
    setup_logging(config.get("logging", {}))
    log = logging.getLogger("main")

    # --- Storage ---
    storage_cfg = config.get("storage", {})
    storage_type = storage_cfg.get("type", "csv")
    if storage_type != "csv":
        log.error("storage.type '%s' no soportado (por ahora solo 'csv').", storage_type)
        return 2

    storage = CSVStorage(
        output_dir=storage_cfg.get("output_dir", "data"),
        rotation=storage_cfg.get("rotation", "daily"),
        flush_every=int(storage_cfg.get("flush_every", 1)),
    )
    await storage.start()

    # --- Colectores ---
    collectors = []
    for src in config.get("sources", []):
        if not src.get("enabled", True):
            log.info("Source '%s' deshabilitada; se omite.", src.get("name"))
            continue
        try:
            collectors.append(create_collector(src, storage))
        except Exception as exc:  # noqa: BLE001
            log.error("No pude crear el colector '%s': %s", src.get("name"), exc)

    if not collectors:
        log.warning("No hay colectores habilitados. Saliendo.")
        await storage.stop()
        return 0

    log.info("Iniciando %d colector(es)...", len(collectors))

    # --- Shutdown controlado (SIGINT/SIGTERM) ---
    stop_event = asyncio.Event()

    def request_stop() -> None:
        log.info("Señal recibida. Deteniendo...")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, request_stop)
        except NotImplementedError:
            # Windows: los signal handlers async no están soportados; se
            # usará KeyboardInterrupt en __main__.
            pass

    tasks = [asyncio.create_task(c.run(), name=f"collector:{c.name}") for c in collectors]

    # Espera a que llegue la señal de parada.
    stopper = asyncio.create_task(stop_event.wait(), name="stopper")
    done, _pending = await asyncio.wait(
        [stopper, *tasks],
        return_when=asyncio.FIRST_COMPLETED,
    )

    # Si alguna tarea murió sola, logueamos.
    for t in done:
        if t in tasks and t.exception() is not None:
            log.error("Colector terminó con excepción: %s", t.exception())

    # Pedir a los colectores que no reconecten + cancelar tareas.
    for c in collectors:
        c.stop()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    await storage.stop()
    log.info("Apagado completo.")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Recolector de datos vía WebSocket.")
    parser.add_argument(
        "-c", "--config",
        default="config.yaml",
        help="Ruta al archivo de configuración (default: config.yaml).",
    )
    args = parser.parse_args()

    try:
        exit_code = asyncio.run(run(args.config))
    except KeyboardInterrupt:
        exit_code = 0
    sys.exit(exit_code)


if __name__ == "__main__":
    main()

