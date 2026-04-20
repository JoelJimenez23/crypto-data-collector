"""Carga y validación del archivo de configuración YAML."""
from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import yaml

_ENV_VAR_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _expand_env_vars(value: Any) -> Any:
    """Reemplaza recursivamente ${VAR} por os.environ['VAR']."""
    if isinstance(value, str):
        def repl(match: re.Match) -> str:
            var_name = match.group(1)
            return os.environ.get(var_name, match.group(0))
        return _ENV_VAR_PATTERN.sub(repl, value)
    if isinstance(value, dict):
        return {k: _expand_env_vars(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env_vars(item) for item in value]
    return value


def load_config(path: str | Path) -> dict[str, Any]:
    """Lee y valida el archivo de configuración.

    Args:
        path: Ruta al archivo YAML.

    Returns:
        Diccionario con la configuración.

    Raises:
        FileNotFoundError: Si el archivo no existe.
        ValueError: Si la configuración es inválida.
    """
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")

    with path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}

    config = _expand_env_vars(raw)

    # Validación básica
    if not isinstance(config, dict):
        raise ValueError("El archivo de configuración debe ser un diccionario YAML.")

    sources = config.get("sources", [])
    if not isinstance(sources, list):
        raise ValueError("'sources' debe ser una lista.")

    seen_names = set()
    for i, src in enumerate(sources):
        if not isinstance(src, dict):
            raise ValueError(f"Cada 'source' debe ser un diccionario (índice {i}).")
        for required in ("name", "type"):
            if required not in src:
                raise ValueError(f"Source {i} requiere la clave '{required}'.")
        name = src["name"]
        if name in seen_names:
            raise ValueError(f"Nombre de source duplicado: '{name}'.")
        seen_names.add(name)

    return config
