"""State ingestion (watermark) yang disimpan sebagai JSON dan ditulis secara atomik."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path


def load_state(path: Path) -> dict:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def save_state(path: Path, **values) -> dict:
    """Gabungkan nilai baru ke state lalu tulis lewat berkas sementara + rename.

    Rename bersifat atomik, jadi state tidak pernah setengah tertulis walaupun proses
    mati di tengah jalan.
    """
    state = load_state(path)
    state.update(values)
    state["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(state, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)
    return state
