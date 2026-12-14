"""Mengambil metadata dan berkas dataset dari Humanitarian Data Exchange (CKAN API)."""

from __future__ import annotations

import hashlib
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import requests

from src.ingestion.http_client import (
    RetryPolicy,
    SourceUnavailableError,
    backoff_delay,
    request_with_retry,
)

log = logging.getLogger(__name__)
CHUNK_SIZE = 1024 * 1024
PROGRESS_STEP = 10 * 1024 * 1024  # log kemajuan unduhan setiap 10 MB


class IntegrityError(RuntimeError):
    """Berkas yang diunduh tidak sama dengan hash atau ukuran dari metadata."""


@dataclass(frozen=True)
class ResourceInfo:
    name: str
    url: str
    md5: str
    size: int | None
    last_modified: str


def md5_of(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(CHUNK_SIZE), b""):
            digest.update(chunk)
    return digest.hexdigest()


def fetch_package(
    session: requests.Session,
    base_url: str,
    dataset_id: str,
    policy: RetryPolicy = RetryPolicy(),
) -> dict:
    """Metadata dataset dari endpoint package_show."""
    url = f"{base_url.rstrip('/')}/api/3/action/package_show"
    response = request_with_retry(session, "GET", url, params={"id": dataset_id}, policy=policy)
    payload = response.json()
    if not payload.get("success"):
        raise SourceUnavailableError(f"package_show menolak permintaan: {payload}")
    return payload["result"]


def pick_resource(package: dict, name: str) -> ResourceInfo:
    for res in package.get("resources", []):
        if res.get("name") == name:
            return ResourceInfo(
                name=name,
                url=res["url"],
                md5=res.get("hash") or "",
                size=res.get("size"),
                last_modified=res.get("last_modified") or "",
            )
    raise SourceUnavailableError(f"Resource '{name}' tidak ada di dataset")


def download_resource(
    session: requests.Session,
    resource: ResourceInfo,
    dest: Path,
    policy: RetryPolicy = RetryPolicy(),
    sleep: Callable[[float], None] = time.sleep,
) -> bool:
    """Unduh resource ke `dest` secara streaming lalu cocokkan MD5 dan ukurannya.

    Mengembalikan False bila berkas yang sama sudah ada (tidak diunduh ulang), sehingga
    menjalankan ulang ingestion tidak membuang bandwidth.
    """
    if dest.exists() and resource.md5 and md5_of(dest) == resource.md5:
        log.info("%s sudah ada dan hash cocok; unduhan dilewati", dest.name)
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    for attempt in range(1, policy.max_attempts + 1):
        try:
            response = request_with_retry(
                session, "GET", resource.url, policy=policy, sleep=sleep, stream=True
            )
            log.info("Mengunduh %s (%s byte)", resource.name, resource.size or "?")
            digest, size, next_report = hashlib.md5(), 0, PROGRESS_STEP
            with tmp.open("wb") as fh:
                for chunk in response.iter_content(CHUNK_SIZE):
                    fh.write(chunk)
                    digest.update(chunk)
                    size += len(chunk)
                    if size >= next_report:
                        log.info("  %d MB diterima", size // 2**20)
                        next_report += PROGRESS_STEP
            if resource.size and size != int(resource.size):
                raise IntegrityError(f"ukuran {size} != {resource.size} byte")
            if resource.md5 and digest.hexdigest() != resource.md5:
                raise IntegrityError(f"MD5 {digest.hexdigest()} != {resource.md5}")
            tmp.replace(dest)
            log.info("%s diunduh: %d byte, MD5 cocok", dest.name, size)
            return True
        except (
            requests.ConnectionError,
            requests.Timeout,
            requests.exceptions.ChunkedEncodingError,
            IntegrityError,
        ) as exc:
            tmp.unlink(missing_ok=True)
            if attempt == policy.max_attempts:
                raise SourceUnavailableError(
                    f"Unduhan {resource.name} gagal: {type(exc).__name__}"
                ) from exc
            delay = backoff_delay(attempt, policy)
            log.warning(
                "Unduhan %s terputus (%s); ulang dalam %.1f detik",
                resource.name,
                type(exc).__name__,
                delay,
            )
            sleep(delay)
    return False  # tidak tercapai; menenangkan pemeriksa tipe
