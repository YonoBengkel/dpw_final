"""Kontrak data satu baris harga WFP: skema, tipe, kolom wajib, dan rentang nilai."""

from __future__ import annotations

import datetime as dt
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from src.config import NATIONAL_AVERAGE_MARKET_ID

REQUIRED_COLUMNS = (
    "date",
    "admin1",
    "admin2",
    "market",
    "market_id",
    "latitude",
    "longitude",
    "category",
    "commodity",
    "commodity_id",
    "unit",
    "priceflag",
    "pricetype",
    "currency",
    "price",
    "usdprice",
)
NATURAL_KEY = ("date", "market_id", "commodity_id", "unit", "pricetype")
ALLOWED_UNITS = {"KG", "L", "385 G"}
ALLOWED_CATEGORIES = {
    "cereals and tubers",
    "meat, fish and eggs",
    "milk and dairy",
    "miscellaneous food",
    "non-food",
    "oil and fats",
    "vegetables and fruits",
}
MIN_DATE = dt.date(2007, 1, 1)


class PriceRecord(BaseModel):
    """Satu observasi harga eceran per pasar, komoditas, dan bulan."""

    model_config = ConfigDict(str_strip_whitespace=True, extra="ignore", frozen=True)

    date: dt.date
    admin1: str | None = None
    admin2: str | None = None
    market: str = Field(min_length=1)
    market_id: int = Field(gt=0)
    latitude: float | None = Field(default=None, ge=-11.5, le=6.5)
    longitude: float | None = Field(default=None, ge=94.5, le=141.5)
    category: str
    commodity: str = Field(min_length=1)
    commodity_id: int = Field(gt=0)
    unit: str
    priceflag: Literal["actual", "aggregate"]
    pricetype: Literal["Retail"]
    currency: Literal["IDR"]
    price: float = Field(gt=0, lt=5_000_000)
    usdprice: float = Field(ge=0)

    @field_validator("admin1", "admin2", mode="before")
    @classmethod
    def kosong_jadi_none(cls, value):
        return None if value in ("", None) else value

    @field_validator("date")
    @classmethod
    def tanggal_masuk_akal(cls, value: dt.date) -> dt.date:
        if not MIN_DATE <= value <= dt.date.today():
            raise ValueError(f"di luar rentang {MIN_DATE} sampai hari ini")
        return value

    @field_validator("unit")
    @classmethod
    def satuan_dikenal(cls, value: str) -> str:
        if value not in ALLOWED_UNITS:
            raise ValueError(f"satuan '{value}' tidak dikenal")
        return value

    @field_validator("category")
    @classmethod
    def kategori_dikenal(cls, value: str) -> str:
        if value not in ALLOWED_CATEGORIES:
            raise ValueError(f"kategori '{value}' tidak dikenal")
        return value

    @model_validator(mode="after")
    def pasar_wajib_berlokasi(self) -> "PriceRecord":
        """Selain baris rata-rata nasional, setiap pasar wajib punya provinsi dan koordinat."""
        if self.market_id != NATIONAL_AVERAGE_MARKET_ID and (
            self.admin1 is None or self.latitude is None or self.longitude is None
        ):
            raise ValueError("pasar wajib memiliki admin1, latitude, dan longitude")
        return self
