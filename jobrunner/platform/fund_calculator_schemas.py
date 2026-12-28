"""Pydantic models for the Funds Calculator API endpoints."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class _Contract(BaseModel):
    model_config = ConfigDict(extra="forbid")


PlanKind = Literal["direct", "regular", "unknown"]
OptionKind = Literal["growth", "idcw", "unknown"]
NavStatus = Literal["ok", "stale", "unavailable"]
NavSource = Literal["warehouse", "cache", "mfapi"]


class CalculatorScheme(_Contract):
    code: str
    name: str
    isin: str | None
    plan: PlanKind
    option: OptionKind
    sibling_code: str | None
    sibling_name: str | None


class CalculatorSearchResponse(_Contract):
    schemes: list[CalculatorScheme]


class CalculatorNavRequest(_Contract):
    codes: list[str] = Field(min_length=1, max_length=2)
    start: str
    end: str


class CalculatorNavPoint(_Contract):
    date: str
    nav: float


class CalculatorNavItem(_Contract):
    scheme: CalculatorScheme
    first_nav_date: str | None
    last_nav_date: str | None
    fetched_at: str | None
    status: NavStatus
    source: NavSource | None
    nav: list[CalculatorNavPoint]
    message: str | None


class CalculatorNavResponse(_Contract):
    schemes: list[CalculatorNavItem]
