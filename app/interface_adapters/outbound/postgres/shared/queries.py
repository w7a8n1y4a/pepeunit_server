from typing import Any

from sqlalchemy import asc, desc
from sqlalchemy.orm import InstrumentedAttribute, Query
from sqlmodel import or_

from app.entities.shared.enums import OrderByDate
from app.use_cases.shared.queries.filters import PageRequest


def apply_ilike_search_string(
    query: Query, filters: Any, fields: list[InstrumentedAttribute]
) -> Query:
    for word in (filters.search_string or "").split():
        query = query.where(
            or_(*(field.ilike(f"%{word}%") for field in fields))
        )
    return query


def apply_enums(
    query: Query, filters: Any, fields: dict[str, InstrumentedAttribute]
) -> Query:
    for name, field in fields.items():
        if hasattr(filters, name):
            query = query.where(field.in_(getattr(filters, name) or []))
    return query


def apply_offset_and_limit(
    query: Query, filters: PageRequest
) -> tuple[int, Query]:
    count = query.count()
    if filters.limit is None:
        return count, query
    return count, query.offset(filters.offset).limit(filters.limit)


def get_offset_and_limit_clause(filters: PageRequest) -> str:
    if filters.limit is None:
        return ""
    return " limit %(limit)s offset %(offset)s"


def apply_orders_by(
    query: Query, filters: Any, fields: dict[str, InstrumentedAttribute]
) -> Query:
    for name, field in fields.items():
        direction = getattr(filters, name, None)
        if direction:
            order = asc if direction == OrderByDate.asc else desc
            query = query.order_by(order(field))
    return query
