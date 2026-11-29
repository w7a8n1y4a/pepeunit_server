from typing import Any

from sqlalchemy import Select, asc, desc, func
from sqlalchemy.orm import InstrumentedAttribute
from sqlmodel import Session, or_, select

from app.entities.shared.enums import OrderByDate
from app.use_cases.shared.queries.filters import PageRequest


def apply_ilike_search_string[Statement: Select](
    query: Statement, filters: Any, fields: list[InstrumentedAttribute]
) -> Statement:
    for word in (filters.search_string or "").split():
        query = query.where(
            or_(*(field.ilike(f"%{word}%") for field in fields))
        )
    return query


def apply_enums[Statement: Select](
    query: Statement, filters: Any, fields: dict[str, InstrumentedAttribute]
) -> Statement:
    for name, field in fields.items():
        if hasattr(filters, name):
            query = query.where(field.in_(getattr(filters, name) or []))
    return query


def apply_offset_and_limit[Statement: Select](
    db: Session, query: Statement, filters: PageRequest
) -> tuple[int, Statement]:
    rows = query.order_by(None).subquery()
    count = db.exec(select(func.count()).select_from(rows)).one()
    if filters.limit is None:
        return count, query
    return count, query.offset(filters.offset).limit(filters.limit)


def get_offset_and_limit_clause(filters: PageRequest) -> str:
    if filters.limit is None:
        return ""
    return " limit %(limit)s offset %(offset)s"


def apply_orders_by[Statement: Select](
    query: Statement, filters: Any, fields: dict[str, InstrumentedAttribute]
) -> Statement:
    for name, field in fields.items():
        direction = getattr(filters, name, None)
        if direction:
            order = asc if direction == OrderByDate.asc else desc
            query = query.order_by(order(field))
    return query
