from typing import Any

from fastapi import params
from sqlalchemy import asc, desc
from sqlmodel import or_

from app.dto.enum import OrderByDate
from app.schemas.pydantic.pagination import NO_PAGINATION


def apply_ilike_search_string(query, filters, fields: list):
    if (
        filters.dict()["search_string"]
        and len(filters.dict()["search_string"]) > 0
    ):
        for word in filters.search_string.split():
            query = query.where(
                or_(*[field.ilike(f"%{word}%") for field in fields])
            )

    return query


def resolve_query_default(value: Any) -> Any:
    return value.default if isinstance(value, params.Query) else value


def apply_enums(query, filters, fields: dict):
    for filter_name, field in fields.items():
        if filter_name in filters.dict():
            value = resolve_query_default(filters.dict()[filter_name])

            value = [] if value is None else value

            query = query.where(field.in_(value))
    return query


def apply_offset_and_limit(query, filters) -> tuple[int, Any]:
    count = query.count()

    if filters.limit == NO_PAGINATION:
        return count, query

    return count, query.offset(filters.offset).limit(filters.limit)


def get_offset_and_limit_clause(filters) -> str:
    """Raw sql counterpart of apply_offset_and_limit"""
    if filters.limit == NO_PAGINATION:
        return ""

    return " limit %(limit)s offset %(offset)s"


def apply_orders_by(query, filters, fields: dict):
    for filter_name, _value in fields.items():
        if filter_name in filters.dict() and filters.dict()[filter_name]:
            query = query.order_by(
                asc(_value)
                if filters.dict()[filter_name] == OrderByDate.asc
                else desc(_value)
            )
    return query
