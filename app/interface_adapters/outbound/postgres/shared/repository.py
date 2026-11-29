import uuid as uuid_pkg
from collections.abc import Callable
from copy import deepcopy
from dataclasses import fields
from typing import Any
from weakref import WeakKeyDictionary

from sqlalchemy import UniqueConstraint, func
from sqlalchemy.exc import IntegrityError
from sqlmodel import Session, SQLModel, select

from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import ApplicationError


class BaseRepository[Entity, Row: SQLModel]:
    def __init__(
        self, model: type[Row], entity_type: type[Entity], db: Session
    ) -> None:
        self.model = model
        self.entity_type = entity_type
        self.db = db
        self.snapshots: WeakKeyDictionary[Entity, dict[str, Any]] = (
            WeakKeyDictionary()
        )

    def to_entity(self, row: Row | None) -> Entity | None:
        if row is None:
            return None
        entity = self.read_entity(row, self.entity_type)
        self.snapshots[entity] = self.row_values(entity)
        return entity

    @staticmethod
    def read_entity[Other](row: SQLModel, entity_type: type[Other]) -> Other:
        return entity_type(
            **{
                field.name: deepcopy(getattr(row, field.name))
                for field in fields(entity_type)
            }
        )

    def row_values(self, entity: Entity) -> dict[str, Any]:
        return {
            name: deepcopy(getattr(entity, name))
            for name in self.model.model_fields
        }

    def stage(self, entity: Entity) -> None:
        self.db.add(self.model(**self.row_values(entity)))
        self.db.flush()

    def stage_changes(self, entity: Entity) -> None:
        values = self.row_values(entity)
        original = self.snapshots.get(entity)
        row = self.db.get(self.model, entity.uuid)
        if row is None:
            self.db.add(self.model(**values))
            return
        for name, value in values.items():
            if original is None or value != original[name]:
                setattr(row, name, value)

    def create(self, obj: Entity) -> Entity:
        self.stage(obj)
        self.db.commit()
        return self.get(obj.uuid)

    def get(
        self, uuid: uuid_pkg.UUID, *, for_update: bool = False
    ) -> Entity | None:
        row = self.db.get(
            self.model,
            uuid,
            with_for_update=for_update,
            populate_existing=for_update,
        )
        return self.to_entity(row)

    def get_all_count(self) -> int:
        return self.db.exec(select(func.count()).select_from(self.model)).one()

    def update(self, uuid: uuid_pkg.UUID, obj: Entity) -> Entity:
        obj.uuid = uuid
        self.stage_changes(obj)
        self.db.commit()
        return self.get(uuid)

    def delete(self, uuid: uuid_pkg.UUID) -> None:
        self.db.delete(self.db.get(self.model, uuid))
        self.db.commit()

    def get_all(self) -> list[Entity]:
        return [
            self.to_entity(row) for row in self.db.exec(select(self.model))
        ]


class UniqueNameMixin[Entity]:
    NAME_ERROR: tuple[type[ApplicationError], ErrorCode]

    def create(self, obj: Entity) -> Entity:
        return self.save_unique(super().create, obj)

    def update(self, uuid: uuid_pkg.UUID, obj: Entity) -> Entity:
        return self.save_unique(super().update, uuid, obj)

    def save_unique(
        self, operation: Callable[..., Entity], *args: Any
    ) -> Entity:
        try:
            return operation(*args)
        except IntegrityError as error:
            self.db.rollback()
            self.raise_name_conflict(error)
            raise

    def raise_name_conflict(self, error: IntegrityError) -> None:
        current_name = getattr(
            getattr(error.orig, "diag", None), "constraint_name", None
        )
        for constraint in self.model.__table__.constraints:
            if not isinstance(constraint, UniqueConstraint):
                continue
            columns = set(constraint.columns.keys())
            if (
                constraint.name == current_name
                and "creator_uuid" in columns
                and len(columns) == 2
            ):
                field_name = (columns - {"creator_uuid"}).pop()
                error_type, code = self.NAME_ERROR
                msg = f"{field_name.capitalize()} is not unique"
                raise error_type(msg, code=code) from error
