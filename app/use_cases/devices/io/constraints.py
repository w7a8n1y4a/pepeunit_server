from app.entities.devices.enums import UnitIOTypeEnum
from app.entities.devices.unit_io import UnitIO
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import UnitIOError


class UnitIORestrictions:
    @staticmethod
    def is_valid_input_unit_io(unit_io: UnitIO) -> None:
        if unit_io.type != UnitIOTypeEnum.INPUT:
            msg = f"This Node {unit_io.uuid} is not Input"
            raise UnitIOError(msg, code=ErrorCode.UNIT_IO_NOT_INPUT)

    @staticmethod
    def is_valid_output_unit_io(unit_io: UnitIO) -> None:
        if unit_io.type != UnitIOTypeEnum.OUTPUT:
            msg = f"This Node {unit_io.uuid} is not Output"
            raise UnitIOError(msg, code=ErrorCode.UNIT_IO_NOT_OUTPUT)
