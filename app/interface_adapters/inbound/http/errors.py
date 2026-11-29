from http import HTTPStatus

from starlette.responses import JSONResponse

from app.use_cases.shared.errors import ApplicationError, ErrorKind


class HttpErrorPresenter:
    STATUS = {
        ErrorKind.INVALID: HTTPStatus.UNPROCESSABLE_CONTENT,
        ErrorKind.FORBIDDEN: HTTPStatus.FORBIDDEN,
        ErrorKind.FEATURE_DISABLED: HTTPStatus.METHOD_NOT_ALLOWED,
    }

    @classmethod
    def response(cls, error: ApplicationError) -> JSONResponse:
        status = cls.STATUS[error.kind]
        return JSONResponse(
            status_code=status,
            content={
                "detail": f"{status}: {error.error_code}: {error.message}",
                "error_code": error.error_code,
            },
        )
