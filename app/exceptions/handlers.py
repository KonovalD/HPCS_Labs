from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import InterfaceError, OperationalError

from app.core.loggers_setup import db_logger
from app.exceptions.base import AppException, DBUnavailableError

_LOCATION_PREFIXES = {"body", "query", "path"}


def build_validation_message(error: dict[str, Any]) -> str:
    error_type = error["type"]
    ctx = error.get("ctx") or {}
    if error_type == "value_error":
        return str(ctx.get("error", error["msg"]))

    messages = {
        "missing": "Поле обовʼязкове",
        "extra_forbidden": "Невідоме поле",
        "int_type": "Очікується ціле число",
        "int_parsing": "Очікується ціле число",
        "string_type": "Очікується рядок",
        "string_too_short": "Поле не може бути порожнім",
        "date_type": "Очікується дата у форматі YYYY-MM-DD",
        "date_parsing": "Очікується дата у форматі YYYY-MM-DD",
        "date_from_datetime_parsing": "Очікується дата у форматі YYYY-MM-DD",
        "literal_error": f"Допустимі значення: {ctx.get('expected')}",
        "string_too_long": f"Довжина не більше {ctx.get('max_length')} символів",
        "greater_than_equal": f"Значення має бути не менше {ctx.get('ge')}",
        "less_than_equal": f"Значення має бути не більше {ctx.get('le')}",
        "json_invalid": "Тіло запиту не є коректним JSON",
        "model_attributes_type": "Тіло запиту має бути JSON-обʼєктом",
        "dict_type": "Тіло запиту має бути JSON-обʼєктом",
    }

    return messages.get(error_type, error["msg"])


def build_field_name(location: tuple[Any, ...]) -> str:
    parts = [str(part) for part in location]
    if parts and parts[0] in _LOCATION_PREFIXES:
        parts = parts[1:]

    return ".".join(parts) or "body"


async def get_validation_error_response(_: Request, exc: RequestValidationError) -> JSONResponse:
    detail = [
        {"field": build_field_name(tuple(error["loc"])), "error": build_validation_message(error)}
        for error in exc.errors()
    ]

    return JSONResponse(status_code=400, content={"detail": detail})


async def get_app_error_response(_: Request, exc: AppException) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})


async def get_db_error_response(_: Request, exc: Exception) -> JSONResponse:
    db_logger.warning(f"Database unavailable: {type(exc).__name__}")
    error = DBUnavailableError()

    return JSONResponse(status_code=error.status_code, content={"detail": error.detail})


def register_exception_handlers(app: FastAPI) -> None:
    app.add_exception_handler(RequestValidationError, get_validation_error_response)
    app.add_exception_handler(AppException, get_app_error_response)
    app.add_exception_handler(OperationalError, get_db_error_response)
    app.add_exception_handler(InterfaceError, get_db_error_response)
    app.add_exception_handler(OSError, get_db_error_response)
