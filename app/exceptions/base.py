class AppException(Exception):
    status_code: int = 500
    detail: str = "Внутрішня помилка сервера"

    def __init__(self, detail: str | None = None) -> None:
        if detail is not None:
            self.detail = detail
        super().__init__(self.detail)


class NotFoundError(AppException):
    status_code = 404
    detail = "Запис не знайдено"


class ConflictError(AppException):
    status_code = 409
    detail = "Конфлікт стану запису"


class DBUnavailableError(AppException):
    status_code = 503
    detail = "База даних недоступна"
