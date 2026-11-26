from fastapi import HTTPException


def api_error(status_code: int, code: str, detail: str) -> HTTPException:
    return HTTPException(
        status_code,
        detail={"error": code, "detail": detail},
    )
