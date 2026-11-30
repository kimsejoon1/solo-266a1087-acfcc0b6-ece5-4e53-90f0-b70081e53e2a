"""领域异常。服务层（纯 Python）抛出，HTTP 层统一翻译为 JSON 响应。"""

from __future__ import annotations


class ApiError(Exception):
    """带 HTTP 状态码的领域异常。"""

    status_code: int = 400

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.message = message
        if status_code is not None:
            self.status_code = status_code

    def to_dict(self) -> dict:
        return {"error": type(self).__name__, "message": self.message}


class NotFound(ApiError):
    status_code = 404


class Conflict(ApiError):
    status_code = 409


class ServiceUnavailable(ApiError):
    status_code = 503


class Gone(ApiError):
    """尝试已作废（stale map attempt）。"""

    status_code = 410


class JobCancelled(ApiError):
    """作业已按作业号取消：归并端不再提供其分区结果，
    且拒绝新的计算、提交、拉片、补算等数据面请求。"""

    status_code = 410
