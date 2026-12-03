"""`python -m app` 直接启动 uvicorn(等价于 Dockerfile 的 CMD)。"""

import uvicorn

from .config import Settings


def main() -> None:
    settings = Settings.load()
    uvicorn.run(
        "app.api:app",
        host=settings.http_host,
        port=settings.http_port,
        reload=False,
        log_level="info",
    )


if __name__ == "__main__":
    main()
