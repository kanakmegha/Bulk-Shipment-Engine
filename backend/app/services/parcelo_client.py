import httpx

from app.core.config import get_settings


async def check_parcelo_health() -> bool:
    """Check whether the Parcelo mock service responds cleanly on GET /health.

    Never calls /__stats or /__reset.
    """
    settings = get_settings()
    url = f"{settings.parcelo_base_url.rstrip('/')}/health"
    try:
        async with httpx.AsyncClient(timeout=settings.parcelo_timeout_seconds) as client:
            response = await client.get(url)
            return response.status_code == 200
    except httpx.HTTPError:
        return False
