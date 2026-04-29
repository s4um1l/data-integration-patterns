"""Wait for services to become healthy before running demos."""

import asyncio
import sys
import time


async def wait_for_service(
    name: str,
    check_fn,
    timeout: int = 120,
    interval: int = 2,
) -> bool:
    """Poll check_fn until it returns True or timeout.

    Args:
        name: Service name for display.
        check_fn: Async callable that returns True when service is ready.
        timeout: Maximum wait time in seconds.
        interval: Seconds between checks.

    Returns:
        True if service is ready, False if timed out.
    """
    start = time.monotonic()
    attempt = 0

    while time.monotonic() - start < timeout:
        attempt += 1
        try:
            if await check_fn():
                elapsed = time.monotonic() - start
                print(f"  [{name}] Ready ({elapsed:.1f}s, {attempt} checks)")
                return True
        except Exception:
            pass

        remaining = timeout - (time.monotonic() - start)
        if remaining > 0:
            print(f"  [{name}] Waiting... ({attempt} checks, {remaining:.0f}s remaining)", end="\r")
            await asyncio.sleep(interval)

    print(f"  [{name}] TIMED OUT after {timeout}s")
    return False


async def wait_for_port(host: str, port: int, name: str = "", timeout: int = 120) -> bool:
    """Wait for a TCP port to accept connections."""
    label = name or f"{host}:{port}"

    async def check():
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=2
            )
            writer.close()
            await writer.wait_closed()
            return True
        except (ConnectionRefusedError, asyncio.TimeoutError, OSError):
            return False

    return await wait_for_service(label, check, timeout=timeout)


async def wait_for_http(url: str, name: str = "", timeout: int = 120) -> bool:
    """Wait for an HTTP endpoint to return 200."""
    import urllib.request
    import urllib.error

    label = name or url

    async def check():
        try:
            req = urllib.request.Request(url, method="GET")
            resp = urllib.request.urlopen(req, timeout=5)
            return resp.status == 200
        except (urllib.error.URLError, urllib.error.HTTPError, OSError, TimeoutError):
            return False

    return await wait_for_service(label, check, timeout=timeout)
