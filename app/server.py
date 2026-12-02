"""Entrypoint: start the RDS gRPC (asyncio) server and the FastAPI app.

Thread model
------------

* The gRPC server is ``grpc.aio`` and runs its own asyncio event loop on a
  single dedicated daemon thread (``rds-aio-loop``).  Every RDS stream is an
  asyncio task on that loop -- the number of RDS Python threads is constant
  no matter how many proxies are connected.
* uvicorn runs in the main thread with its own event loop and serves the HTTP
  API.  The shared :class:`~app.state.RouteState` is thread-safe (an RLock
  guards all bookkeeping), so the two loops and FastAPI's worker threads may
  call it concurrently.
"""

from __future__ import annotations

import asyncio
import logging
import threading

import grpc.aio
import uvicorn
from envoy.service.route.v3 import rds_pb2_grpc

from .main import create_app
from .rds_service import RouteDiscoveryService
from .settings import Settings
from .state import RouteState

log = logging.getLogger(__name__)


class AioGrpcRuntime:
    """Own a ``grpc.aio`` RDS server on a dedicated event-loop thread.

    The server and all stream tasks live on that one loop; callers from other
    threads (the HTTP main thread, pytest) only start/stop it and read state
    through the thread-safe ``RouteState``.
    """

    def __init__(
        self,
        state: RouteState,
        host: str,
        port: int,
        servicer: RouteDiscoveryService | None = None,
    ) -> None:
        self._state = state
        self._host = host
        self._port = port
        self.servicer = servicer or RouteDiscoveryService(state)
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._server: grpc.aio.Server | None = None
        self._ready = threading.Event()
        self._error: BaseException | None = None

    @property
    def target(self) -> str:
        return f"{self._host}:{self._port}"

    def start(self, timeout: float = 10.0) -> None:
        self._thread = threading.Thread(
            target=self._run, name="rds-aio-loop", daemon=True
        )
        self._thread.start()
        if not self._ready.wait(timeout):
            raise RuntimeError("timed out starting RDS aio server")
        if self._error is not None:
            raise RuntimeError(
                f"RDS aio server failed to start: {self._error!r}"
            ) from self._error

    def stop(self, grace: float = 1.0) -> None:
        """Gracefully stop the gRPC server and wait for its loop thread."""

        loop = self._loop
        server = self._server
        thread = self._thread
        if loop is None or server is None or thread is None:
            return

        async def _shutdown() -> None:
            # Run to completion ON the live loop; only then ask run_forever
            # to exit.  Stopping the loop from here would otherwise destroy
            # the in-flight stop task and hang the caller.
            try:
                await server.stop(grace)
            finally:
                loop.call_soon(loop.stop)

        try:
            future = asyncio.run_coroutine_threadsafe(_shutdown(), loop)
            future.result(timeout=grace + 10)
        except Exception:  # pragma: no cover - shutdown races
            log.debug("RDS aio stop raised", exc_info=True)
            try:
                loop.call_soon_threadsafe(loop.stop)
            except RuntimeError:
                pass
        if thread.is_alive():
            thread.join(timeout=5)

    def _run(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._loop = loop
        # Create the bootstrap task before run_forever(); its first step is
        # scheduled on the ready queue and runs once the loop starts.
        bootstrap = loop.create_task(self._bootstrap())
        try:
            loop.run_forever()
        except Exception as exc:  # pragma: no cover - loop failure
            self._error = exc
            self._ready.set()
            log.exception("RDS aio event loop failed")
        finally:
            bootstrap.cancel()
            self._cancel_pending_tasks(loop)
            try:
                loop.close()
            except Exception:
                pass

    @staticmethod
    def _cancel_pending_tasks(loop: asyncio.AbstractEventLoop) -> None:
        try:
            pending = [task for task in asyncio.all_tasks(loop) if not task.done()]
        except RuntimeError:
            return
        for task in pending:
            task.cancel()
        if pending:
            try:
                loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            except Exception:  # pragma: no cover - shutdown races
                pass

    async def _bootstrap(self) -> None:
        try:
            # No migration thread pool: the servicer is fully async, so stream
            # handling never occupies a thread-pool worker per connection.
            server = grpc.aio.server()
            rds_pb2_grpc.add_RouteDiscoveryServiceServicer_to_server(
                self.servicer, server
            )
            bound = server.add_insecure_port(f"{self._host}:{self._port}")
            if bound == 0:
                raise RuntimeError(
                    f"could not bind gRPC listener on {self._host}:{self._port}"
                )
            await server.start()
            self._server = server
            self._ready.set()
            log.info(
                "RDS gRPC(aio) listening on %s:%s", self._host, self._port
            )
            # The loop keeps running via run_forever(); this returns when the
            # server is shut down from stop().
            await server.wait_for_termination()
        except Exception as exc:
            self._error = exc
            self._ready.set()
            log.exception("RDS aio bootstrap failed")
            self._loop.call_soon(self._loop.stop)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = Settings.from_env()
    state = RouteState(max_pending_per_proxy=settings.max_pending_versions_per_proxy)

    grpc_runtime = AioGrpcRuntime(state, settings.grpc_host, settings.grpc_port)
    grpc_runtime.start()
    log.info("RDS gRPC listening on %s:%s (aio, shared event loop)",
             settings.grpc_host, settings.grpc_port)

    # Seed one version so a freshly started Envoy has something to fetch.
    state.publish(_seed_table(), version="v0")

    app = create_app(state)
    log.info("HTTP listening on %s:%s", settings.http_host, settings.http_port)
    try:
        uvicorn.run(
            app,
            host=settings.http_host,
            port=settings.http_port,
            log_level="info",
        )
    finally:
        grpc_runtime.stop()
        log.info("RDS gRPC stopped")


def _seed_table() -> dict:
    from .routes import default_route_table

    return default_route_table()


if __name__ == "__main__":
    main()
