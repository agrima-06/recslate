"""HTTP layer for recslate serving: zero-dependency stdlib server + optional FastAPI adapter."""

from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
import time
from typing import Any
from urllib.parse import parse_qs, urlparse

from services.serving.service import HomepageService

_DELETE_ROUTE_RE = re.compile(r"^/v1/profiles/([^/]+)/delete$")


def create_http_handler(service: HomepageService) -> type[BaseHTTPRequestHandler]:
    """Build a ``BaseHTTPRequestHandler`` subclass bound to ``service``."""

    class RecslateHTTPHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            # Silence default stderr spam during automated tests; override in prod.
            return

        def _send_json(
            self,
            status_code: int,
            payload: dict[str, Any],
            headers: dict[str, str] | None = None,
        ) -> None:
            body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            if headers:
                for key, value in headers.items():
                    self.send_header(key, value)
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            length_raw = self.headers.get("Content-Length", "0")
            try:
                length = int(length_raw)
            except ValueError:
                return {}
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            data = json.loads(raw.decode("utf-8"))
            if not isinstance(data, dict):
                raise ValueError("JSON body must be an object")
            return data

        def do_GET(self) -> None:  # noqa: N802
            start = time.perf_counter()
            parsed = urlparse(self.path)
            if parsed.path == "/health":
                latency = (time.perf_counter() - start) * 1000.0
                self._send_json(
                    200,
                    service.health(),
                    {"X-Latency-Ms": f"{latency:.3f}"},
                )
                return

            if parsed.path == "/v1/homepage":
                params = parse_qs(parsed.query)
                profile_id = (params.get("profile_id") or [""])[0].strip()
                if not profile_id:
                    self._send_json(400, {"error": "missing required query parameter: profile_id"})
                    return
                region = (params.get("region") or [None])[0]
                sim_err = (params.get("simulate_ranker_error") or [None])[0]
                result = service.get_homepage(
                    profile_id,
                    region=region,
                    simulate_ranker_error=sim_err,
                )
                self._send_json(result.status_code, result.payload, result.headers)
                return

            self._send_json(404, {"error": f"unknown route: {parsed.path}"})

        def do_POST(self) -> None:  # noqa: N802
            start = time.perf_counter()
            parsed = urlparse(self.path)

            if parsed.path == "/v1/events":
                try:
                    body = self._read_json_body()
                except (ValueError, json.JSONDecodeError) as exc:
                    self._send_json(400, {"error": f"invalid JSON body: {exc}"})
                    return
                code, payload = service.ingest_event(body)
                latency = (time.perf_counter() - start) * 1000.0
                self._send_json(code, payload, {"X-Latency-Ms": f"{latency:.3f}"})
                return

            match = _DELETE_ROUTE_RE.match(parsed.path)
            if match:
                profile_id = match.group(1)
                try:
                    body = self._read_json_body()
                except (ValueError, json.JSONDecodeError) as exc:
                    self._send_json(400, {"error": f"invalid JSON body: {exc}"})
                    return
                code, payload = service.delete_profile(profile_id, body)
                latency = (time.perf_counter() - start) * 1000.0
                self._send_json(code, payload, {"X-Latency-Ms": f"{latency:.3f}"})
                return

            self._send_json(404, {"error": f"unknown route: {parsed.path}"})

    return RecslateHTTPHandler


def create_http_server(
    service: HomepageService,
    *,
    host: str = "127.0.0.1",
    port: int = 8000,
) -> ThreadingHTTPServer:
    """Create a stdlib ``ThreadingHTTPServer`` bound to ``service``."""
    return ThreadingHTTPServer((host, port), create_http_handler(service))


def create_fastapi_app(service: HomepageService) -> Any:
    """Optional FastAPI app adapter (requires ``fastapi`` installed locally)."""
    try:
        from fastapi import FastAPI, HTTPException, Query, Request  # type: ignore[import-not-found]
        from fastapi.responses import JSONResponse  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "fastapi is not installed; install 'fastapi' and 'uvicorn' or use "
            "create_http_server() (stdlib http.server fallback)."
        ) from exc

    app = FastAPI(title="recslate serving API", version="0.4.0")

    @app.get("/health")
    def health() -> dict[str, Any]:
        return service.health()

    @app.get("/v1/homepage")
    def homepage(
        profile_id: str = Query(..., min_length=1),
        region: str | None = Query(default=None),
        simulate_ranker_error: str | None = Query(default=None),
    ) -> Any:
        result = service.get_homepage(
            profile_id,
            region=region,
            simulate_ranker_error=simulate_ranker_error,
        )
        return JSONResponse(
            content=result.payload,
            status_code=result.status_code,
            headers=result.headers,
        )

    @app.post("/v1/events")
    async def ingest_event(request: Request) -> Any:
        try:
            body = await request.json()
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"invalid JSON body: {exc}") from exc
        code, payload = service.ingest_event(body)
        return JSONResponse(content=payload, status_code=code)

    @app.post("/v1/profiles/{profile_id}/delete")
    async def delete_profile(profile_id: str, request: Request) -> Any:
        try:
            raw = await request.body()
            body = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"invalid JSON body: {exc}") from exc
        code, payload = service.delete_profile(profile_id, body)
        return JSONResponse(content=payload, status_code=code)

    return app


def main(argv: list[str] | None = None) -> int:
    from scripts.seed_catalog import generate_catalog, generate_profiles

    parser = argparse.ArgumentParser(description="Run recslate local serving API (stdlib http.server).")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--num-titles", type=int, default=1000)
    parser.add_argument("--num-profiles", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)

    catalog = generate_catalog(args.num_titles, seed=args.seed)
    profiles = generate_profiles(args.num_profiles, seed=args.seed)
    service = HomepageService(catalog, profiles)
    server = create_http_server(service, host=args.host, port=args.port)
    print(f"recslate serving API listening on http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
