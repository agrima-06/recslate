"""HTTP layer for recslate serving: zero-dependency stdlib server + web-demo + optional FastAPI adapter."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
from pathlib import Path
import re
import time
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from services.serving.service import HomepageService

_DELETE_ROUTE_RE = re.compile(r"^/v1/profiles/([^/]+)/delete$")
_STATIC_DIR = Path(__file__).resolve().parents[2] / "web-demo"

_CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
}


def _resolve_static_file(static_dir: Path, rel_path: str) -> Path | None:
    """Safely resolve a file inside ``static_dir`` preventing path traversal."""
    root = static_dir.resolve()
    candidate = (root / rel_path.lstrip("/")).resolve()
    try:
        candidate.relative_to(root)
    except ValueError:
        return None
    if candidate.is_file():
        return candidate
    return None


def create_http_handler(
    service: HomepageService,
    *,
    static_dir: Path | None = None,
) -> type[BaseHTTPRequestHandler]:
    """Build a ``BaseHTTPRequestHandler`` subclass bound to ``service`` and ``web-demo/``."""
    assets_dir = static_dir or _STATIC_DIR

    class RecslateHTTPHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_bytes(
            self,
            status_code: int,
            body: bytes,
            content_type: str,
            headers: dict[str, str] | None = None,
        ) -> None:
            self.send_response(status_code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            if headers:
                for key, value in headers.items():
                    self.send_header(key, value)
            self.end_headers()
            self.wfile.write(body)

        def _send_json(
            self,
            status_code: int,
            payload: dict[str, Any],
            headers: dict[str, str] | None = None,
        ) -> None:
            body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            self._send_bytes(status_code, body, "application/json", headers)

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
            path = parsed.path

            if path in {"/", "/index.html"}:
                file_path = _resolve_static_file(assets_dir, "index.html")
                if file_path is None:
                    self._send_json(404, {"error": "web-demo/index.html not found"})
                    return
                self._send_bytes(200, file_path.read_bytes(), "text/html; charset=utf-8")
                return

            if path.startswith("/static/"):
                rel = unquote(path[len("/static/") :])
                file_path = _resolve_static_file(assets_dir, rel)
                if file_path is None:
                    self._send_json(404, {"error": f"static asset not found: {rel}"})
                    return
                ctype = (
                    _CONTENT_TYPES.get(file_path.suffix.lower())
                    or mimetypes.guess_type(str(file_path))[0]
                    or "application/octet-stream"
                )
                self._send_bytes(200, file_path.read_bytes(), ctype)
                return

            if path == "/health":
                latency = (time.perf_counter() - start) * 1000.0
                self._send_json(
                    200,
                    service.health(),
                    {"X-Latency-Ms": f"{latency:.3f}"},
                )
                return

            if path == "/v1/catalog":
                self._send_json(200, {"titles": service.titles_by_id})
                return

            if path == "/v1/profiles":
                self._send_json(200, {"profiles": service.demo_profiles()})
                return

            if path == "/v1/homepage":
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

            self._send_json(404, {"error": f"unknown route: {path}"})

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
                profile_id = unquote(match.group(1))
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
    static_dir: Path | None = None,
) -> ThreadingHTTPServer:
    """Create a stdlib ``ThreadingHTTPServer`` bound to ``service`` and ``web-demo/``."""
    return ThreadingHTTPServer(
        (host, port),
        create_http_handler(service, static_dir=static_dir),
    )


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

    app = FastAPI(title="recslate serving API", version="0.6.0")

    @app.get("/health")
    def health() -> dict[str, Any]:
        return service.health()

    @app.get("/v1/catalog")
    def catalog() -> dict[str, Any]:
        return {"titles": service.titles_by_id}

    @app.get("/v1/profiles")
    def profiles() -> dict[str, Any]:
        return {"profiles": service.demo_profiles()}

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


def _seed_demo_history(service: HomepageService) -> None:
    """Seed a few realistic interactions for the demo Power User so rails look rich on load."""
    from services.ingest import format_utc_timestamp

    now = datetime.now(timezone.utc)
    demo_power = next(
        (p for p in service.demo_profiles() if p.get("cohort") == "power_user"),
        None,
    )
    if demo_power is None:
        return

    region = demo_power["region"]
    eligible = [t for t in service.catalog_titles if region in t.get("regions", [])][:6]
    for idx, title in enumerate(eligible):
        ts = now - timedelta(minutes=15 * (idx + 1))
        service.ingest_event(
            {
                "event_id": f"evt-demo-seed-{idx}",
                "event_type": "play" if idx == 0 else "completion",
                "event_time": format_utc_timestamp(ts),
                "ingest_time": format_utc_timestamp(ts + timedelta(seconds=1)),
                "profile_id": demo_power["profile_id"],
                "title_id": title["title_id"],
                "region": region,
                "maturity_rating": demo_power["max_maturity_rating"],
                "completion_ratio": 0.35 if idx == 0 else 1.0,
            }
        )
    # Seed a peer sharing titles so "Because You Watched X" gets co-watch hits.
    if len(eligible) >= 4:
        for idx, title in enumerate(eligible[1:5]):
            ts = now - timedelta(hours=2 + idx)
            service.ingest_event(
                {
                    "event_id": f"evt-demo-peer-{idx}",
                    "event_type": "completion",
                    "event_time": format_utc_timestamp(ts),
                    "ingest_time": format_utc_timestamp(ts + timedelta(seconds=1)),
                    "profile_id": "prof-demo-peer",
                    "title_id": title["title_id"],
                    "region": region,
                    "maturity_rating": "TV-MA",
                    "completion_ratio": 1.0,
                }
            )
    service.recommender.fit_co_watch(service.storage.get_viewing_events())


def main(argv: list[str] | None = None) -> int:
    from scripts.seed_catalog import generate_catalog, generate_profiles

    parser = argparse.ArgumentParser(description="Run recslate serving API and web demo UI.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--num-titles", type=int, default=1000)
    parser.add_argument("--num-profiles", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)

    catalog = generate_catalog(args.num_titles, seed=args.seed)
    profiles = generate_profiles(args.num_profiles, seed=args.seed)
    service = HomepageService(catalog, profiles)
    _seed_demo_history(service)

    server = create_http_server(service, host=args.host, port=args.port)
    print(f"recslate demo UI + API running at http://{args.host}:{args.port}")
    print(f"  Health check: http://{args.host}:{args.port}/health")
    print(f"  Homepage API: http://{args.host}:{args.port}/v1/homepage?profile_id=prof-000001&region=US")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        service.storage.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
