"""Tests for HomepageService, SWR cache-aside, circuit breaker, impressions, and HTTP API."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import http.client
import io
import json
from pathlib import Path
import tempfile
import unittest

from scripts.seed_catalog import generate_catalog
from services.ingest import InMemoryFakeCache, create_storage, format_utc_timestamp
from services.recommender import HomepageRecommender, MATURITY_ORDER
from services.serving import (
    STATE_CLOSED,
    STATE_HALF_OPEN,
    STATE_OPEN,
    CircuitBreaker,
    HomepageService,
    ImpressionStore,
    build_homepage_cache_key,
    create_http_handler,
)


class OutageCache(InMemoryFakeCache):
    def get(self, key: str) -> str | None:
        raise ConnectionError("simulated Redis outage")

    def exists(self, key: str) -> bool:
        raise ConnectionError("simulated Redis outage")


class TestServingService(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 12, 30, 12, 0, 0, tzinfo=timezone.utc)
        self.mono = 100.0
        self.catalog = generate_catalog(120, seed=11, reference_time=self.now)
        self.titles_by_id = {t["title_id"]: t for t in self.catalog}
        self.profile = {
            "profile_id": "prof-serve-1",
            "cohort": "regular",
            "region": "US",
            "max_maturity_rating": "PG-13",
            "preferred_genres": ["Drama", "Sci-Fi"],
        }
        self.online_cache = InMemoryFakeCache()
        self.fence_cache = InMemoryFakeCache()
        self.storage = create_storage("sqlite:///:memory:")
        self.impressions = ImpressionStore()
        self.breaker = CircuitBreaker(
            failure_threshold=2,
            recovery_timeout_seconds=30.0,
            clock=lambda: self.mono,
        )
        self.refreshed_keys: list[str] = []
        self.service = HomepageService(
            self.catalog,
            [self.profile],
            storage=self.storage,
            online_cache=self.online_cache,
            fence_cache=self.fence_cache,
            impression_store=self.impressions,
            circuit_breaker=self.breaker,
            soft_ttl_seconds=60.0,
            hard_ttl_seconds=300.0,
            clock=lambda: self.now,
            on_stale_refresh=self.refreshed_keys.append,
        )

    def tearDown(self) -> None:
        self.storage.close()

    def _assert_headers(self, headers: dict[str, str], expected_cache_status: str, expected_fallback: str) -> None:
        self.assertIn("X-Latency-Ms", headers)
        self.assertGreaterEqual(float(headers["X-Latency-Ms"]), 0.0)
        self.assertEqual(headers["X-Cache-Status"], expected_cache_status)
        self.assertEqual(headers["X-Fallback-Used"], expected_fallback)
        self.assertEqual(headers["X-Model-Version"], "logreg-v1")
        self.assertEqual(headers["X-Feature-Version"], "v1")

    def test_cache_miss_then_hit_then_swr_stale_then_recompute(self) -> None:
        # 1. Miss -> computes and populates versioned cache key.
        r_miss = self.service.get_homepage("prof-serve-1")
        self.assertEqual(r_miss.payload["metadata"]["cache_status"], "miss")
        self._assert_headers(r_miss.headers, "miss", "true")  # cold-start profile

        expected_key = build_homepage_cache_key(
            model_version="logreg-v1",
            feature_version="v1",
            region="US",
            maturity_rating="PG-13",
            profile_id="prof-serve-1",
        )
        self.assertTrue(self.online_cache.exists(expected_key))

        # 2. Within soft TTL (30s <= 60s) -> fresh cache hit.
        self.now = self.now + timedelta(seconds=30)
        r_hit = self.service.get_homepage("prof-serve-1")
        self.assertEqual(r_hit.payload["metadata"]["cache_status"], "hit")
        self.assertEqual(r_hit.payload["metadata"]["degradation_tier"], "T0")
        self._assert_headers(r_hit.headers, "hit", "true")

        # 3. Past soft TTL, within hard TTL (120s) -> SWR stale serve.
        self.now = self.now + timedelta(seconds=90)
        r_stale = self.service.get_homepage("prof-serve-1")
        self.assertEqual(r_stale.payload["metadata"]["cache_status"], "stale_hit")
        self.assertEqual(r_stale.payload["metadata"]["degradation_tier"], "T1")
        self._assert_headers(r_stale.headers, "stale", "true")
        self.assertEqual(self.service.swr_refreshes_triggered, 1)
        self.assertEqual(self.refreshed_keys, [expected_key])

        # 4. Past hard TTL (360s > 300s) -> recompute miss.
        self.now = self.now + timedelta(seconds=240)
        r_recompute = self.service.get_homepage("prof-serve-1")
        self.assertEqual(r_recompute.payload["metadata"]["cache_status"], "miss")
        self._assert_headers(r_recompute.headers, "miss", "true")

    def test_circuit_breaker_trips_short_circuits_and_recovers(self) -> None:
        # Two consecutive ranker timeouts trip the circuit breaker (threshold=2).
        r1 = self.service.get_homepage("prof-serve-1", simulate_ranker_error="timeout")
        self.assertEqual(r1.payload["metadata"]["fallback_reason"], "ranker_timeout")
        self.assertEqual(r1.payload["metadata"]["degradation_tier"], "T2")
        self.assertEqual(self.breaker.state, STATE_CLOSED)

        r2 = self.service.get_homepage("prof-serve-1", simulate_ranker_error="timeout")
        self.assertEqual(r2.payload["metadata"]["fallback_reason"], "ranker_timeout")
        self.assertEqual(self.breaker.state, STATE_OPEN)

        # Next miss short-circuits immediately without calling ranker.
        r3 = self.service.get_homepage("prof-serve-1")
        self.assertEqual(r3.payload["metadata"]["fallback_reason"], "ranker_circuit_open")
        self.assertEqual(r3.payload["metadata"]["degradation_tier"], "T2")
        self.assertEqual(self.breaker.total_short_circuits, 1)
        self._assert_headers(r3.headers, "miss", "true")

        # After cooldown, breaker moves to HALF_OPEN and closes on healthy serve.
        self.mono += 31.0
        self.assertEqual(self.breaker.state, STATE_HALF_OPEN)
        r4 = self.service.get_homepage("prof-serve-1")
        self.assertEqual(self.breaker.state, STATE_CLOSED)
        self.assertEqual(r4.payload["metadata"]["degradation_tier"], "T0")

    def test_redis_outage_degrades_gracefully_to_t4(self) -> None:
        outage_service = HomepageService(
            self.catalog,
            [
                {
                    "profile_id": "kid-1",
                    "cohort": "kids",
                    "region": "US",
                    "max_maturity_rating": "PG",
                }
            ],
            storage=self.storage,
            online_cache=OutageCache(),
            recommender=HomepageRecommender(self.catalog, items_per_row=5),
            impression_store=self.impressions,
        )
        resp = outage_service.get_homepage("kid-1")
        self.assertEqual(resp.payload["metadata"]["cache_status"], "unavailable")
        self.assertEqual(resp.payload["metadata"]["fallback_reason"], "redis_outage")
        self.assertEqual(resp.payload["metadata"]["degradation_tier"], "T4")
        self._assert_headers(resp.headers, "bypass", "true")
        self.assertEqual(len(resp.payload["rows"]), 5)
        for row in resp.payload["rows"]:
            for tid in row["title_ids"]:
                title = self.titles_by_id[tid]
                self.assertIn("US", title["regions"])
                self.assertLessEqual(MATURITY_ORDER[title["maturity_rating"]], MATURITY_ORDER["PG"])

    def test_deleted_profile_bypasses_and_purges_cache(self) -> None:
        # Warm personalized cache first.
        warm = self.service.get_homepage("prof-serve-1")
        self.assertEqual(warm.payload["metadata"]["cache_status"], "miss")
        key = build_homepage_cache_key(
            model_version="logreg-v1",
            feature_version="v1",
            region="US",
            maturity_rating="PG-13",
            profile_id="prof-serve-1",
        )
        self.assertTrue(self.online_cache.exists(key))

        code, audit = self.service.delete_profile("prof-serve-1", {"jurisdiction": "GDPR"})
        self.assertEqual(code, 200)
        self.assertEqual(audit["online_status"], "purged")
        self.assertFalse(self.online_cache.exists(key))

        after = self.service.get_homepage("prof-serve-1")
        self.assertEqual(after.payload["metadata"]["cache_status"], "bypass")
        self.assertEqual(after.payload["metadata"]["fallback_reason"], "deleted_profile")
        self.assertEqual(after.payload["metadata"]["degradation_tier"], "T5")
        self._assert_headers(after.headers, "bypass", "true")
        # Cache must remain unpopulated for deleted profile.
        self.assertFalse(self.online_cache.exists(key))

    def test_impression_events_match_contract_and_jsonl(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            jsonl_file = Path(tmp) / "impressions.jsonl"
            store = ImpressionStore(jsonl_path=jsonl_file)
            svc = HomepageService(
                self.catalog,
                [self.profile],
                storage=self.storage,
                online_cache=InMemoryFakeCache(),
                impression_store=store,
            )
            result = svc.get_homepage("prof-serve-1")
            req_id = result.payload["metadata"]["request_id"]
            emitted = store.filter_by_request(req_id)
            self.assertEqual(len(emitted), len(result.payload["rows"]))
            required = {
                "request_id",
                "profile_id",
                "row_id",
                "row_index",
                "title_ids",
                "model_version",
                "is_fallback",
                "event_time",
            }
            for ev in emitted:
                self.assertTrue(required.issubset(ev.keys()))
                self.assertEqual(ev["profile_id"], "prof-serve-1")
                self.assertEqual(ev["cache_status"], "miss")
                self.assertGreater(len(ev["title_ids"]), 0)

            lines = jsonl_file.read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(len(lines), len(emitted))
            parsed = json.loads(lines[0])
            self.assertEqual(parsed["request_id"], req_id)

    def test_stdlib_http_endpoints_end_to_end(self) -> None:
        handler_cls = create_http_handler(self.service)

        class _FakeSocket:
            def __init__(self, raw_request: bytes) -> None:
                self._rfile = io.BytesIO(raw_request)
                self._wfile = io.BytesIO()

            def makefile(self, mode: str, *args, **kwargs):
                return self._rfile if "r" in mode else self._wfile

            def sendall(self, data: bytes) -> None:
                self._wfile.write(data)

            def get_response_bytes(self) -> bytes:
                return self._wfile.getvalue()

        def _request(method: str, path: str, body: dict | None = None) -> tuple[int, dict[str, str], dict]:
            payload = json.dumps(body).encode("utf-8") if body is not None else b""
            req_lines = [
                f"{method} {path} HTTP/1.1",
                "Host: localhost",
                "Connection: close",
            ]
            if body is not None:
                req_lines.append("Content-Type: application/json")
                req_lines.append(f"Content-Length: {len(payload)}")
            raw_req = ("\r\n".join(req_lines) + "\r\n\r\n").encode("utf-8") + payload
            sock = _FakeSocket(raw_req)
            handler_cls(sock, ("127.0.0.1", 0), None)  # type: ignore[arg-type]

            class _BytesSock:
                def __init__(self, data: bytes) -> None:
                    self._bio = io.BytesIO(data)

                def makefile(self, mode: str, *args, **kwargs):
                    return self._bio

            resp = http.client.HTTPResponse(_BytesSock(sock.get_response_bytes()))  # type: ignore[arg-type]
            resp.begin()
            data = json.loads(resp.read().decode("utf-8"))
            return resp.status, dict(resp.getheaders()), data

        # GET /health
        status, _, health = _request("GET", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(health["status"], "ok")

        # POST /v1/events (valid viewing event)
        eligible_title = next(
            t for t in self.catalog if "US" in t["regions"] and t["maturity_rating"] == "PG"
        )
        ev_payload = {
            "event_id": "evt-http-1",
            "event_type": "rating",
            "event_time": format_utc_timestamp(self.now - timedelta(minutes=5)),
            "ingest_time": format_utc_timestamp(self.now - timedelta(minutes=4)),
            "profile_id": "prof-serve-1",
            "title_id": eligible_title["title_id"],
            "region": "US",
            "maturity_rating": "PG-13",
            "rating_value": 5,
        }
        status, _, body = _request("POST", "/v1/events", ev_payload)
        self.assertEqual(status, 202)
        self.assertEqual(body["status"], "accepted")

        # GET /v1/homepage (miss then hit)
        status, hdrs, data = _request("GET", "/v1/homepage?profile_id=prof-serve-1&region=US")
        self.assertEqual(status, 200)
        self.assertEqual(hdrs.get("X-Cache-Status"), "miss")
        self.assertEqual(hdrs.get("X-Fallback-Used"), "false")
        self.assertEqual(hdrs.get("X-Model-Version"), "logreg-v1")
        self.assertEqual(hdrs.get("X-Feature-Version"), "v1")
        self.assertIsNotNone(hdrs.get("X-Latency-Ms"))
        self.assertEqual(len(data["rows"]), 5)

        status, hdrs, _ = _request("GET", "/v1/homepage?profile_id=prof-serve-1&region=US")
        self.assertEqual(status, 200)
        self.assertEqual(hdrs.get("X-Cache-Status"), "hit")

        # POST /v1/profiles/{profile_id}/delete
        status, _, audit = _request("POST", "/v1/profiles/prof-serve-1/delete", {"jurisdiction": "CCPA"})
        self.assertEqual(status, 200)
        self.assertEqual(audit["offline_status"], "purged_tombstoned")

        # Subsequent homepage request must bypass cache.
        status, hdrs, _ = _request("GET", "/v1/homepage?profile_id=prof-serve-1&region=US")
        self.assertEqual(status, 200)
        self.assertEqual(hdrs.get("X-Cache-Status"), "bypass")
        self.assertEqual(hdrs.get("X-Fallback-Used"), "true")

        # Missing profile_id -> 400; unknown route -> 404
        status, _, _ = _request("GET", "/v1/homepage")
        self.assertEqual(status, 400)
        status, _, _ = _request("GET", "/v1/unknown")
        self.assertEqual(status, 404)

    def test_web_demo_static_routes_and_metadata_endpoints(self) -> None:
        handler_cls = create_http_handler(self.service)

        class _FakeSocket:
            def __init__(self, raw_request: bytes) -> None:
                self._rfile = io.BytesIO(raw_request)
                self._wfile = io.BytesIO()

            def makefile(self, mode: str, *args, **kwargs):
                return self._rfile if "r" in mode else self._wfile

            def sendall(self, data: bytes) -> None:
                self._wfile.write(data)

            def get_response_bytes(self) -> bytes:
                return self._wfile.getvalue()

        def _raw_get(path: str) -> tuple[int, dict[str, str], bytes]:
            raw_req = f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode("utf-8")
            sock = _FakeSocket(raw_req)
            handler_cls(sock, ("127.0.0.1", 0), None)  # type: ignore[arg-type]

            class _BytesSock:
                def __init__(self, data: bytes) -> None:
                    self._bio = io.BytesIO(data)

                def makefile(self, mode: str, *args, **kwargs):
                    return self._bio

            resp = http.client.HTTPResponse(_BytesSock(sock.get_response_bytes()))  # type: ignore[arg-type]
            resp.begin()
            return resp.status, dict(resp.getheaders()), resp.read()

        status, hdrs, body = _raw_get("/")
        self.assertEqual(status, 200)
        self.assertIn("text/html", hdrs.get("Content-Type", ""))
        self.assertIn(b"recslate", body)
        self.assertIn(b"System Inspector", body)

        status, hdrs, _ = _raw_get("/static/styles.css")
        self.assertEqual(status, 200)
        self.assertIn("text/css", hdrs.get("Content-Type", ""))

        status, hdrs, _ = _raw_get("/static/app.js")
        self.assertEqual(status, 200)
        self.assertIn("javascript", hdrs.get("Content-Type", ""))

        # Path traversal must be rejected.
        status, _, _ = _raw_get("/static/../README.md")
        self.assertEqual(status, 404)

        status, _, body = _raw_get("/v1/catalog")
        self.assertEqual(status, 200)
        self.assertIn("titles", json.loads(body.decode("utf-8")))

        status, _, body = _raw_get("/v1/profiles")
        self.assertEqual(status, 200)
        self.assertIn("profiles", json.loads(body.decode("utf-8")))


if __name__ == "__main__":
    unittest.main()
