"""
Flask app factory.

The actual route handlers live in app/routes/* — this module wires them up.
"""
from __future__ import annotations

import logging

from flask import Flask
from flask_cors import CORS
from werkzeug.middleware.proxy_fix import ProxyFix

from config import Config
from app.services.rag.answer_generator import RAGAnswerGenerator

logger = logging.getLogger(__name__)


def _warmup_ranx_rrf() -> None:
    """Pre-compile ranx/numba's RRF JIT on startup so the first hybrid search
    doesn't pay a 30-60 second JIT compilation penalty.

    Without this warmup, the first call to ``ranx.fusion.rrf`` triggers a
    numba JIT compile that hangs the request thread. With the warmup, the
    JIT happens once at app start where latency doesn't matter.
    """
    try:
        from ranx import Run
        from ranx.fusion import rrf
    except ImportError:
        logger.warning("ranx not installed — skipping RRF warmup")
        return

    # ranx.__init__ forces `config.THREADING_LAYER = "workqueue"` (line 17-18 of
    # ranx/__init__.py), which is NOT thread-safe under gunicorn — concurrent
    # hybrid searches from multiple threads would trigger "Concurrent access
    # has been detected" and kill the worker. Override it AFTER ranx loads.
    try:
        import numba
        numba.config.THREADING_LAYER = "tbb"
        logger.info("Overrode numba threading layer from workqueue → tbb")
    except Exception as exc:
        logger.warning("Could not override numba threading layer: %s", exc)

    logger.info("Warming up ranx RRF (numba JIT compile, may take ~30s)...")
    try:
        run_a = Run({"q1": {"d1": 0.9, "d2": 0.7}}, name="a")
        run_b = Run({"q1": {"d1": 0.8, "d3": 0.6}}, name="b")
        rrf([run_a, run_b])
        logger.info("ranx RRF warmup complete")
    except Exception as exc:
        logger.warning("ranx RRF warmup failed: %s", exc)

    # Log which threading layer numba actually selected. numba.config.THREADING_LAYER
    # can report 'default' even when a specific layer is in use; numba.threading_layer()
    # reports the actual runtime selection. The workqueue layer is NOT thread-safe
    # under gunicorn — concurrent hybrid searches would kill the worker.
    try:
        selected = numba.threading_layer()
        configured = numba.config.THREADING_LAYER
        logger.info(
            "numba threading layer: configured=%s, selected=%s (must be 'tbb' for "
            "safe concurrent use; 'workqueue' will crash on concurrent hybrid searches)",
            configured, selected,
        )
        if selected == "workqueue":
            logger.warning(
                "numba is using the unsafe 'workqueue' layer. Hybrid search will "
                "crash under concurrent load. Fix: ensure libtbb.so is on the linker "
                "path and tbb<2022 is installed."
            )
    except Exception as exc:
        logger.warning("Could not determine numba threading layer: %s", exc)


def create_app() -> Flask:
    # Logging output/rotation is configured by the entrypoint (run.py) or the
    # WSGI server, not the app factory. Just keep noisy third-party loggers quiet:
    logging.getLogger("numba.core").setLevel(logging.WARNING)

    app = Flask(__name__)
    app.config.from_object("config.Config")

    # Without this, request.is_secure is False behind the TLS-terminating
    # reverse proxy and the Secure attribute on the auth cookies misbehaves.
    app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1)

    CORS(
        app,
        origins=Config.CORS_ORIGINS,
        supports_credentials=True,
    )

    rag_generator = RAGAnswerGenerator()

    # Warm up the ranx JIT so the first hybrid search request isn't slow.
    _warmup_ranx_rrf()

    # Wire up domain route modules.
    from app.routes import auth, circulars, experts, mentions, properties, admin, action_items, deadlines, personas, topics, search

    auth.register_routes(app)
    circulars.register_routes(app, rag_generator=rag_generator)
    experts.register_routes(app)
    mentions.register_routes(app)
    properties.register_routes(app)
    admin.register_routes(app)
    action_items.register_routes(app)
    personas.register_routes(app)
    deadlines.register_routes(app)
    topics.register_routes(app)
    search.register_routes(app)

    # Eagerly load personas so a malformed config fails at boot, not at first request.
    from app.services.personas import get_personas
    get_personas()

    return app
