"""Flask application factory with security headers and CSRF protection."""

import datetime
import hashlib
import logging
import os
from urllib.parse import urlsplit

from flask import Flask, jsonify, redirect, request
from werkzeug.middleware.proxy_fix import ProxyFix

from frontend.config import Config

logger = logging.getLogger(__name__)

_OLD_DOMAINS = frozenset({"scholar-analytics.org", "www.scholar-analytics.org"})


def _s2_search_fallback():
    from author_search.config import Config as SearchConfig
    return SearchConfig.S2_SEARCH_FALLBACK and Config.DATA_SOURCE != "gs"


def _gs_live_search():
    """Whether names missing from the index can be looked up on Google Scholar."""
    from author_search.config import Config as SearchConfig
    return SearchConfig.GS_LIVE_SEARCH and Config.DATA_SOURCE == "gs"


def create_app(config=None):
    """Create and configure the Flask application."""
    app = Flask(
        __name__,
        template_folder="templates",
        static_folder="static",
    )
    app.config.from_object(Config)
    if config:
        app.config.update(config)

    # Trust Cloud Run's reverse proxy for scheme (HTTPS) and host headers.
    app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1, x_host=1)

    @app.before_request
    def redirect_old_domain():
        """Redirect scholar-analytics.org traffic to pip-score.org."""
        hostname = request.host.split(":", 1)[0].lower()
        if hostname in _OLD_DOMAINS:
            path = request.full_path.rstrip("?")
            return redirect(f"https://www.pip-score.org{path}", code=301)

    @app.before_request
    def check_csrf_origin():
        """Reject cross-site browser POST/PUT/PATCH/DELETE requests."""
        if request.method not in ("POST", "PUT", "PATCH", "DELETE"):
            return None
        fetch_site = request.headers.get("Sec-Fetch-Site", "").lower()
        if fetch_site == "cross-site":
            return jsonify({"status": "error", "message": "Cross-site request rejected"}), 403
        origin = request.headers.get("Origin", "").strip()
        if origin:
            try:
                origin_host = urlsplit(origin).netloc.lower()
            except ValueError:
                origin_host = ""
            if origin_host and origin_host != request.host.lower():
                return jsonify({"status": "error", "message": "Origin mismatch"}), 403
        return None

    @app.after_request
    def set_security_headers(response):
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        response.headers["Permissions-Policy"] = "geolocation=(), camera=(), microphone=()"
        response.headers["Content-Security-Policy"] = (
            "frame-ancestors 'none'; base-uri 'self'; object-src 'none'"
        )
        if request.is_secure:
            response.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
        return response

    @app.context_processor
    def inject_globals():
        return {
            "current_year": datetime.datetime.now().year,
            "ga_tracking_id": Config.GA_TRACKING_ID,
            "data_source": Config.DATA_SOURCE,
            "s2_search_fallback": _s2_search_fallback(),
            "gs_live_search": _gs_live_search(),
        }

    static_hashes = {}

    @app.url_defaults
    def add_static_version(endpoint, values):
        if endpoint != "static" or "v" in values or not app.static_folder:
            return
        filename = values.get("filename")
        if not filename:
            return
        if filename not in static_hashes:
            filepath = os.path.join(app.static_folder, filename)
            try:
                with open(filepath, "rb") as fh:
                    static_hashes[filename] = hashlib.sha256(fh.read()).hexdigest()[:8]
            except OSError:
                static_hashes[filename] = None
        if static_hashes[filename]:
            values["v"] = static_hashes[filename]

    from frontend.routes import register_routes

    register_routes(app)

    return app
