"""Entry point for the v3 frontend Flask application."""

import os

from frontend.app import create_app

app = create_app()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    app.run(host="0.0.0.0", port=port)
