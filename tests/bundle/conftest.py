"""Use a loopback workspace and isolated settings for both bundles."""

import json
import os
import shutil
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

import pytest


class Workspace(BaseHTTPRequestHandler):
    def do_GET(self):
        path = self.path.partition("?")[0]
        if path == "/api/2.0/preview/scim/v2/Me":
            response = {"id": "123", "userName": "test@example.com", "active": True}
        elif path == "/api/2.0/workspace/get-status" and "/state/" not in unquote(self.path):
            response = {"object_type": "DIRECTORY"}
        else:
            # A fresh workspace has no previous deployment state.
            response = {"error_code": "RESOURCE_DOES_NOT_EXIST", "message": "Missing"}
        self.send_response(404 if "error_code" in response else 200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(response).encode())


@pytest.fixture(scope="session")
def host():
    if not shutil.which("databricks"):
        pytest.skip("Databricks CLI is required for offline bundle validation")
    with ThreadingHTTPServer(("127.0.0.1", 0), Workspace) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


@pytest.fixture
def cli_env(tmp_path, host):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("DATABRICKS_", "BUNDLE_VAR_"))}
    env.update(
        HOME=str(tmp_path),
        USERPROFILE=str(tmp_path),
        XDG_CONFIG_HOME=str(tmp_path),
        NO_PROXY="127.0.0.1",
        DATABRICKS_HOST=host,
        DATABRICKS_AUTH_TYPE="pat",
        DATABRICKS_TOKEN="fake-local-token",
        DATABRICKS_CONFIG_FILE=os.devnull,
    )
    return env
