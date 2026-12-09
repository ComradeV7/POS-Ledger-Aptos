"""Kill and restart a compose service through the Docker Engine API (the socket is mounted in).

No docker CLI is needed inside the harness container."""
import json
import os

import httpx

SOCKET = "/var/run/docker.sock"


class Docker:
    def __init__(self):
        self.client = httpx.Client(transport=httpx.HTTPTransport(uds=SOCKET), base_url="http://docker", timeout=60)

    @staticmethod
    def available() -> bool:
        return os.path.exists(SOCKET)

    def _container(self, service: str) -> str:
        filters = json.dumps({"label": [f"com.docker.compose.service={service}"]})
        found = self.client.get("/containers/json", params={"all": "true", "filters": filters}).json()
        if not found:
            raise RuntimeError(f"no container for service {service}")
        return found[0]["Id"]

    def kill(self, service: str) -> None:
        """SIGKILL: no graceful shutdown, in-flight requests just die."""
        self.client.post(f"/containers/{self._container(service)}/kill").raise_for_status()

    def start(self, service: str) -> None:
        self.client.post(f"/containers/{self._container(service)}/start").raise_for_status()
