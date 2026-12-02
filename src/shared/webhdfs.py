"""
Lightweight WebHDFS helper used by Airflow DAGs, seed scripts, and verifiers.
PROTECTED FILE: Owned by team lead (@Lime-coder).
"""

from __future__ import annotations

from urllib.parse import urlparse, urlunparse
import requests

from shared.contracts import WEBHDFS_INTERNAL_URL, WEBHDFS_USER


class WebHDFSClient:
    def __init__(
        self,
        base_url: str = WEBHDFS_INTERNAL_URL,
        user: str = WEBHDFS_USER,
        timeout: int = 15,
        rewrite_datanode_host: str | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.user = user
        self.timeout = timeout
        self.rewrite_datanode_host = rewrite_datanode_host

    def _url(self, hdfs_path: str) -> str:
        clean = "/" + hdfs_path.lstrip("/")
        return f"{self.base_url}/webhdfs/v1{clean}"

    def _fix_redirect(self, location: str) -> str:
        if not self.rewrite_datanode_host:
            return location
        parsed = urlparse(location)
        port = f":{parsed.port}" if parsed.port else ""
        netloc = f"{self.rewrite_datanode_host}{port}"
        return urlunparse(parsed._replace(netloc=netloc))

    def mkdirs(self, hdfs_path: str) -> bool:
        resp = requests.put(
            self._url(hdfs_path),
            params={"op": "MKDIRS", "user.name": self.user},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        return bool(resp.json().get("boolean", False))

    def list_status(self, hdfs_path: str) -> list[dict]:
        resp = requests.get(
            self._url(hdfs_path),
            params={"op": "LISTSTATUS", "user.name": self.user},
            timeout=self.timeout,
        )
        if resp.status_code == 404:
            return []
        resp.raise_for_status()
        return resp.json().get("FileStatuses", {}).get("FileStatus", [])

    def read_text(self, hdfs_path: str) -> str:
        resp = requests.get(
            self._url(hdfs_path),
            params={"op": "OPEN", "user.name": self.user},
            allow_redirects=False,
            timeout=self.timeout,
        )
        if resp.status_code in (301, 302, 307, 308):
            target = self._fix_redirect(resp.headers["Location"])
            data_resp = requests.get(target, timeout=self.timeout)
            data_resp.raise_for_status()
            return data_resp.text
        resp.raise_for_status()
        return resp.text

    def write_text(self, hdfs_path: str, content: str, overwrite: bool = True) -> None:
        resp = requests.put(
            self._url(hdfs_path),
            params={
                "op": "CREATE",
                "overwrite": "true" if overwrite else "false",
                "user.name": self.user,
            },
            allow_redirects=False,
            timeout=self.timeout,
        )
        if resp.status_code not in (301, 302, 307, 308):
            resp.raise_for_status()
            return
        target = self._fix_redirect(resp.headers["Location"])
        put_resp = requests.put(
            target,
            data=content.encode("utf-8"),
            headers={"Content-Type": "application/octet-stream"},
            timeout=self.timeout,
        )
        put_resp.raise_for_status()
