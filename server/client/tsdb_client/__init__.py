"""金融数据服务的 Python 客户端（只依赖标准库）。

    from tsdb_client import Client
    c = Client("https://10.166.0.106:8090", token="tsdb_...", verify=False)
    c.catalog()
    path = c.export("cn_stock/daily", codes=["600000.SH"], start="2024-01-01", end="2024-12-31", dest="./data")
"""
from __future__ import annotations

import hashlib
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

__all__ = ["Client", "ExportError"]
__version__ = "0.1.0"


class ExportError(RuntimeError):
    pass


class Client:
    def __init__(self, base_url: str | None = None, token: str | None = None,
                 verify: bool | str = True, timeout: float = 60, proxy: str | None = None):
        """
        base_url: 服务地址，默认读环境变量 TSDB_URL
        token:    API token（网页「我的账户」里创建），默认读环境变量 TSDB_TOKEN
        verify:   True 校验证书；False 不校验（内网自签名证书）；或传根证书路径（从 /ca.crt 下载）
        proxy:    默认直连（忽略 HTTP(S)_PROXY 环境变量，内网服务一般不该走代理）；需要时传 "http://host:port"
        """
        self.base = (base_url or os.environ.get("TSDB_URL", "")).rstrip("/")
        self.token = token or os.environ.get("TSDB_TOKEN", "")
        if not self.base or not self.token:
            raise ValueError("需要 base_url 和 token（或环境变量 TSDB_URL / TSDB_TOKEN）")
        if verify is False:
            self._ctx = ssl._create_unverified_context()
        elif isinstance(verify, str):
            self._ctx = ssl.create_default_context(cafile=verify)
        else:
            self._ctx = ssl.create_default_context()
        self.timeout = timeout
        proxies = {"http": proxy, "https": proxy} if proxy else {}
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler(proxies),
                                                   urllib.request.HTTPSHandler(context=self._ctx))

    # ------------------------------------------------------------ 底层
    def _req(self, method: str, path: str, body=None, headers=None):
        data = json.dumps(body).encode() if body is not None else None
        h = {"Authorization": f"Bearer {self.token}", "Accept": "application/json"}
        if data is not None:
            h["Content-Type"] = "application/json"
        h.update(headers or {})
        return urllib.request.Request(self.base + path, data=data, method=method, headers=h)

    def _json(self, method: str, path: str, body=None):
        try:
            with self._opener.open(self._req(method, path, body), timeout=self.timeout) as r:
                return json.loads(r.read() or b"null")
        except urllib.error.HTTPError as e:
            try:
                detail = json.loads(e.read()).get("detail")
            except Exception:  # noqa: BLE001
                detail = e.reason
            raise ExportError(f"HTTP {e.code}: {detail}") from None

    # ------------------------------------------------------------ 目录
    def me(self) -> dict:
        return self._json("GET", "/api/me")

    def catalog(self) -> list[dict]:
        """我能访问的数据集列表。"""
        return self._json("GET", "/api/catalog")

    def dataset(self, name: str) -> dict:
        """单个数据集：字段说明、覆盖区间、文件分区。"""
        return self._json("GET", f"/api/catalog/{name}")

    # ------------------------------------------------------------ 导出
    @staticmethod
    def _body(dataset, codes, start, end, fields, split) -> dict:
        if isinstance(codes, str) and codes != "*":
            codes = [codes]
        return {"dataset": dataset, "codes": codes if codes else "*", "start": start, "end": end,
                "fields": fields, "split": split}

    def estimate(self, dataset: str, codes=None, start=None, end=None, fields=None, split="none") -> dict:
        return self._json("POST", "/api/estimate", self._body(dataset, codes, start, end, fields, split))

    def submit(self, dataset: str, codes=None, start=None, end=None, fields=None, split="none") -> dict:
        return self._json("POST", "/api/jobs", self._body(dataset, codes, start, end, fields, split))

    def job(self, job_id: str) -> dict:
        return self._json("GET", f"/api/jobs/{job_id}")

    def jobs(self) -> list[dict]:
        return self._json("GET", "/api/jobs")

    def cancel(self, job_id: str) -> dict:
        return self._json("DELETE", f"/api/jobs/{job_id}")

    def wait(self, job_id: str, poll: float = 2, timeout: float | None = None, verbose: bool = True) -> dict:
        t0 = time.time()
        last = None
        while True:
            j = self.job(job_id)
            if verbose and j["status"] != last:
                print(f"[{job_id}] {j['status']}", file=sys.stderr)
                last = j["status"]
            if j["status"] == "done":
                return j
            if j["status"] in ("failed", "cancelled", "expired"):
                raise ExportError(f"任务 {job_id} {j['status']}: {j.get('error') or ''}")
            if timeout and time.time() - t0 > timeout:
                raise TimeoutError(f"任务 {job_id} 等待超时")
            time.sleep(poll)

    def download(self, job: dict, dest: str | os.PathLike = ".", verbose: bool = True) -> list[Path]:
        """断点续传下载任务的全部文件，并校验 sha256。"""
        dest = Path(dest)
        dest.mkdir(parents=True, exist_ok=True)
        out = []
        for f, url in zip(job["files"], job["urls"]):
            path = dest / f["name"]
            part = path.with_name(path.name + ".part")
            for attempt in range(5):
                have = part.stat().st_size if part.exists() else 0
                if have >= f["bytes"]:
                    break
                headers = {"Range": f"bytes={have}-"} if have else {}
                try:
                    with self._opener.open(self._req("GET", url, headers=headers), timeout=self.timeout) as r:
                        mode = "ab" if have and r.status == 206 else "wb"
                        with part.open(mode) as fh:
                            while chunk := r.read(1 << 20):
                                fh.write(chunk)
                except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                    if attempt == 4:
                        raise ExportError(f"下载失败：{e}") from None
                    time.sleep(2 * (attempt + 1))
            h = hashlib.sha256()
            with part.open("rb") as fh:
                for chunk in iter(lambda: fh.read(4 << 20), b""):
                    h.update(chunk)
            if h.hexdigest() != f["sha256"]:
                part.unlink()
                raise ExportError(f"{f['name']} 校验失败，请重新下载")
            part.replace(path)
            if verbose:
                print(f"已下载 {path}（{f['bytes'] / 1e6:.1f} MB，{f['rows']:,} 行）", file=sys.stderr)
            out.append(path)
        return out

    def export(self, dataset: str, codes=None, start=None, end=None, fields=None, split="none",
               dest: str | os.PathLike = ".", verbose: bool = True) -> Path | list[Path]:
        """提交 → 等待 → 下载。返回文件路径（多个文件时返回列表）。"""
        j = self.submit(dataset, codes, start, end, fields, split)
        j = self.wait(j["id"], verbose=verbose)
        paths = self.download(j, dest, verbose=verbose)
        return paths[0] if len(paths) == 1 else paths
