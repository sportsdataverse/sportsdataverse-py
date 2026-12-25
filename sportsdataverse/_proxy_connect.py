"""An HTTPS proxy tunnel that names its destination in ``Host``, on every supported Python."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from requests.adapters import HTTPAdapter
from urllib3.connection import HTTPSConnection
from urllib3.connectionpool import HTTPSConnectionPool

if TYPE_CHECKING:
    from collections.abc import Mapping


class _HostTunnelConnection(HTTPSConnection):
    """An ``HTTPSConnection`` whose ``CONNECT`` carries ``Host``.

    ``http.client`` adds that header from Python 3.12 on. Before, the request goes out
    without it, and a strict proxy (ProxyBonanza) answers 502 for every URL.
    """

    def set_tunnel(
        self, host: str, port: int | None = None, headers: Mapping[str, str] | None = None, scheme: str = "http"
    ) -> None:
        """Set the tunnel's destination, adding ``Host: <host>:<port>`` unless ``headers`` has one."""
        sent = dict(headers or {})
        if not any(name.lower() == "host" for name in sent):
            name = f"[{host}]" if ":" in host and not host.startswith("[") else host
            sent["Host"] = f"{name}:{port or self.default_port}"
        super().set_tunnel(host, port=port, headers=sent, scheme=scheme)


class _HostTunnelPool(HTTPSConnectionPool):
    ConnectionCls = _HostTunnelConnection


class ProxyHostAdapter(HTTPAdapter):
    """A ``requests`` adapter whose HTTPS proxy tunnels send ``Host`` (see :class:`_HostTunnelConnection`).

    Requests without a proxy, and through a SOCKS one, are untouched.
    """

    def proxy_manager_for(self, proxy: str, **proxy_kwargs: Any) -> Any:
        """The proxy's connection manager, opening its HTTPS tunnels with ``Host``."""
        manager = super().proxy_manager_for(proxy, **proxy_kwargs)
        if not proxy.lower().startswith("socks"):
            manager.pool_classes_by_scheme = {**manager.pool_classes_by_scheme, "https": _HostTunnelPool}
        return manager
