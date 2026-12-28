"""
discovery.py - Jellyfin/Emby UDP Autodiscovery Service (Port 7359)
"""

import asyncio
import json
import logging

logger = logging.getLogger("discovery")


class JellyfinDiscoveryProtocol(asyncio.DatagramProtocol):
    def __init__(self, get_broadcast_url, get_server_id, get_server_name):
        self.get_broadcast_url = get_broadcast_url
        self.get_server_id = get_server_id
        self.get_server_name = get_server_name
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data: bytes, addr):
        try:
            msg = data.decode("utf-8", "ignore").lower()
            if ("jellyfinserver" in msg or "embyserver" in msg) and self.transport:
                srv_id = str(self.get_server_id() or "").replace("-", "")
                dynamic_payload = json.dumps({
                    "Address": self.get_broadcast_url(),
                    "Id": srv_id,
                    "Name": self.get_server_name()
                }).encode("utf-8")
                self.transport.sendto(dynamic_payload, addr)
        except Exception as e:
            logger.debug(f"[DISCOVERY] Error responding to {addr}: {e}")


async def start_discovery_server(get_broadcast_url, get_server_id, get_server_name, port: int = 7359):
    """
    Spawns the UDP discovery listener on the specified port.
    Returns the datagram transport for clean shutdown.
    """
    loop = asyncio.get_running_loop()
    try:
        transport, _ = await loop.create_datagram_endpoint(
            lambda: JellyfinDiscoveryProtocol(get_broadcast_url, get_server_id, get_server_name),
            local_addr=("0.0.0.0", port),
            allow_broadcast=True
        )
        print(f"[DISCOVERY] Listening on UDP {port}")
        return transport
    except Exception as ex:
        print(f"[DISCOVERY WARN] Could not bind UDP {port}: {ex}")
        return None