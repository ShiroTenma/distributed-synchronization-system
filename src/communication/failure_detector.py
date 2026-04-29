import asyncio
import time

class FailureDetector:
    def __init__(self, nodes, timeout=5):
        self.nodes = nodes  # List of peer nodes
        self.timeout = timeout
        self.last_heartbeat = {node: time.time() for node in nodes}
        self.alive_nodes = set(nodes)

    async def send_heartbeat(self):
        """Periodically send heartbeats to all peer nodes."""
        while True:
            for node in self.nodes:
                # Placeholder for sending heartbeat message
                # await message_passing.send_message(node_url, {"type": "heartbeat"})
                pass
            await asyncio.sleep(2)

    async def monitor_peers(self):
        """Monitor peers and detect failures based on heartbeat timeouts."""
        while True:
            current_time = time.time()
            for node, last_time in self.last_heartbeat.items():
                if current_time - last_time > self.timeout:
                    if node in self.alive_nodes:
                        print(f"Node {node} detected as FAILED")
                        self.alive_nodes.remove(node)
                else:
                    if node not in self.alive_nodes:
                        print(f"Node {node} detected as ALIVE")
                        self.alive_nodes.add(node)
            await asyncio.sleep(1)

    def update_heartbeat(self, node_id):
        """Update the last heartbeat time for a node."""
        self.last_heartbeat[node_id] = time.time()
