
import asyncio
import json
import logging
import time
import uuid


class MeshWeaverClient:

    def __init__(
        self,
        host="127.0.0.1",
        port=8765,
        timeout=10
    ):

        self.host = host
        self.port = port
        self.timeout = timeout

        self.node_id = str(uuid.uuid4())

        self.reader = None
        self.writer = None

        self.connected = False

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(levelname)s - %(message)s"
        )

        self.logger = logging.getLogger("MeshWeaverClient")

    # ======================================
    # CONNECT TO SERVER
    # ======================================

    async def connect(self):

        try:

            self.reader, self.writer = await asyncio.wait_for(
                asyncio.open_connection(
                    self.host,
                    self.port
                ),
                timeout=self.timeout
            )

            self.connected = True

            self.logger.info(
                f"Connected to {self.host}:{self.port}"
            )

            return True

        except (OSError, asyncio.TimeoutError) as error:

            self.connected = False

            self.logger.error(
                f"Connection failed: {error}"
            )

            return False

    # ======================================
    # SEND REQUEST TO SERVER
    # ======================================

    async def send_request(self, request):

        if not self.connected:
            raise ConnectionError("Client is not connected")

        if not isinstance(request, dict):
            raise ValueError("Request must be a dictionary")

        try:

            message = json.dumps(request) + "\n"

            self.writer.write(
                message.encode("utf-8")
            )

            await asyncio.wait_for(
                self.writer.drain(),
                timeout=self.timeout
            )

            response = await asyncio.wait_for(
                self.reader.readline(),
                timeout=self.timeout
            )

            if not response:
                raise ConnectionError("Server disconnected")

            if len(response) > 1024 * 1024:
                raise ValueError("Response too large")

            return json.loads(
                response.decode("utf-8")
            )

        except (
            OSError,
            asyncio.TimeoutError,
            ConnectionError,
            json.JSONDecodeError,
            UnicodeDecodeError
        ):

            self.connected = False

            self.logger.exception(
                "Communication with server failed"
            )

            raise

    # ======================================
    # PING SERVER
    # ======================================

    async def ping(self):

        response = await self.send_request({
            "operation": "ping"
        })

        self.logger.info(
            f"Server response: {response}"
        )

        return response

    # ======================================
    # REGISTER PEER
    # ======================================

    async def register_peer(
        self,
        node_id=None,
        host=None,
        port=None
    ):

        request = {
            "operation": "register_peer",
            "node_id": node_id or self.node_id,
            "host": host or self.host,
            "port": port or self.port
        }

        response = await self.send_request(request)

        self.logger.info(
            f"Peer registration: {response}"
        )

        return response

    # ======================================
    # DISCOVER PEERS
    # ======================================

    async def get_peers(self):

        response = await self.send_request({
            "operation": "get_peers"
        })

        return response.get("peers", {})

    # ======================================
    # SEND HEARTBEAT
    # ======================================

    async def heartbeat(self):

        response = await self.send_request({
            "operation": "heartbeat",
            "node_id": self.node_id
        })

        return response

    # ======================================
    # SHARE CPU AND RAM METRICS
    # ======================================

    async def update_metrics(
        self,
        cpu=0,
        ram=0
    ):

        request = {
            "operation": "update_metrics",
            "node_id": self.node_id,
            "metrics": {
                "cpu": cpu,
                "ram": ram
            }
        }

        response = await self.send_request(request)

        return response

    # ======================================
    # GET NETWORK METRICS
    # ======================================

    async def get_metrics(self):

        response = await self.send_request({
            "operation": "get_metrics"
        })

        return response.get("metrics", {})

    # ======================================
    # SUBMIT TASK
    # ======================================

    async def submit_task(
        self,
        task_type,
        payload
    ):

        request = {
            "operation": "submit_task",
            "task_type": task_type,
            "payload": payload
        }

        response = await self.send_request(request)

        self.logger.info(
            f"Task submitted: {response}"
        )

        return response

    # ======================================
    # CLAIM AND COMPLETE TASKS
    # ======================================

    async def claim_task(self):
        response = await self.send_request({
            "operation": "claim_task"
        })

        return response

    async def complete_task(self, task_id, result=None):
        request = {
            "operation": "complete_task",
            "task_id": task_id
        }

        if result is not None:
            request["result"] = result

        return await self.send_request(request)

    # ======================================
    # CHECK QUEUE STATUS
    # ======================================

    async def queue_status(self):

        response = await self.send_request({
            "operation": "queue_status"
        })

        return response

    # ======================================
    # AUTOMATIC HEARTBEAT
    # ======================================

    async def heartbeat_loop(self, interval=5):

        while self.connected:

            try:

                await self.heartbeat()

                self.logger.info(
                    "Heartbeat sent successfully"
                )

            except Exception:

                self.logger.warning(
                    "Heartbeat failed"
                )

                break

            await asyncio.sleep(interval)

    # ======================================
    # DISCONNECT
    # ======================================

    async def disconnect(self):

        self.connected = False

        if self.writer:

            self.writer.close()

            try:
                await self.writer.wait_closed()
            except OSError:
                pass

            self.writer = None
            self.reader = None

        self.logger.info("Disconnected from server")


# ==========================================
# CLIENT TEST PROGRAM
# ==========================================

async def main():

    client = MeshWeaverClient(
        host="127.0.0.1",
        port=8765
    )

    try:

        # Connect to server

        connected = await client.connect()

        if not connected:
            print("Unable to connect to MeshWeaver server")
            return

        # Test server ping

        print("\n1. Testing server connection")

        response = await client.ping()

        print(response)

        # Register peer

        print("\n2. Registering peer")

        response = await client.register_peer(
            node_id=client.node_id,
            host="127.0.0.1",
            port=8765
        )

        print(response)

        # Get peers

        print("\n3. Discovering peers")

        peers = await client.get_peers()

        print(peers)

        # Send heartbeat

        print("\n4. Sending heartbeat")

        response = await client.heartbeat()

        print(response)

        # Update metrics

        print("\n5. Updating node metrics")

        response = await client.update_metrics(
            cpu=25,
            ram=40
        )

        print(response)

        # Get metrics

        print("\n6. Getting network metrics")

        metrics = await client.get_metrics()

        print(metrics)

        # Submit task

        print("\n7. Submitting task")

        response = await client.submit_task(
            task_type="addition",
            payload={
                "numbers": [10, 20, 30]
            }
        )

        print(response)

        # Check queue

        print("\n8. Checking queue")

        response = await client.queue_status()

        print(response)

    except Exception as error:

        print("Client error:", error)

    finally:

        await client.disconnect()


if __name__ == "__main__":

    asyncio.run(main())
