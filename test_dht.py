
import asyncio

from discovery.kademlia import KademliaNode


async def main():

    node1 = KademliaNode(
        host="127.0.0.1",
        port=11000
    )

    node2 = KademliaNode(
        host="127.0.0.1",
        port=11001
    )

    try:
        print("Starting DHT nodes...", flush=True)

        await node1.start()
        print("Node 1 started on port 11000", flush=True)

        await node2.start()
        print("Node 2 started on port 11001", flush=True)

        print("\nConnecting Node 2 to Node 1...", flush=True)

        connected = await node2.bootstrap(
            "127.0.0.1",
            11000
        )

        print("Bootstrap result:", connected, flush=True)

        await asyncio.sleep(1)

        key = "meshweaver-test-key"
        value = "Hello from MeshWeaver Node 1!"

        print("\nStoring data...", flush=True)

        stored = await node1.store(key, value)

        print("Store result:", stored, flush=True)

        print("\nRetrieving data...", flush=True)

        retrieved = await node2.find_value(key)

        print("Retrieved value:", retrieved, flush=True)

        if retrieved == value:
            print("\nSUCCESS: DHT test passed!", flush=True)
        else:
            print("\nDHT retrieval did not return the expected value.", flush=True)

    finally:
        print("\nStopping DHT nodes...", flush=True)

        await node2.stop()
        await node1.stop()

        print("Test completed.", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
