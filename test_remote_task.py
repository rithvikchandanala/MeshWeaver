
import asyncio
import json

from execution.serializer import TaskSerializer


async def send_request(port, message):
    reader, writer = await asyncio.open_connection(
        "127.0.0.1", port
    )

    try:
        writer.write(
            (json.dumps(message) + "\n").encode("utf-8")
        )
        await writer.drain()

        response = await asyncio.wait_for(
            reader.readline(), timeout=5
        )

        return json.loads(response.decode("utf-8"))

    finally:
        writer.close()
        await writer.wait_closed()


async def main():
    serializer = TaskSerializer()

    task = serializer.create_task(
        task_type="addition",
        payload={"a": 10, "b": 20},
        sender_id="meshweaver-test",
        priority=5,
        timeout=10
    )

    task_id = task["task_id"]

    print("Submitting task to Node 2...")

    response = await send_request(
        9001,
        {
            "operation": "submit_task",
            "task": task
        }
    )

    print("Submission response:", response)

    if response.get("status") != "success":
        print("Task submission failed.")
        return

    print("Task ID:", task_id)

    for attempt in range(30):
        status_response = await send_request(
            9001,
            {
                "operation": "get_task_status",
                "task_id": task_id
            }
        )

        print("Task status:", status_response)

        result_response = await send_request(
            9001,
            {
                "operation": "get_task_result",
                "task_id": task_id
            }
        )

        result = result_response.get("result")

        if result is not None:
            print("\nTask completed!")
            print("Final result:", result)
            return

        await asyncio.sleep(0.2)

    print("Task did not produce a result within the test period.")


if __name__ == "__main__":
    asyncio.run(main())
