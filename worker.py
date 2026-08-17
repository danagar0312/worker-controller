"""Temporal worker managed by the temporal-worker-controller.

The controller injects these environment variables into the pod:
  TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE, TEMPORAL_DEPLOYMENT_NAME,
  TEMPORAL_WORKER_BUILD_ID, TEMPORAL_API_KEY
This worker reads them to connect to Temporal Cloud and enable worker versioning.
"""

import asyncio
import logging
import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from temporalio.client import Client
from temporalio.common import WorkerDeploymentVersion
from temporalio.worker import Worker, WorkerDeploymentConfig

from workflows import (
    AutoGreetingWorkflow,
    GreetingWorkflow,
    PinnedGreetingWorkflow,
    say_hello,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [my-python-worker] %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("worker")


class _HealthHandler(BaseHTTPRequestHandler):
    """Serves 200 on :8080 so the WorkerDeployment readiness probe passes."""

    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args):
        pass


def _start_health_server():
    HTTPServer(("0.0.0.0", 8080), _HealthHandler).serve_forever()


async def main():
    threading.Thread(target=_start_health_server, daemon=True).start()

    address = os.environ["TEMPORAL_ADDRESS"]
    namespace = os.environ["TEMPORAL_NAMESPACE"]
    deployment_name = os.environ["TEMPORAL_DEPLOYMENT_NAME"]
    build_id = os.environ["TEMPORAL_WORKER_BUILD_ID"]
    api_key = os.environ.get("TEMPORAL_API_KEY")
    task_queue = deployment_name

    log.info(
        "Connecting: address=%s namespace=%s deployment=%s build_id=%s",
        address, namespace, deployment_name, build_id,
    )
    client = await Client.connect(
        address, namespace=namespace, api_key=api_key, tls=True
    )

    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=[GreetingWorkflow, AutoGreetingWorkflow, PinnedGreetingWorkflow],
        activities=[say_hello],
        deployment_config=WorkerDeploymentConfig(
            version=WorkerDeploymentVersion(
                deployment_name=deployment_name, build_id=build_id
            ),
            use_worker_versioning=True,
        ),
    )
    log.info("Ready: polling task queue '%s' (build %s)", task_queue, build_id)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
