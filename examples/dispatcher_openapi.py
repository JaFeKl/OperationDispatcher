from __future__ import annotations

import asyncio
from typing import Optional
from datetime import datetime
import logging
from uuid import UUID

from flask import Flask, jsonify
from flasgger import Swagger
from pydantic import BaseModel

from operation_dispatcher import (
    BrowserEventVisualizer,
    DispatchEvent,
    EventType,
    History,
    OperationDispatcher,
    OperationDispatcherOpenAPI,
    Operation,
)
from operation_dispatcher import SimulatedOperationRunner
from operation_dispatcher.runtime_controller import OperationDispatcherRuntimeController


class MyOperationPayload(BaseModel):
    name: str
    task: str
    run_seconds: float


class DemoDispatcherService:
    def __init__(self, host: str, logger: logging.Logger | None = None) -> None:
        self._logger = logger or logging.getLogger(__name__)
        self.host = host

        self.operation_dispatcher = OperationDispatcher(
            resource_id="robot-1",
            start_paused=True,
            on_request_callback=self._on_request,
            on_notification_callback=self._on_notification,
            on_history_callback=self._on_history,
            logger=logger,
        )
        self._runtime_controller = OperationDispatcherRuntimeController(
            self.operation_dispatcher
        )

        self._visualizer = BrowserEventVisualizer(
            host=host,
            port=8765,
            operation_dispatcher=self.operation_dispatcher,
        )
        self._visualizer.start()
        self._logger.info("Event visualizer available at http://{}:8765".format(host))

        self._simulated_runner = SimulatedOperationRunner(
            on_complete=self._on_completed,
            logger=logger,
        )

    def _on_request(self, event: DispatchEvent) -> bool | None:
        """Request callback for all dispatcher events."""
        self._visualizer.on_request(event)
        self._logger.info(
            f"Received request {event.event_type} for operation_id {event.operation_id}"
        )

        operation = self.operation_dispatcher.get_operation(event.operation_id)
        if operation is None:
            self._logger.warning(
                f"received request event for unknown operation_id {event.operation_id}"
            )
            return None

        if event.event_type is EventType.OPERATION_START_REQUESTED:
            return self._simulated_runner.start(
                operation_id=operation.id,
                run_seconds=float(operation.payload.get("run_seconds", 5.0)),
            )
        if event.event_type is EventType.OPERATION_CANCEL_REQUESTED:
            return self._simulated_runner.cancel(operation_id=operation.id)

        if event.event_type is EventType.OPERATION_COMPLETE_REQUESTED:
            # Applies to either requested outcome (SUCCESS or FAILURE). Stop the
            # simulated work before approval; the dispatcher records the result.
            self._logger.info(
                "Requested completion outcome: %s", event.meta_data["outcome"]
            )
            return self._simulated_runner.cancel(operation_id=operation.id)

        if event.event_type is EventType.OPERATION_PAUSE_REQUESTED:
            return self._simulated_runner.pause(operation_id=operation.id)

        if event.event_type is EventType.OPERATION_RESUME_REQUESTED:
            return self._simulated_runner.resume(operation_id=operation.id)

        return None

    def _on_notification(self, event: DispatchEvent) -> None:
        self._logger.info(
            f"Received notification event {event.event_type} for operation_id {event.operation_id}"
        )
        self._visualizer.on_notification(event)

    def _on_history(
        self,
        from_time: Optional[datetime],
        to_time: Optional[datetime],
        resolve_operations: bool,
        limit: Optional[int],
        in_memory_history: History | None,
    ) -> History | None:
        print(
            "History callback called with "
            f"from_time={from_time}, to_time={to_time}, "
            f"resolve_operations={resolve_operations}, limit={limit}, "
            f"in_memory_events={len(in_memory_history.events) if in_memory_history else 0}"
        )
        return None

    def _on_completed(self, operation_id: UUID) -> None:
        """Callback for simulated operation completion. This should be called when an operation is completed by the simulated runner."""
        self.operation_dispatcher.complete_operation(operation_id)

    def create_app(self) -> Flask:
        app = Flask(__name__, static_url_path="/app_static")

        operation_dispatcher_api = OperationDispatcherOpenAPI(
            self.operation_dispatcher,
            default_operation_payload=MyOperationPayload(
                name="default_operation", task="default_task", run_seconds=5.0
            ).model_dump(),
        )

        swagger_template = {
            "swagger": "2.0",
            "info": {
                "title": "Operation Dispatcher API",
                "version": "1.0.0",
                "description": "Example Flask API exposing operation dispatcher endpoints.",
            },
            "definitions": operation_dispatcher_api.get_openapi_definitions(),
        }
        swagger_config = {
            "headers": [],
            "specs": [
                {
                    "endpoint": "openapi",
                    "route": "/openapi.json",
                    "rule_filter": lambda rule: True,
                    "model_filter": lambda tag: True,
                }
            ],
            "swagger_ui": True,
            "specs_route": "/",
            "static_url_path": "/flasgger_static",
        }
        Swagger(app, template=swagger_template, config=swagger_config)

        @app.get("/")
        def root() -> tuple:
            return (
                jsonify(
                    {
                        "message": "Welcome to the Operation Dispatcher Demo API! Visit /docs/ for API documentation."
                    }
                ),
                200,
            )

        operation_dispatcher_api.register_default_endpoints(app)

        return app

    async def run_demo(self) -> None:
        self.operation_dispatcher.add_operation(
            Operation(
                payload=MyOperationPayload(
                    name="my_operation_1",
                    task="pickup",
                    run_seconds=10.0,
                ).model_dump(),
                job_id="job-1",
                resource_id="robot-1",
                priority=0,
            )
        )
        self.operation_dispatcher.add_operation(
            Operation(
                payload=MyOperationPayload(
                    name="my_operation_2",
                    task="dropoff",
                    run_seconds=8.0,
                ).model_dump(),
                job_id="job-1",
                resource_id="robot-1",
                priority=0,
            )
        )
        self._runtime_controller.start()
        app = self.create_app()
        app.run(host=self.host, port=8002, debug=False, use_reloader=False)

    def shutdown(self) -> None:
        self._simulated_runner.cancel()
        self._runtime_controller.stop()
        self._visualizer.stop()


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger(__name__)
    demo_dispatcher = DemoDispatcherService(host="localhost", logger=logger)
    try:
        asyncio.run(demo_dispatcher.run_demo())
    finally:
        demo_dispatcher.shutdown()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
