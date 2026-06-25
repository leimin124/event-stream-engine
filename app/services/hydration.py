import os
from typing import Any

from app.services.message_processor import process_message


def build_result_header(
    message_type: str,
    correlation_id: str,
    major_version: str,
    producer_name: str,
    extra_headers: list = None,
) -> list:
    headers = [
        (b"messageType", message_type.encode()),
        (b"correlationId", correlation_id.encode()),
        (b"majorVersion", major_version.encode()),
        (b"producer", producer_name.encode()),
    ]
    if extra_headers:
        headers.extend(extra_headers)
    return headers


def run_hydration_loop(
    consumer: Any,
    producer: Any,
    process_logger: Any,
    stream_topic: str,
    message_versions: list[str],
    producer_name: str,
    error_topic: str,
    error_producer: Any,
):
    """
    Runs the hydration loop:
    - Polls hydration topic with a timeout.
    - Processes only messages carrying hydration=true headers.
    - Exits after configured idle period with no messages.
    """
    poll_timeout_ms = int(os.getenv("HYDRATION_POLL_TIMEOUT_MS", "3000"))
    max_idle_polls = int(os.getenv("HYDRATION_MAX_IDLE_POLLS", "5"))
    idle_polls = 0

    process_logger.logger.info(
        f"Hydration loop started: poll_timeout_ms={poll_timeout_ms}, max_idle_polls={max_idle_polls}, "
        f"stream_topic={stream_topic}"
    )

    while True:
        records = consumer.poll(timeout_ms=poll_timeout_ms)
        if not records:
            idle_polls += 1
            process_logger.logger.debug(
                f"Hydration poll returned no records (idle_polls={idle_polls})"
            )
            if idle_polls >= max_idle_polls:
                process_logger.logger.info(
                    "Hydration: no messages for configured idle period, exiting hydration loop."
                )
                break
            continue

        idle_polls = 0
        for msg in records:
            headers = dict(msg.headers)
            # Check hydration header
            raw_flag = headers.get(b"hydration")
            if raw_flag is None or raw_flag.decode("utf-8").lower() != "true":
                process_logger.logger.info(
                    "Skipping message without hydration=true header"
                )
                continue

            try:
                process_logger.start_cycle()

                # Extract header parameters
                correlation_id = headers.get(b"correlationId", b"unknown").decode(
                    "utf-8"
                )
                message_type = headers.get(b"messageType", b"unknown").decode("utf-8")
                major_version = headers.get(b"majorVersion", b"3").decode("utf-8")

                # Build result header
                result_headers = build_result_header(
                    message_type,
                    correlation_id,
                    major_version,
                    producer_name,
                    extra_headers=[(b"hydration", b"true")],
                )

                # Process
                msg_value = process_message(msg, message_versions, process_logger)
                if msg_value:
                    producer.send(
                        topic=stream_topic,
                        headers=result_headers,
                        value=msg_value,
                        key=msg.key,
                    )

                process_logger.end_cycle(
                    f"Hydrated order {msg_value.get('orderRn') if msg_value else 'None'}"
                )
                consumer.commit()
            except Exception as e:
                process_logger.logger.error(
                    f"Exception Occurred in Hydration: {e}", exc_info=True
                )
                error_msg = {
                    "app_name": "Kafka-Stream-Engine-Hydration",
                    "offset": getattr(msg, "offset", 0),
                    "partition": getattr(msg, "partition", 0),
                    "original_message": getattr(msg, "value", None),
                    "error": str(e),
                }
                if error_producer and error_topic:
                    error_producer.send(
                        error_topic, value=error_msg, key=getattr(msg, "key", None)
                    )
                    error_producer.flush(timeout=2)
                process_logger.error_cycle()
                consumer.commit()  # commit offset to proceed despite error
