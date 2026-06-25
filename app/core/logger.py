import datetime as dt
import json
import logging
import sys
import uuid
from typing import Any

from prometheus_client import Counter


class DispatchingFormatter(logging.Formatter):
    def __init__(self, formatters, default_formatter):
        self._formatters = formatters
        self._default_formatter = default_formatter

    def format(self, record):
        formatter = self._formatters.get(record.name, self._default_formatter)
        return formatter.format(record)


class CustomFilter(logging.Filter):
    def __init__(self):
        super().__init__()
        self.corr_id: Any = None
        self.cycle_time_flag = False
        self.cycle_time: str | None = None

    def set_corr_id(self, correlation_id):
        self.corr_id = correlation_id

    def set_cycle_time(self, cycle_time: str):
        self.cycle_time_flag = True
        self.cycle_time = cycle_time

    def reset_cycle_time(self):
        self.cycle_time_flag = False
        self.cycle_time = None

    def filter(self, record):
        if isinstance(self.corr_id, dict):
            record.correlation_id = json.dumps(self.corr_id)
        elif self.corr_id:
            record.correlation_id = json.dumps({"Id": str(self.corr_id)})
        else:
            record.correlation_id = json.dumps({"Id": "None"})

        record.local_time = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S,%f")[:-3]
        if self.cycle_time_flag:
            record.cycle_time = self.cycle_time
        else:
            record.cycle_time = "N/A"
        return True


# Global Prometheus metric tracker
_APP_ERROR_COUNTER = None


class CommonLogger:
    """
    A custom logger structured similarly to the original project's commonLogger,
    but customized for the generic order stream pipeline.
    """

    def __init__(self, process_name: str):
        global _APP_ERROR_COUNTER
        self.process_name = process_name
        self.correlation_id = uuid.uuid4()

        # prometheus error counter
        self.prometheus_process_name = process_name.replace("-", "_")
        if _APP_ERROR_COUNTER is None:
            _APP_ERROR_COUNTER = Counter(
                "stream_engine_app_error_total",
                "Total app errors",
                labelnames=["process_name"],
            )
        self.prometheus_error_counter = _APP_ERROR_COUNTER
        self.prometheus_error_counter.labels(process_name=self.prometheus_process_name)

        log_level = logging.INFO

        log_handler = logging.StreamHandler(sys.stdout)

        log_formatter = logging.Formatter(
            '{"timestamp":"%(asctime)s","correlation-id": %(correlation_id)s, "meta-data": '
            '{ "local_time":"%(local_time)s", "process-name": "%(name)s" , "message-type": "%(levelname)s" '
            '}, "message": "%(message)s" }'
        )

        log_formatter_end_cycle = logging.Formatter(
            '{"timestamp":"%(asctime)s","correlation-id": %(correlation_id)s, "meta-data": '
            '{ "local_time":"%(local_time)s", "process-name": "%(name)s" , "message-type": "%(levelname)s",'
            '"cycle-execution-time-in-secs":"%(cycle_time)s" '
            '}, "message": "%(message)s" }'
        )

        log_handler.setFormatter(
            DispatchingFormatter(
                {
                    f"{self.process_name}": log_formatter,
                    f"{self.process_name}_end_cycle": log_formatter_end_cycle,
                },
                logging.Formatter("%(message)s"),
            )
        )

        log_handler.setLevel(log_level)

        self.logger = logging.getLogger(f"{self.process_name}")
        self._logger_end_cycle = logging.getLogger(f"{self.process_name}_end_cycle")

        self.filter = CustomFilter()
        self.filter.set_corr_id(self.correlation_id)
        log_handler.addFilter(self.filter)

        # Config logging
        self.logger.handlers.clear()
        self.logger.propagate = False
        self.logger.addHandler(log_handler)
        self.logger.setLevel(log_level)

        self._logger_end_cycle.handlers.clear()
        self._logger_end_cycle.propagate = False
        self._logger_end_cycle.addHandler(log_handler)
        self._logger_end_cycle.setLevel(log_level)

        self.cycle_start_time = None
        self.cycle_end_time = None
        self.cycle_time = 0.0

    def set_correlation_id(self, correlation_id):
        self.filter.set_corr_id(correlation_id)

    def start_cycle(self):
        self.cycle_start_time = dt.datetime.now()

    def compute_cycle_time(self):
        if self.cycle_start_time:
            self.cycle_end_time = dt.datetime.now()
            self.cycle_time = (
                self.cycle_end_time - self.cycle_start_time
            ).total_seconds()
        else:
            self.cycle_time = 0.0

    def end_cycle(self, additional_message=""):
        self.compute_cycle_time()
        additional_message = (
            f"{additional_message} ; "
            if len(additional_message) > 0
            else additional_message
        )
        self.filter.set_cycle_time(cycle_time=f"{self.cycle_time:.4f}")
        self._logger_end_cycle.info(f"{additional_message}Processing Completed ;")
        self.filter.reset_cycle_time()

    def error_cycle(self, additional_message=""):
        self.compute_cycle_time()
        additional_message = (
            f"{additional_message} ; "
            if len(additional_message) > 0
            else additional_message
        )
        self.filter.set_cycle_time(cycle_time=f"{self.cycle_time:.4f}")
        self._logger_end_cycle.error(
            f"{additional_message}Error encountered during processing ;"
        )
        self.filter.reset_cycle_time()
        self.prometheus_error_counter.labels(
            process_name=self.prometheus_process_name
        ).inc()
