"""Broker queue constants for split process architecture."""

# Prefixes the ID of a stored file wherever a message refers to it.
FILE_SCHEME = "bbmb://"
TASK_QUEUE_NAME = "chatting.tasks.v1"

WORK_QUEUE_PREFIX = "chatting.tasks.v2."

__all__ = ["TASK_QUEUE_NAME", "WORK_QUEUE_PREFIX"]
