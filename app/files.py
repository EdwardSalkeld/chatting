"""Files passed between handler and worker through the broker's file store.

Messages carry a bbmb:// URI. Each side keeps only private copies, because the
handler and worker run as different users.
"""

from __future__ import annotations

import os
import re
import tempfile
from dataclasses import replace
from pathlib import Path

from app.broker import BBMBQueueAdapter, FileUnavailable, TaskQueueMessage
from app.broker.constants import FILE_SCHEME
from app.models import AttachmentRef

ATTACHMENTS_DIRECTORY = ".chatting-attachments"
_WORKSPACE_ID = re.compile(r"[A-Za-z0-9_-]+\Z")


def save_attachments(
    task: TaskQueueMessage, broker: BBMBQueueAdapter, workspace_root: Path
) -> TaskQueueMessage:
    """Copy a task's stored attachments into its workspace.

    A redelivered task finds its earlier copies, even once the broker has
    expired the originals. An attachment that has gone is noted in the content
    so the task still runs.
    """
    envelope = task.envelope
    if not any(item.uri.startswith(FILE_SCHEME) for item in envelope.attachments):
        return task
    if task.work_item_id is None or not _WORKSPACE_ID.fullmatch(task.work_item_id):
        # No workspace to save into. The agent can still fetch the URI itself.
        return task
    directory = workspace_root / task.work_item_id / ATTACHMENTS_DIRECTORY
    saved: list[AttachmentRef] = []
    missing: list[str] = []
    for item in envelope.attachments:
        if not item.uri.startswith(FILE_SCHEME):
            saved.append(item)
            continue
        name = safe_name(item.name)
        path = directory / safe_name(item.uri.removeprefix(FILE_SCHEME)) / name
        if not path.is_file():
            try:
                data = broker.get_file(item.uri)
            except FileUnavailable:
                missing.append(name)
                continue
            write_private(path, data)
        saved.append(AttachmentRef(uri=path.as_uri(), name=item.name))
    content = envelope.content
    for name in missing:
        content += f"\n\n[attachment no longer available: {name}]"
    return replace(task, envelope=replace(envelope, attachments=saved, content=content))


def write_private(path: Path, data: bytes) -> None:
    """Write data so that path only ever holds the complete file."""
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".partial-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as output:
            output.write(data)
        os.replace(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise


def safe_name(name: str | None) -> str:
    """Reduce a sender-supplied name to one safe path component."""
    cleaned = re.sub(r"[\x00-\x1f\x7f/\\]", "_", name or "").strip()
    if cleaned in ("", ".", ".."):
        return "attachment"
    stem, suffix = os.path.splitext(cleaned)
    # File systems limit names to 255 bytes, not characters.
    suffix = suffix.encode()[:32].decode(errors="ignore")
    return stem.encode()[: 200 - len(suffix.encode())].decode(errors="ignore") + suffix


__all__ = ["ATTACHMENTS_DIRECTORY", "safe_name", "save_attachments", "write_private"]
