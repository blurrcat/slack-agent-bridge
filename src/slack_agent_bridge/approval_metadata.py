"""Sign self-contained Slack button values for one Harness connection."""

import base64
import hmac
import json
from dataclasses import dataclass
from typing import cast

from .events import ApprovalDecision

MAX_BUTTON_VALUE = 2000


@dataclass(frozen=True)
class Approval:
    session_id: str
    request_id: int | str
    decision: ApprovalDecision
    permissions_json: str | None = None


def encode_approval(key: bytes, approval: Approval) -> str:
    """Bind the request, exact decision, and any permission payload together."""
    payload = json.dumps(
        [approval.session_id, approval.request_id, approval.decision, approval.permissions_json],
        separators=(",", ":"), ensure_ascii=False,
    ).encode()
    body = base64.urlsafe_b64encode(payload)
    return body.decode("ascii") + "." + hmac.digest(key, body, "sha256").hex()


def decode_approval(key: bytes, token: str) -> Approval | None:
    """Verify the signature before decoding any metadata."""
    if len(token) > MAX_BUTTON_VALUE or not token.isascii():
        return None
    body, separator, signature = token.partition(".")
    if not separator or not hmac.compare_digest(hmac.digest(key, body.encode("ascii"), "sha256").hex(), signature):
        return None
    try:
        session_id, request_id, decision, permissions_json = json.loads(base64.urlsafe_b64decode(body))
    except (ValueError, TypeError):
        return None
    if (
        not isinstance(session_id, str)
        or not (type(request_id) is int or isinstance(request_id, str))
        or decision not in ("accept", "acceptForSession", "decline")
        or (permissions_json is not None and not isinstance(permissions_json, str))
    ):
        return None
    return Approval(session_id, request_id, cast(ApprovalDecision, decision), permissions_json)
