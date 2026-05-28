import pytest

from resilient_agents.common.security import ReplayProtector, sign_notification, verify_notification
from resilient_agents.common.settings import Settings


SETTINGS = Settings(
    push_jwt_secret="test-secret-32-bytes-minimum-value",
    push_jwt_issuer="issuer",
    push_jwt_audience="audience",
)


def test_jwt_signature_and_replay_protection() -> None:
    payload = {"seq": 1, "statusUpdate": {"taskId": "task-1", "status": {"state": "working"}}}
    token = sign_notification(payload, task_id="task-1", seq=1, settings=SETTINGS)
    replay = ReplayProtector()

    claims = verify_notification(token, payload, replay, settings=SETTINGS)
    assert claims["sub"] == "task-1"
    assert claims["seq"] == 1

    with pytest.raises(ValueError, match="Replay detected"):
        verify_notification(token, payload, replay, settings=SETTINGS)


def test_tampered_payload_is_rejected() -> None:
    payload = {"seq": 1, "statusUpdate": {"taskId": "task-1", "status": {"state": "working"}}}
    tampered = {"seq": 1, "statusUpdate": {"taskId": "task-1", "status": {"state": "completed"}}}
    token = sign_notification(payload, task_id="task-1", seq=1, settings=SETTINGS)

    with pytest.raises(ValueError, match="hash"):
        verify_notification(token, tampered, ReplayProtector(), settings=SETTINGS)


def test_wrong_audience_is_rejected() -> None:
    payload = {"seq": 1, "statusUpdate": {"taskId": "task-1", "status": {"state": "working"}}}
    token = sign_notification(payload, task_id="task-1", seq=1, settings=SETTINGS)
    wrong_settings = Settings(
        push_jwt_secret="test-secret-32-bytes-minimum-value",
        push_jwt_issuer="issuer",
        push_jwt_audience="other-audience",
    )

    with pytest.raises(Exception):
        verify_notification(token, payload, ReplayProtector(), settings=wrong_settings)


def test_wrong_issuer_is_rejected() -> None:
    payload = {"seq": 1, "statusUpdate": {"taskId": "task-1", "status": {"state": "working"}}}
    token = sign_notification(payload, task_id="task-1", seq=1, settings=SETTINGS)
    wrong_settings = Settings(
        push_jwt_secret="test-secret-32-bytes-minimum-value",
        push_jwt_issuer="other-issuer",
        push_jwt_audience="audience",
    )

    with pytest.raises(Exception):
        verify_notification(token, payload, ReplayProtector(), settings=wrong_settings)


def test_expired_token_is_rejected() -> None:
    payload = {"seq": 1, "statusUpdate": {"taskId": "task-1", "status": {"state": "working"}}}
    token = sign_notification(payload, task_id="task-1", seq=1, settings=SETTINGS, expires_in_seconds=-1)

    with pytest.raises(Exception):
        verify_notification(token, payload, ReplayProtector(), settings=SETTINGS)
