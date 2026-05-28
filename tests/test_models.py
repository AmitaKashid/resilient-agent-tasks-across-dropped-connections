import pytest
from pydantic import ValidationError

from resilient_agents.common.models import Message, StreamResponse, TextPart


def test_stream_response_requires_exactly_one_payload() -> None:
    with pytest.raises(ValidationError):
        StreamResponse()


def test_message_text_extracts_text_parts() -> None:
    message = Message(role="user", parts=[TextPart(text="hello"), TextPart(text="world")])
    assert message.text() == "hello\nworld"
