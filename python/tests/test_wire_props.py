import json

from hypothesis import given, strategies as st

from p2plab.wire import Message, decode_frame, encode_frame

# Any JSON value, nested
json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.text(),
    lambda inner: st.lists(inner) | st.dictionaries(st.text(), inner),
    max_leaves=20,
)

# Messages that look *almost* valid: these reach deeper than random bytes
message_like = st.fixed_dictionaries(
    {"type": st.text()},
    optional={"from": json_values, "id": json_values, "payload": json_values},
)

HANDLED = (ValueError, KeyError)   # what the node's read loop catches


@given(st.binary(max_size=2000))
def test_random_bytes_fail_cleanly(body):
    try:
        Message.from_json(body)
    except HANDLED:
        pass


@given(json_values | message_like)
def test_any_json_fails_cleanly(value):
    try:
        Message.from_json(json.dumps(value).encode())
    except HANDLED:
        pass


@given(
    type_=st.text(),
    from_id=st.binary(min_size=32, max_size=32),
    msg_id=st.text(),
    payload=st.none() | st.dictionaries(st.text(), st.integers() | st.text()),
)
def test_valid_messages_round_trip(type_, from_id, msg_id, payload):
    m = Message(type_, from_id, msg_id, payload)
    assert decode_frame(encode_frame(m)) == m