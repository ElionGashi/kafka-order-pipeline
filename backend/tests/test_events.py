from orderpipe.events import header, with_headers


def test_header_lookup_and_replace():
    h = [("event_id", b"e1"), ("attempt", b"1")]
    h2 = with_headers(h, attempt=2, error="boom")
    assert header(h2, "attempt") == "2"
    assert header(h2, "event_id") == "e1"
    assert header(h2, "error") == "boom"
    assert header(h2, "missing", "x") == "x"
    assert header(None, "attempt") is None
