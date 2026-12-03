import httpx
import pytest

from weibo_hot_hub.hourly import validate_report
from weibo_hot_hub.weibo import ParseError, collect_mobile_search_pages, retry_transient


def page_payload(mid="123", *, long=False):
    return {"ok": 1, "data": {"cards": [{"card_type": 9, "mblog": {
        "id": mid, "text": "card body", "isLongText": long, "reposts_count": 0,
    }}]}}


def test_retry_repeats_only_the_failed_page(monkeypatch):
    calls = []

    def respond(request):
        calls.append(request.url.params["page"])
        if len(calls) == 1:
            raise httpx.ReadTimeout("temporary", request=request)
        if len(calls) == 2:
            return httpx.Response(503)
        return httpx.Response(200, json=page_payload())

    monkeypatch.setattr("weibo_hot_hub.weibo._sleep_with_jitter", lambda *_: None)
    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        [page] = retry_transient(lambda: collect_mobile_search_pages(
            http, "#topic#", pages=1, start_page=4, attempts=1, verify_login=False,
        ))
    assert calls == ["4", "4", "4"]
    assert page[0].mid == "123"
    assert page[0].engagement["reposts_count"] == 0
    assert page[0].engagement["views_count"] is None


@pytest.mark.parametrize("status", [401, 403, 429])
def test_login_and_throttling_are_not_retried(monkeypatch, status):
    calls = []

    def respond(request):
        calls.append(request.url.params["page"])
        return httpx.Response(status)

    monkeypatch.setattr("weibo_hot_hub.weibo._sleep_with_jitter", lambda *_: None)
    with httpx.Client(transport=httpx.MockTransport(respond)) as http, pytest.raises(ParseError, match=str(status)):
        retry_transient(lambda: collect_mobile_search_pages(
            http, "#topic#", pages=1, start_page=5, attempts=1, verify_login=False,
        ))
    assert calls == ["5"]


def test_failed_long_text_detail_keeps_the_search_card(monkeypatch):
    def respond(request):
        if request.url.path == "/detail/123":
            return httpx.Response(403)
        return httpx.Response(200, json=page_payload(long=True))

    monkeypatch.setattr("weibo_hot_hub.weibo._sleep_with_jitter", lambda *_: None)
    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        [page] = collect_mobile_search_pages(http, "#topic#", pages=1, attempts=1, verify_login=False)
    assert page[0].body == "card body"
    assert page[0].engagement["reposts_count"] == 0


def test_cloud_enrichment_marks_unfinished_topics_degraded():
    assert validate_report({
        "collection": "enrichment", "selected_count": 10,
        "summary": {"metrics_saved": 9, "ai_saved": 8, "ai_refused": 1},
    }) == ["metrics=90%", "ai=90%"]
