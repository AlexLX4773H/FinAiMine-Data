import json

import httpx

from jobrunner.pages import assistant

ASK = "/api/assistant/ask"


def test_reader_asks_with_workspace_session_and_csrf(client_as, monkeypatch):
    client = client_as("reader")
    client.cookies["finaimine_ui_session"] = "dashboard-token"
    session = client.cookies["finaimine_session"]
    requests = []
    answer = {"answer": "Stock features includes RSI. [1]", "sources": [
        {"title": "Stock features", "kind": "table", "href": "/wiki?entry=table%3Afeatures"},
    ]}
    real_client = httpx.AsyncClient

    def send(request):
        requests.append(request)
        return httpx.Response(200, json=answer)

    monkeypatch.setattr(assistant.httpx, "AsyncClient", lambda **opts: real_client(transport=httpx.MockTransport(send), **opts))
    page = client.get("/workspace-assistant")
    assert page.status_code == 200 and 'aria-current="page">Assistant' in page.text
    assert '/static/assistant.js' in page.text

    body = {"question": "What's in the stock features table?"}
    assert client.post(ASK, json=body).status_code == 403
    assert requests == []
    response = client.post(ASK, json=body, headers={"X-CSRF-Token": client.csrf})
    assert response.status_code == 200 and response.json() == answer
    assert response.headers["cache-control"] == "private, no-store"
    request, = requests
    assert request.url.path == "/api/workspace/assistant/ask"
    assert request.headers["Cookie"] == f"finaimine_session={session}"
    assert request.headers["X-FinAiMine-Session-Scope"] == "workspace"
    assert request.headers["X-FinAiMine-Expected-User"] == "reader1"
    assert json.loads(request.content) == body


def test_workspace_assistant_reports_an_offline_api(client_as, monkeypatch):
    client = client_as("reader")
    real_client = httpx.AsyncClient

    def send(request):
        raise httpx.ConnectError("Internal address", request=request)

    monkeypatch.setattr(assistant.httpx, "AsyncClient", lambda **opts: real_client(transport=httpx.MockTransport(send), **opts))
    response = client.post(ASK, json={"question": "How does ingestion work?"}, headers={"X-CSRF-Token": client.csrf})
    assert response.status_code == 503
    assert response.json()["detail"] == assistant.OFFLINE
