import pytest

from common.sptrans_client import SPTransAuthError, SPTransClient


class Resp:
    def __init__(self, status=200, text="", js=None):
        self.status_code, self.text, self._js = status, text, js

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)

    def json(self):
        return self._js


class FakeSession:
    def __init__(self, auth_text="true", first_get_401=False):
        self.auth_text, self.first_get_401, self.calls = auth_text, first_get_401, []

    def post(self, url, params, timeout):
        self.calls.append(("POST", url))
        return Resp(text=self.auth_text)

    def get(self, url, params, timeout):
        self.calls.append(("GET", url))
        if self.first_get_401:
            self.first_get_401 = False
            return Resp(status=401)
        return Resp(js={"hr": "10:00", "vs": []})


def test_auth_and_get():
    s = FakeSession()
    c = SPTransClient("tok", "https://x/v2.1", session=s)
    assert c.positions_by_line(1) == {"hr": "10:00", "vs": []}
    assert s.calls[0] == ("POST", "https://x/v2.1/Login/Autenticar")


def test_reauth_on_401():
    s = FakeSession(first_get_401=True)
    c = SPTransClient("tok", "https://x/v2.1", session=s)
    c.authenticate()
    assert c.predictions_by_line(1)["hr"] == "10:00"
    assert [m for m, _ in s.calls].count("POST") == 2


def test_bad_token():
    with pytest.raises(SPTransAuthError):
        SPTransClient("tok", "https://x", session=FakeSession(auth_text="false")).authenticate()
    with pytest.raises(SPTransAuthError):
        SPTransClient("", "https://x")
