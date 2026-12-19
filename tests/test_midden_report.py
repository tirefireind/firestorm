"""Dispatcher probe reports use Midden's span API without any live writes."""

import json
import traceback
import urllib.error
import urllib.parse
import urllib.request
from io import BytesIO
from unittest.mock import Mock

import pytest

from firestorm.plugins.midden import Midden, MiddenError
from firestorm.watch.midden_report import ReportLookupError, lookup_report, report_failure

SHA = "a" * 40
ANCESTOR = "b" * 40
LABEL = "//projects/foo:unit-test"
TOKEN = "not-a-real-token"
REASON = "Reproduced by the verified trunk probe"
EVIDENCE = {
    "status": "failed",
    "sha": SHA,
    "label": LABEL,
    "bep_sha256": "c" * 64,
    "log_sha256": "d" * 64,
    "detail": "Bazel test summary: FAILED",
}
VALUE = {"label": LABEL, "reason": REASON, "probe": EVIDENCE}
URL = "https://midden.invalid/v1/repos/forge/owner/repo/spans"
CLIENT = Midden("https://midden.invalid", "forge", "owner/repo", TOKEN, timeout=4)


def span(**changes):
    return {"id": 19, "active": True, "open": SHA, "kind": "ci/flake", "key": LABEL, "value": VALUE, **changes}


def read(*spans, rev=SHA):
    return {"rev": rev, "state": "open", "spans": list(spans)}


def result(status, *, evidence=EVIDENCE):
    return {"status": status, "span_id": 19, "sha": evidence["sha"], "label": evidence["label"]}


@pytest.fixture
def wire(monkeypatch):
    def install(*replies):
        def response(reply):
            if isinstance(reply, Exception):
                return reply
            return BytesIO(reply if isinstance(reply, bytes) else json.dumps(reply).encode())

        opener = Mock()
        opener.open.side_effect = [response(reply) for reply in replies]
        build_opener = Mock(return_value=opener)
        monkeypatch.setattr(urllib.request, "build_opener", build_opener)
        return opener.open, build_opener

    return install


def report(evidence=EVIDENCE, reason=REASON):
    return report_failure(CLIENT, evidence, reason=reason)


def methods(calls):
    return [call.args[0].method for call in calls.call_args_list]


def test_uses_bound_client_and_sift_schema_then_reads_back_at_same_sha(wire):
    receipt = span(new=True)
    del receipt["active"]  # POST returns the stored span, not its state at rev.
    calls, build_opener = wire(read(), receipt, read(span()), read(span()))
    assert report() == result("reported")
    assert report() == result("existing")
    assert methods(calls) == ["GET", "POST", "GET", "GET"]
    for call in calls.call_args_list:
        request = call.args[0]
        assert call.kwargs == {"timeout": 4}
        assert request.get_header("Authorization") == f"Bearer {TOKEN}"
        if request.method == "GET":
            base, query = request.full_url.split("?", 1)
            assert base == URL
            assert urllib.parse.parse_qs(query) == {"kind": ["ci/flake"], "state": ["open"], "rev": [SHA]}
        else:
            assert request.full_url == URL
            assert request.get_header("Content-type") == "application/json"
            assert json.loads(request.data) == {"kind": "ci/flake", "key": LABEL, "value": VALUE, "open": SHA}
    redirect_handler = build_opener.call_args.args[0]
    assert redirect_handler.redirect_request(None, None, 307, "Redirect", {}, "https://other.invalid/") is None


def test_inherited_effective_span_needs_no_write(wire):
    calls, _ = wire(read(span(open=ANCESTOR, value={"reason": "already known"})))
    assert report() == result("existing")
    assert methods(calls) == ["GET"]


def test_reconciliation_distinguishes_absence_existing_and_uncertain_without_post(wire):
    calls, _ = wire(read(), read(span(open=ANCESTOR)), read(span(active=None)))
    assert lookup_report(CLIENT, SHA, LABEL) is None
    assert lookup_report(CLIENT, SHA, LABEL) == result("existing")
    with pytest.raises(ReportLookupError, match="cannot tell"):
        lookup_report(CLIENT, SHA, LABEL)
    assert methods(calls) == ["GET", "GET", "GET"]


def test_publication_rechecks_after_lookup_and_uses_the_selected_payload(wire):
    selected = {**EVIDENCE, "detail": "A different verified receipt for the same probe"}
    reason = "Selected by the publication policy"
    value = {"label": LABEL, "reason": reason, "probe": selected}
    calls, _ = wire(read(), TimeoutError(), read(span(value=value)))

    def authorize():
        assert methods(calls) == ["GET"]
        return selected, reason

    assert report_failure(CLIENT, EVIDENCE, reason=REASON, before_post=authorize) == result("reported")
    assert methods(calls) == ["GET", "POST", "GET"]
    assert json.loads(calls.call_args_list[1].args[0].data)["value"] == value


@pytest.mark.parametrize("change", [{"sha": ANCESTOR}, {"label": "//projects/foo:different"}])
def test_publication_cannot_change_the_sha_or_label_already_looked_up(wire, change):
    calls, _ = wire(read())
    with pytest.raises(MiddenError, match="publication payload"):
        report_failure(CLIENT, EVIDENCE, reason=REASON, before_post=lambda: ({**EVIDENCE, **change}, REASON))
    assert methods(calls) == ["GET"]


def test_unrelated_unknown_and_closed_span_do_not_block_open(wire):
    calls, _ = wire(
        read(span(key="//other:test", active=None), span(active=False, open=ANCESTOR)), span(new=True), read(span())
    )
    assert report() == result("reported")
    assert methods(calls) == ["GET", "POST", "GET"]


def test_server_coalesces_concurrent_report_into_effective_span(wire):
    inherited = span(open=ANCESTOR, value={"label": LABEL, "reason": "racing report"})
    calls, _ = wire(read(), {**inherited, "new": False}, read(inherited))
    assert report() == result("existing")
    assert methods(calls) == ["GET", "POST", "GET"]


@pytest.mark.parametrize("reply", [TimeoutError("could have committed"), b"not json", {"new": True}])
def test_ambiguous_reply_recovers_opening_value_without_second_post(wire, reply):
    calls, _ = wire(read(), reply, read(span()))
    assert report() == result("reported")
    assert methods(calls) == ["GET", "POST", "GET"]


def test_ambiguous_reply_with_different_opening_value_uses_existing_span(wire):
    calls, _ = wire(read(), TimeoutError(), read(span(value={"label": LABEL, "reason": "another reporter"})))
    assert report() == result("existing")
    assert methods(calls) == ["GET", "POST", "GET"]


@pytest.mark.parametrize("reply", [TimeoutError(f"secret {TOKEN}"), span(new=True)])
def test_post_unconfirmed_if_readback_has_no_effective_span(wire, reply):
    calls, _ = wire(read(), reply, read())
    with pytest.raises(MiddenError, match="did not confirm") as error:
        report()
    assert TOKEN not in "".join(traceback.format_exception(error.value))
    assert methods(calls) == ["GET", "POST", "GET"]


@pytest.mark.parametrize(
    "reply",
    [
        read(rev=ANCESTOR),
        read(span(active=None)),
        read(span(active=1)),
        read(span(id=True)),
        read(span(open="branch")),
        read(span(kind="ci/flake-signal")),
        read(span(), span(id=20)),
        read("malformed"),
        b"sign in",
    ],
)
def test_uncertain_or_malformed_initial_read_never_posts(wire, reply):
    calls, _ = wire(reply)
    with pytest.raises(MiddenError):
        report()
    assert methods(calls) == ["GET"]


def test_http_error_does_not_include_response_body_or_url(wire):
    secret_url = f"{URL}?secret={TOKEN}"
    calls, _ = wire(urllib.error.HTTPError(secret_url, 401, TOKEN, {}, BytesIO(REASON.encode())))
    with pytest.raises(MiddenError, match="GET /spans returned HTTP 401") as error:
        report()
    rendered = "".join(traceback.format_exception(error.value))
    assert TOKEN not in rendered and REASON not in rendered and URL not in rendered
    assert methods(calls) == ["GET"]


def test_full_sha256_commit_and_explicit_root_label(wire):
    evidence = {**EVIDENCE, "sha": "e" * 64, "label": "//:root+test"}
    calls, _ = wire(read(span(open=evidence["sha"], key=evidence["label"]), rev=evidence["sha"]))
    assert report(evidence) == result("existing", evidence=evidence)
    assert methods(calls) == ["GET"]


@pytest.mark.parametrize(
    "changes",
    [
        {"status": "passed"},
        {"status": "FAILED"},
        {"status": True},
        {"sha": SHA[:12]},
        {"sha": SHA.upper()},
        {"sha": SHA + "\n"},
        {"sha": "trunk"},
        {"label": "//projects/foo"},
        {"label": "//projects/foo/..."},
        {"label": "//projects/foo:all"},
        {"label": "//projects/foo:all-targets"},
        {"label": "//projects/foo:*"},
        {"label": "//projects/foo:..."},
        {"label": "//projects//foo:test"},
        {"label": "//projects/../foo:test"},
        {"label": "//projects/foo:./test"},
        {"label": "@other//projects/foo:test"},
        {"label": LABEL + " "},
        {"bep_sha256": 123},
        {"bep_sha256": "f" * 63},
        {"log_sha256": "F" * 64},
        {"log_sha256": "x" * 64},
        {"detail": ""},
        {"detail": "failure\nfull log"},
        {"detail": "x" * 301},
        {"url": "https://other.invalid/"},
    ],
)
def test_rejects_invalid_evidence_before_network(wire, changes):
    calls, _ = wire()
    with pytest.raises(MiddenError):
        report({**EVIDENCE, **changes})
    calls.assert_not_called()


@pytest.mark.parametrize("reason", ["", " ", "newline\ninside", "x" * 601, None])
def test_rejects_invalid_reason_before_network(wire, reason):
    calls, _ = wire()
    with pytest.raises(MiddenError):
        report(reason=reason)
    calls.assert_not_called()


def test_rejects_missing_evidence_before_network(wire):
    calls, _ = wire()
    with pytest.raises(MiddenError):
        report({key: value for key, value in EVIDENCE.items() if key != "detail"})
    calls.assert_not_called()
