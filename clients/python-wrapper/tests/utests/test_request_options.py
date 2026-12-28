"""Exercise request-body options through the generated SDK without contacting a server."""
import lakefs_sdk
import pytest

from tests.utests.common import get_test_repo


@pytest.mark.parametrize(("operation", "options"), [
    (lambda repo, **kw: repo.tag("v1").create("main", **kw), {"force": True}),
    (lambda repo, **kw: repo.branch("main").cherry_pick("source", **kw),
     {"force": True, "commit_overrides": {"message": "picked"}}),
    (lambda repo, **kw: repo.branch("main").reset_changes(**kw), {"force": True}),
    (lambda repo, **kw: repo.branch("main").revert("source", **kw),
     {"allow_empty": True, "commit_overrides": {"message": "reverted"}}),
    (lambda repo, **kw: repo.branch("main").object("src").copy("dst", "file", **kw), {"shallow": True, "force": True}),
])
def test_body_fields_and_request_timeout(monkeypatch, operation, options):
    requests = []

    def capture(_self, *_, **kwargs):
        if kwargs.get("body") is not None:
            requests.append((kwargs["body"].to_dict(), kwargs["_request_timeout"]))
        return lakefs_sdk.Commit(id="new", parents=[], committer="user", message="msg", creation_date=0,
                                 meta_range_id="")

    monkeypatch.setattr(lakefs_sdk.ApiClient, "call_api", capture)
    repo = get_test_repo()
    operation(repo, _request_timeout=5, **options)
    assert len(requests) == 1
    body, timeout = requests[0]
    assert timeout == 5
    assert {field: body[field] for field in options} == options

    # Options outside the model still go through generated SDK validation.
    with pytest.raises(lakefs_sdk.exceptions.ApiTypeError):
        operation(repo, misspelled_option=True)
    assert len(requests) == 1
