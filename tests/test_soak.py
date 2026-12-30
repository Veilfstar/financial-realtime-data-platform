from urllib.parse import parse_qs, urlsplit

import pytest

from infra import soak_financial as soak


def test_native_scrape_labels_and_freshness(monkeypatch):
    jobs = soak.FLOWS | {"platform_landing"}
    metrics = {
        'financial_collector_success{job="native"}': ("component", soak.COMPONENTS),
        'financial_flink_running{job="native"}': ("exported_job", jobs),
        'financial_flink_checkpoint{job="native",kind="completed"}': ("exported_job", jobs),
        'financial_doris_load_running{job="native"}': ("exported_job", soak.LOADS),
    }

    def query(port, path):
        expr = parse_qs(urlsplit(path).query)["query"][0]
        selector = expr.split(" and ")[0]
        assert expr == f"{selector} and (time() - timestamp({selector}) <= 90)"
        label, names = metrics[selector]
        rows = [{"metric": {"job": "native", label: name}, "value": [123, "1"]} for name in names]
        return {"data": {"result": rows}}

    monkeypatch.setattr(soak, "get", query)
    assert soak.telemetry() == dict.fromkeys(jobs, 1)
    metrics['financial_doris_load_running{job="native"}'] = ("exported_job", soak.LOADS - {"load_auth_v1"})
    with pytest.raises(RuntimeError, match="load_auth_v1"):
        soak.telemetry()


@pytest.mark.parametrize("values", [["1", "0"], ["NaN"], ["+Inf"]])
def test_bad_samples_fail_closed(monkeypatch, values):
    rows = [{"metric": {"exported_job": "raw_landing"}, "value": [123, v]} for v in values]
    monkeypatch.setattr(soak, "get", lambda *_: {"data": {"result": rows}})
    with pytest.raises(RuntimeError, match="raw_landing"):
        soak.series("financial_flink_running", "exported_job")


def test_each_job_has_its_own_stall_timer():
    clocks = {"a": 0, "b": 0}
    first = {"a": 2, "b": 2}
    second = {"a": 3, "b": 2}
    soak.check_progress(first, second, clocks, 150)
    assert clocks == {"a": 150, "b": 0}
    with pytest.raises(RuntimeError, match="advance: b$"):
        soak.check_progress(second, second, clocks, 180)
