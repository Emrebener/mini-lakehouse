import pytest
import session


def test_a_job_refuses_to_start_without_the_runner(monkeypatch):
    monkeypatch.delenv("LAKEHOUSE_SPARK_RUNTIME", raising=False)
    with pytest.raises(SystemExit) as err:
        session.require_runtime()
    assert "python -m mini_lakehouse.spark_runtime" in str(err.value)


def test_emit_result_prints_one_parseable_line(capsys):
    session.emit_result({"job": "x", "n": 1})
    assert capsys.readouterr().out.splitlines()[-1] == 'RESULT {"job": "x", "n": 1}'


def test_a_local_session_works(spark):
    assert spark.range(3).count() == 3
