import pytest

from db_config import jdbc_options, pg_conn


def test_credentials_come_from_environment(monkeypatch):
    monkeypatch.setenv("PG_USER", "etl")
    monkeypatch.setenv("PG_PASSWORD", "s3cret")
    monkeypatch.setenv("PG_DB", "warehouse")

    assert pg_conn()["user"] == "etl"
    options = jdbc_options("traffic_kpis")
    assert options["url"].endswith("/warehouse")
    assert options["password"] == "s3cret"


def test_missing_password_is_an_error(monkeypatch):
    monkeypatch.setenv("PG_USER", "etl")
    monkeypatch.setenv("PG_DB", "warehouse")
    monkeypatch.delenv("PG_PASSWORD", raising=False)

    with pytest.raises(KeyError, match="PG_PASSWORD"):
        pg_conn()
