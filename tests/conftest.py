import pytest


@pytest.fixture(scope="session")
def spark():
    # imported here so the contract tests (plain Python) also run where Spark is not installed
    from pipeline.spark_session import build_spark_session

    spark_session = build_spark_session("unit_tests")
    yield spark_session
    spark_session.stop()


@pytest.fixture
def orders_contract():
    from pipeline.contracts import load_contract
    return load_contract("orders")


@pytest.fixture
def customers_contract():
    from pipeline.contracts import load_contract
    return load_contract("customers")
