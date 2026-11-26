"""Starter tests: the test setup works. Add your own tests for each job (Q20)."""
from bbetl.common.config import load_config


def test_config_has_all_topics():
    topics = load_config()["kafka"]["topics"]
    assert topics["txn"] == "bank.core.txn"
    assert len(topics) == 11


def test_spark_and_delta(spark, tmp_path):
    path = str(tmp_path / "t")
    spark.range(3).write.format("delta").save(path)
    assert spark.read.format("delta").load(path).count() == 3
