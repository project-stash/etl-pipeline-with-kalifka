import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import pytest
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from etl.transformations import enrich_orders
from schemas.order_schema import ORDER_SCHEMA

@pytest.fixture(scope="session")
#Creates a small local Spark session just for testing
def spark():
    return SparkSession.builder.appName("test").master("local[2]").config("spark.sql.shuffle.partitions", "2").getOrCreate()
#creates a sample order
def _sample(spark, **kwargs):
    base = {"order_id": "ord-001", "user_id": "user_00001",
            "event_timestamp": datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc),
            "status": "paid", "category": "Electronics", "product_id": "prod_ele_00001",
            "quantity": 2, "unit_price": 100.0, "discount_pct": 0.10,
            "region": "us-east", "payment_method": "credit_card"}
    return spark.createDataFrame([{**base, **kwargs}], schema=ORDER_SCHEMA)
#checks revenue
def test_revenue(spark):
    assert enrich_orders(_sample(spark, quantity=2, unit_price=100.0, discount_pct=0.10)).first()["revenue"] == pytest.approx(180.0)
#if discount is empty, treat as 0%
def test_null_discount(spark):
    assert enrich_orders(_sample(spark, discount_pct=None, quantity=1, unit_price=200.0)).first()["revenue"] == pytest.approx(200.0)
#revenue < 50 → "small"
def test_order_tier_small(spark):
    assert enrich_orders(_sample(spark, quantity=1, unit_price=10.0, discount_pct=0.0)).first()["order_tier"] == "small"
#revenue ≥ 300 → "large"
def test_order_tier_large(spark):
    assert enrich_orders(_sample(spark, quantity=5, unit_price=200.0, discount_pct=0.0)).first()["order_tier"] == "large"
#"us-east" → "US-EAST"
def test_region_uppercased(spark):
    assert enrich_orders(_sample(spark, region="us-east")).first()["region"] == "US-EAST"
#cancelled + revenue > 500 → alert_flag = True
def test_alert_flag(spark):
    assert enrich_orders(_sample(spark, status="cancelled", quantity=10, unit_price=200.0, discount_pct=0.0)).first()["alert_flag"] is True