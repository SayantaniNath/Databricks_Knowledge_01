"""
Unit tests for retail pipeline transformations

These tests validate the transformation logic for customer spending analysis
and percentile ranking calculations.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import percent_rank, col, when, lower, sum as spark_sum
from pyspark.sql.window import Window
from decimal import Decimal


@pytest.fixture(scope="session")
def spark():
    """Create a Spark session for testing."""
    return SparkSession.builder \
        .appName("test_retail_pipeline") \
        .master("local[2]") \
        .getOrCreate()


class TestCustomerSpendingAggregation:
    """Tests for customer spending aggregation logic."""
    
    def test_customer_total_spending_calculation(self, spark):
        """Test that total spending is correctly calculated per customer."""
        # Create test data
        test_data = [
            ("C001", "INV001", 100.0, 2, 200.0),  # customer, invoice, price, qty, total
            ("C001", "INV002", 50.0, 1, 50.0),
            ("C002", "INV003", 150.0, 3, 450.0),
        ]
        df = spark.createDataFrame(
            test_data, 
            ["customer_id", "invoice_no", "unit_price", "quantity", "total_price"]
        )
        
        # Aggregate by customer
        result = df.groupBy("customer_id") \
            .agg(spark_sum("total_price").alias("total_spending")) \
            .orderBy("customer_id")
        
        # Validate results
        results_list = result.collect()
        assert len(results_list) == 2
        assert results_list[0].customer_id == "C001"
        assert results_list[0].total_spending == 250.0
        assert results_list[1].customer_id == "C002"
        assert results_list[1].total_spending == 450.0
    
    def test_filter_positive_spending_only(self, spark):
        """Test that customers with negative or zero spending are filtered out."""
        test_data = [
            ("C001", 100.0),
            ("C002", 0.0),
            ("C003", -50.0),
            ("C004", 200.0),
        ]
        df = spark.createDataFrame(test_data, ["customer_id", "total_spending"])
        
        # Filter positive spending
        result = df.filter(col("total_spending") > 0)
        
        # Validate
        assert result.count() == 2
        customer_ids = [row.customer_id for row in result.collect()]
        assert "C001" in customer_ids
        assert "C004" in customer_ids
        assert "C002" not in customer_ids
        assert "C003" not in customer_ids


class TestPercentileRanking:
    """Tests for customer percentile ranking calculations."""
    
    def test_percentile_rank_calculation(self, spark):
        """Test that percentile ranks are correctly calculated with higher spending = higher percentile."""
        test_data = [
            ("C001", 100.0),
            ("C002", 200.0),
            ("C003", 300.0),
            ("C004", 400.0),
        ]
        df = spark.createDataFrame(test_data, ["customer_id", "total_spending"])
        
        # Calculate percentile rank (higher spending = higher percentile)
        result = df.withColumn(
            "percentile",
            100 - (percent_rank().over(Window.orderBy("total_spending")) * 100)
        ).orderBy("total_spending")
        
        results_list = result.collect()
        
        # Lowest spending should have lowest percentile
        assert results_list[0].customer_id == "C001"
        assert results_list[0].percentile == pytest.approx(0.0, abs=0.1)
        
        # Highest spending should have highest percentile
        assert results_list[3].customer_id == "C004"
        assert results_list[3].percentile == pytest.approx(100.0, abs=0.1)
    
    def test_percentile_with_ties(self, spark):
        """Test percentile calculation when customers have identical spending."""
        test_data = [
            ("C001", 100.0),
            ("C002", 200.0),
            ("C003", 200.0),  # Tie with C002
            ("C004", 300.0),
        ]
        df = spark.createDataFrame(test_data, ["customer_id", "total_spending"])
        
        result = df.withColumn(
            "percentile",
            100 - (percent_rank().over(Window.orderBy("total_spending")) * 100)
        )
        
        # Customers with same spending should have same percentile
        c002_percentile = result.filter(col("customer_id") == "C002").first().percentile
        c003_percentile = result.filter(col("customer_id") == "C003").first().percentile
        
        assert c002_percentile == pytest.approx(c003_percentile, abs=0.01)


class TestDataQualityRules:
    """Tests for data quality expectations."""
    
    def test_cancellation_flag_logic(self, spark):
        """Test that cancellation flag is correctly set for invoices starting with 'C'."""
        test_data = [
            ("INV001",),
            ("C12345",),
            ("INV002",),
            ("c67890",),  # lowercase c
        ]
        df = spark.createDataFrame(test_data, ["invoice_no"])
        
        # Apply cancellation logic
        result = df.withColumn(
            "is_cancellation",
            when(lower(col("invoice_no")).startswith("c"), True).otherwise(False)
        )
        
        results_dict = {row.invoice_no: row.is_cancellation for row in result.collect()}
        
        assert results_dict["INV001"] is False
        assert results_dict["C12345"] is True
        assert results_dict["INV002"] is False
        assert results_dict["c67890"] is True
    
    def test_non_negative_price_constraint(self, spark):
        """Test filtering of records with negative prices."""
        test_data = [
            ("INV001", 100.0),
            ("INV002", -50.0),
            ("INV003", 0.0),
            ("INV004", 200.0),
        ]
        df = spark.createDataFrame(test_data, ["invoice_no", "unit_price"])
        
        # Filter non-negative prices
        result = df.filter(col("unit_price") >= 0)
        
        assert result.count() == 3
        prices = [row.unit_price for row in result.collect()]
        assert -50.0 not in prices
    
    def test_null_handling_in_required_fields(self, spark):
        """Test that records with null invoice_no or stock_code are filtered."""
        test_data = [
            ("INV001", "STK001"),
            (None, "STK002"),
            ("INV003", None),
            ("INV004", "STK004"),
        ]
        df = spark.createDataFrame(test_data, ["invoice_no", "stock_code"])
        
        # Filter out nulls in required fields
        result = df.filter(
            col("invoice_no").isNotNull() & 
            col("stock_code").isNotNull()
        )
        
        assert result.count() == 2
        invoice_nos = [row.invoice_no for row in result.collect()]
        assert "INV001" in invoice_nos
        assert "INV004" in invoice_nos


class TestTotalPriceCalculation:
    """Tests for total price calculation logic."""
    
    def test_total_price_calculation(self, spark):
        """Test that total_price = quantity * unit_price."""
        test_data = [
            ("INV001", 10.50, 2),
            ("INV002", 25.00, 5),
            ("INV003", 100.00, 1),
        ]
        df = spark.createDataFrame(test_data, ["invoice_no", "unit_price", "quantity"])
        
        result = df.withColumn(
            "total_price",
            col("unit_price") * col("quantity")
        )
        
        results_dict = {row.invoice_no: row.total_price for row in result.collect()}
        
        assert results_dict["INV001"] == pytest.approx(21.0, abs=0.01)
        assert results_dict["INV002"] == pytest.approx(125.0, abs=0.01)
        assert results_dict["INV003"] == pytest.approx(100.0, abs=0.01)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
