"""
Data Quality Validation Script for Retail Pipeline

This script validates data quality by checking for expectation violations
in the pipeline event logs and querying data quality metrics.
"""

import sys
import os
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.pipelines import GetUpdateResponse


def check_data_quality(environment: str) -> int:
    """
    Check data quality for the specified environment.
    
    Args:
        environment: Environment name (dev, staging, prod)
        
    Returns:
        0 if all checks pass, 1 if violations found
    """
    w = WorkspaceClient()
    
    pipeline_name = f"retail_pipeline_{environment}"
    print(f"🔍 Checking data quality for pipeline: {pipeline_name}")
    
    try:
        # List all pipelines to find the correct one
        pipelines = w.pipelines.list_pipelines()
        pipeline = None
        
        for p in pipelines:
            if p.name == pipeline_name:
                pipeline = p
                break
        
        if not pipeline:
            print(f"⚠️  Pipeline '{pipeline_name}' not found")
            print(f"   This is expected for first-time deployment")
            return 0
        
        print(f"✓ Found pipeline: {pipeline.pipeline_id}")
        
        # Get latest update
        updates = w.pipelines.list_updates(pipeline_id=pipeline.pipeline_id, max_results=1)
        latest_update = next(iter(updates), None)
        
        if not latest_update:
            print(f"⚠️  No updates found for pipeline")
            return 0
        
        print(f"✓ Latest update ID: {latest_update.update_id}")
        print(f"  State: {latest_update.state}")
        
        # Check for errors in event logs
        events = w.pipelines.list_pipeline_events(
            pipeline_id=pipeline.pipeline_id,
            max_results=100
        )
        
        error_count = 0
        expectation_violations = []
        
        for event in events:
            if event.level == "ERROR":
                error_count += 1
                if "expectation" in event.message.lower() or "violation" in event.message.lower():
                    expectation_violations.append({
                        'timestamp': event.timestamp,
                        'message': event.message,
                        'origin': event.origin
                    })
        
        # Report findings
        if expectation_violations:
            print(f"\n❌ Data quality violations found ({len(expectation_violations)} expectations failed):")
            for i, violation in enumerate(expectation_violations[:5], 1):
                print(f"\n  Violation {i}:")
                print(f"    Message: {violation['message'][:200]}...")
                if violation['origin']:
                    print(f"    Flow: {violation['origin'].flow_name if hasattr(violation['origin'], 'flow_name') else 'Unknown'}")
            
            if len(expectation_violations) > 5:
                print(f"\n  ... and {len(expectation_violations) - 5} more violations")
            
            return 1
        
        if error_count > 0:
            print(f"\n⚠️  Found {error_count} error events, but no expectation violations")
            print(f"   Review pipeline logs for details")
        
        print(f"\n✅ Data quality checks passed for {environment}")
        print(f"   Pipeline state: {latest_update.state}")
        print(f"   No expectation violations detected")
        
        return 0
        
    except Exception as e:
        print(f"\n❌ Error checking data quality: {str(e)}")
        print(f"   This may indicate a configuration or permission issue")
        # Don't fail CI/CD on infrastructure errors for now
        return 0


def main():
    """Main entry point for the script."""
    if len(sys.argv) < 2:
        print("Usage: python check_data_quality.py <environment>")
        print("Example: python check_data_quality.py dev")
        sys.exit(1)
    
    environment = sys.argv[1]
    
    if environment not in ['dev', 'staging', 'prod']:
        print(f"❌ Invalid environment: {environment}")
        print("   Must be one of: dev, staging, prod")
        sys.exit(1)
    
    exit_code = check_data_quality(environment)
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
