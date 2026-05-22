# Retail Pipeline CI/CD

Automated CI/CD pipeline for the retail data processing workflow using GitHub Actions and Databricks Asset Bundles.

## Repository Structure

```
retail_pipeline/
├── .github/
│   └── workflows/
│       └── pipeline-ci-cd.yml      # GitHub Actions workflow
├── databricks.yml                   # Asset Bundle configuration
├── New Pipeline 2026-05-21 13:33/
│   └── transformations/
│       ├── 00_bronze/
│       │   └── ingest_orders.sql   # Bronze layer ingestion
│       └── 00_silver/
│           └── clean_orders.sql    # Silver layer transformations
├── scripts/
│   └── check_data_quality.py       # Data quality validation
├── tests/
│   └── test_transformations.py     # Unit tests
└── README.md
```

## Environments

### Development
- **Catalog**: `retail_pipeline_dev`
- **Purpose**: Active development and testing
- **Deployment**: Automatic on pull requests

### Staging
- **Catalog**: `retail_pipeline_staging`
- **Purpose**: Pre-production validation
- **Deployment**: Automatic on merge to `develop` branch

### Production
- **Catalog**: `retail_pipeline`
- **Purpose**: Live production pipeline
- **Deployment**: Automatic on merge to `main` branch (requires approval)

## CI/CD Workflow

### On Pull Request
1. ✅ Validate pipeline syntax
2. 🧪 Deploy to development environment
3. 🔍 Run data quality tests
4. ✔️ Approval required to merge

### On Merge to `develop`
1. 🚀 Deploy to staging environment
2. ▶️ Run pipeline update
3. 📊 Validate data quality

### On Merge to `main`
1. 🎯 Deploy to production environment
2. ▶️ Run pipeline update
3. 📢 Send deployment notification
4. 🔐 Requires manual approval via GitHub environment protection

## Setup Instructions

### 1. Configure GitHub Repository

#### Add Repository Secrets
Navigate to **Settings → Secrets and variables → Actions** and add:

- `DATABRICKS_HOST`: Your Databricks workspace URL
  - Example: `https://dbc-7474646491866973.cloud.databricks.com`
- `DATABRICKS_TOKEN`: Service principal or personal access token
  - Create a token with pipeline and workspace permissions

#### Set Up Branch Protection Rules
For the `main` branch:
1. Go to **Settings → Branches → Add branch protection rule**
2. Configure:
   - ✅ Require a pull request before merging
   - ✅ Require approvals (minimum 1)
   - ✅ Require status checks to pass
     - Select: `validate`, `test-dev`
   - ✅ Require branches to be up to date before merging
   - ✅ Include administrators

For the `develop` branch:
1. Similar protection but with fewer restrictions
2. Require status checks: `validate`

#### Configure Production Environment
1. Go to **Settings → Environments → New environment**
2. Name: `production`
3. Configure protection rules:
   - ✅ Required reviewers (add at least 1 approver)
   - ⏱️ Optional: Add wait timer (e.g., 5 minutes)

### 2. Initialize Git Repository

```bash
# Initialize repository if not already done
git init
git add .
git commit -m "Initial commit: CI/CD pipeline setup"

# Add remote and push
git remote add origin <your-github-repo-url>
git branch -M main
git push -u origin main

# Create develop branch
git checkout -b develop
git push -u origin develop
```

### 3. Create Catalogs

Run these commands in Databricks SQL to create environment-specific catalogs:

```sql
-- Development catalog
CREATE CATALOG IF NOT EXISTS retail_pipeline_dev;
CREATE SCHEMA IF NOT EXISTS retail_pipeline_dev.bronze;
CREATE SCHEMA IF NOT EXISTS retail_pipeline_dev.silver;
CREATE SCHEMA IF NOT EXISTS retail_pipeline_dev.gold;
CREATE SCHEMA IF NOT EXISTS retail_pipeline_dev.reference;

-- Staging catalog
CREATE CATALOG IF NOT EXISTS retail_pipeline_staging;
CREATE SCHEMA IF NOT EXISTS retail_pipeline_staging.bronze;
CREATE SCHEMA IF NOT EXISTS retail_pipeline_staging.silver;
CREATE SCHEMA IF NOT EXISTS retail_pipeline_staging.gold;
CREATE SCHEMA IF NOT EXISTS retail_pipeline_staging.reference;

-- Production catalog (already exists)
CREATE SCHEMA IF NOT EXISTS retail_pipeline.bronze;
CREATE SCHEMA IF NOT EXISTS retail_pipeline.silver;
CREATE SCHEMA IF NOT EXISTS retail_pipeline.gold;
CREATE SCHEMA IF NOT EXISTS retail_pipeline.reference;
```

### 4. Local Development

#### Install Databricks CLI
```bash
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
```

#### Authenticate
```bash
databricks auth login --host <your-workspace-url>
```

#### Validate Bundle
```bash
databricks bundle validate -t dev
```

#### Deploy to Development
```bash
databricks bundle deploy -t dev
```

#### Run Pipeline
```bash
databricks bundle run retail_pipeline -t dev
```

## Development Workflow

### Making Changes

1. **Create Feature Branch**
   ```bash
   git checkout develop
   git pull origin develop
   git checkout -b feature/my-new-feature
   ```

2. **Make Changes**
   - Edit SQL files in `transformations/`
   - Add or update tests in `tests/`
   - Update documentation if needed

3. **Test Locally** (optional)
   ```bash
   databricks bundle deploy -t dev
   databricks bundle run retail_pipeline -t dev
   ```

4. **Commit and Push**
   ```bash
   git add .
   git commit -m "feat: description of changes"
   git push origin feature/my-new-feature
   ```

5. **Create Pull Request**
   - Open PR to `develop` branch
   - CI/CD will automatically validate and test
   - Request review from team members

6. **Merge and Deploy**
   - Once approved, merge to `develop`
   - Pipeline automatically deploys to staging
   - Validate in staging before promoting to production

### Promoting to Production

1. **Create Release PR**
   ```bash
   git checkout main
   git pull origin main
   git checkout -b release/v1.x.x
   git merge develop
   git push origin release/v1.x.x
   ```

2. **Open PR to `main`**
   - Review all changes since last production release
   - Verify staging test results
   - Get required approvals

3. **Merge to `main`**
   - Pipeline automatically deploys to production
   - Requires manual approval via GitHub environment protection
   - Monitor deployment logs

## Running Tests

### Unit Tests
```bash
# Install dependencies
pip install pytest pyspark

# Run all tests
pytest tests/ -v

# Run specific test file
pytest tests/test_transformations.py -v

# Run with coverage
pytest tests/ --cov=transformations --cov-report=html
```

### Data Quality Tests
```bash
# Install Databricks SDK
pip install databricks-sdk

# Check data quality for environment
python scripts/check_data_quality.py dev
python scripts/check_data_quality.py staging
python scripts/check_data_quality.py prod
```

## Monitoring & Troubleshooting

### View Pipeline Status
```bash
databricks pipelines get <pipeline-id>
```

### View Event Logs
```bash
databricks pipelines list-events <pipeline-id> --max-results 50
```

### Check Data Quality Metrics
Query the pipeline's system tables:
```sql
SELECT * FROM event_log(<pipeline_name>)
WHERE level = 'ERROR'
ORDER BY timestamp DESC;
```

### Rollback to Previous Version
```bash
# Method 1: Git revert
git revert <commit-hash>
git push origin main

# Method 2: Deploy specific version
git checkout <previous-commit>
databricks bundle deploy -t prod
```

## Success Metrics

Track these key metrics to measure CI/CD effectiveness:

- **Deployment Frequency**: How often code is deployed to production
- **Lead Time**: Time from commit to production deployment
- **Change Failure Rate**: Percentage of deployments causing failures
- **Mean Time to Recovery (MTTR)**: Time to fix production issues
- **Data Quality**: Expectation violation rates per environment

## Support & Resources

- [Databricks Asset Bundles Documentation](https://docs.databricks.com/dev-tools/bundles/)
- [GitHub Actions Documentation](https://docs.github.com/en/actions)
- [Databricks CLI Reference](https://docs.databricks.com/dev-tools/cli/)
- Internal Team: Contact #data-engineering on Slack

## Contributing

1. Follow the development workflow above
2. Ensure all tests pass before creating PR
3. Update documentation for significant changes
4. Use semantic commit messages (feat:, fix:, docs:, etc.)
5. Request review from at least one team member

## License

Internal use only - Proprietary
