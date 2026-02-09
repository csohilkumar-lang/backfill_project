#!/bin/bash

# Backfill Project Setup Script
# This script will create all the necessary files for your Git repository

echo "Creating backfill_project directory..."
mkdir -p backfill_project
cd backfill_project

echo "Initializing Git repository..."
git init

echo "Creating .gitignore..."
cat > .gitignore << 'EOF'
# Ruby
*.gem
*.rbc
/.config
/coverage/
/InstalledFiles
/pkg/
/spec/reports/
/spec/examples.txt
/test/tmp/
/test/version_tmp/
/tmp/

# Logs
*.log

# Temp files
*.swp
*.swo
*~

# IDE
.idea/
.vscode/
*.iml

# OS files
.DS_Store
Thumbs.db

# Job outputs
*.hql
temp_backfill_*

# Credentials
*.key
*.pem
credentials.json
EOF

echo "Creating README.md..."
cat > README.md << 'EOF'
# Backfill Data Pipeline Project

This repository contains Ruby scripts for backfilling data into Hive tables using Apache Airflow and Azkaban job orchestration.

## Overview

The project provides backfill capabilities for various analytics event types:
- Impressions
- Views
- Clicks
- Orders
- Anivia-related events (impressions, views)
- Ads not available events

## Files

### backfill_template_by_hour_hh.rb
Main backfill template that processes events by hour. Supports:
- Hourly partitioned backfills
- Multiple data types (impressions, views, orders, clicks)
- Integration with Hubble data sources
- Dynamic partition management
- Tenant-based data separation

### backfill_clicks_raw_crs_logic.rb
Specialized script for processing click events from CRS (Click Raw Secor) logs.

## Configuration

### Required Parameters
- `data_name`: Type of data to backfill (impressions, views, orders, clicks, etc.)
- `ds`: Date in YYYY-MM-DD format
- `from_hour`: Starting hour (00-23)
- `to_hour`: Ending hour (00-23)

### Optional Parameters
- `ignore_hubble`: Skip Hubble data validation (default: false)
- `cluster_name`: Target cluster name
- `phase`: Deployment phase (prod/temp)

## Usage

```bash
ruby backfill_template_by_hour_hh.rb -v -o data_name=impressions,ds=2018-07-07,from_hour=00,to_hour=12
```

## Data Sources

### Hubble Tables
- `hubble_by_host_table`: Host-partitioned event data
- `hubble_by_month_table`: Monthly partitioned event data

### Partition Hosts
- **APP_PARTITION_HOST**: `analytics.mobile.walmart.com`
- **BROWSER_PARTITION_HOST**: `beacon.walmart.com`

## Event Types

### Impressions
Tracks ad impression events from both browser and app sources.

### Views
Tracks when ads come into view (in-viewport tracking).

### Clicks
Processes click events from CRS logs and glass click transformers.

### Orders
Captures order conversion events linked to ads.

### Anivia Events
Specialized handling for Anivia platform events (impressions and views).

### Ads Not Available
Tracks instances where ads were requested but not available.

## Dependencies

- Ruby
- Apache Hive
- Apache Spark
- Azkaban job scheduler
- Google Cloud Platform (GCP) integration
- Custom UDFs for event transformation

## Database Schema

All tables are created in the `wpa` database with partitioning by:
- `tenant`: Customer/tenant identifier (WMT default)
- `ds`: Date string (YYYY-MM-DD)
- `hour`: Hour of day (00-23)
- `host`: Source host identifier

## Architecture

The backfill process:
1. Validates Hubble data availability
2. Creates temporary Hive functions for data transformation
3. Processes events in hourly partitions
4. Applies tenant-specific logic
5. Writes to partitioned target tables
6. Distributes data by partition keys

## Notes

- Uses Pacific Time Zone (PST) for date/time operations
- Implements dynamic partition mode for Hive
- Supports both Yarn and Spark execution modes
- Includes archive table handling for historical data
EOF

echo "Creating placeholder for Ruby files..."
echo "# Place your backfill_template_by_hour_hh.rb file here" > backfill_template_by_hour_hh.rb
echo "# Place your backfill_clicks_raw_crs_logic.rb file here" > backfill_clicks_raw_crs_logic.rb

echo ""
echo "✅ Repository structure created!"
echo ""
echo "Next steps:"
echo "1. Copy your Ruby files into this directory:"
echo "   cp /path/to/your/backfill_template_by_hour_hh.rb ."
echo "   cp /path/to/your/backfill_clicks_raw_crs_logic.rb ."
echo ""
echo "2. Add files to Git:"
echo "   git add ."
echo ""
echo "3. Configure Git (if first time):"
echo "   git config user.name 'Your Name'"
echo "   git config user.email 'your.email@example.com'"
echo ""
echo "4. Commit your changes:"
echo "   git commit -m 'Initial commit: Add backfill data pipeline scripts'"
echo ""
echo "5. View your repository:"
echo "   git log"
echo ""
