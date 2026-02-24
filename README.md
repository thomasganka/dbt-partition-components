# NBA Analytics Pipeline: Components, Partitions & dbt

A Dagster demo project showcasing how to build a production-grade NBA analytics pipeline using **Components**, **Partitions**, and **dbt**. Data flows from the NBA API through dbt transformations and into Tableau dashboards, with daily partitions enabling efficient backfills and concurrency control.

## Pipeline Overview

```
NBA API (balldontlie.io)
    │
    ├── nba_raw/games          ─┐
    ├── nba_raw/player_stats    │  Daily Partitioned
    └── nba_raw/team_stats     ─┘  (Backfill-ready)
         │
    dbt Models (DuckDB)
         │
    ┌────┴────────────────────┐
    │  Staging Layer          │
    │  ├── stg_games          │
    │  ├── stg_player_stats   │
    │  └── stg_team_stats     │
    │                         │
    │  Marts Layer            │
    │  ├── fct_game_results   │
    │  ├── fct_player_perf    │
    │  └── dim_teams          │
    │                         │
    │  Reports Layer          │
    │  ├── rpt_team_standings │
    │  └── rpt_player_rankings│
    └─────────────────────────┘
         │
    Tableau Dashboards
    ├── nba_team_standings
    └── nba_player_analytics
```

## Quick Start

```bash
# Install dependencies
uv sync

# Parse dbt project (generates manifest)
uv run dbt parse --project-dir dbt_project --profiles-dir dbt_project

# Validate all definitions
uv run dg check defs

# Launch the Dagster UI
uv run dg dev
```

Open http://localhost:3000 to see the asset graph, trigger materializations, and run backfills.

## Project Structure

```
dbt-partitions-components/
├── src/dbt_partitions_components/
│   ├── definitions.py                     # Dagster entry point
│   ├── components/                        # Custom component definitions
│   │   ├── nba_api_component.py           # NBA API ingestion + partitions
│   │   ├── partitioned_dbt_component.py   # dbt with daily partitions
│   │   ├── tableau_dashboard_component.py # Tableau extract refresh
│   │   └── scheduled_job_component.py     # Flexible job scheduling
│   └── defs/                              # Component instances (YAML)
│       ├── nba_api_ingestion/defs.yaml
│       ├── nba_dbt_models/defs.yaml
│       ├── tableau_dashboard/defs.yaml
│       └── schedules/defs.yaml
├── dbt_project/                           # dbt project
│   ├── dbt_project.yml
│   ├── profiles.yml                       # DuckDB profile for local dev
│   └── models/
│       ├── staging/                       # Raw data cleaning
│       ├── marts/                         # Business logic
│       └── reports/                       # Tableau-ready reports
└── pyproject.toml
```

---

## How Components Work

Dagster Components are the building blocks of this pipeline. Each component is a Python class that produces Dagster definitions (assets, resources, schedules) from YAML configuration.

### Anatomy of a Component

```python
from dataclasses import dataclass, field
from dagster.components import Component, ComponentLoadContext, Resolvable

@dataclass
class MyComponent(Component, Resolvable):
    """A reusable component that generates assets from config."""

    # These fields become YAML attributes
    tables: Sequence[TableConfig] = field(default_factory=list)
    demo_mode: bool = False

    def build_defs(self, context: ComponentLoadContext) -> dg.Definitions:
        # Return assets, resources, schedules, etc.
        if self.demo_mode:
            return self._build_demo_defs(context)
        return self._build_production_defs(context)
```

### Configuration via YAML

Each component instance is configured in a `defs.yaml` file:

```yaml
type: my_package.components.my_component.MyComponent

attributes:
  demo_mode: true
  tables:
    - name: users
      endpoint: /api/users
```

### Key Concepts

1. **`Component` base class** - Requires implementing `build_defs()` which returns `dg.Definitions`
2. **`Resolvable` mixin** - Enables YAML-to-Python deserialization automatically
3. **Factory functions** - Use factory functions (not closure default args) to create multiple assets in a loop, because `@dg.asset` introspects function parameters
4. **`demo_mode` pattern** - Every component should have a `demo_mode: bool` flag that enables local execution without external dependencies

### Components in This Project

| Component | File | Purpose |
|-----------|------|---------|
| `NbaApiComponent` | `nba_api_component.py` | Ingests NBA data from API with daily partitions |
| `PartitionedDbtComponent` | `partitioned_dbt_component.py` | Runs dbt models with partition-aware variable injection |
| `TableauDashboardComponent` | `tableau_dashboard_component.py` | Refreshes Tableau workbook extracts |
| `ScheduledJobComponent` | `scheduled_job_component.py` | Creates scheduled jobs using asset selection syntax |

---

## How Partitions Work

Partitions are central to this project. They allow you to divide data processing into discrete time slices, enabling:

- **Incremental backfills** - Process only the date ranges you need
- **Concurrency control** - Limit how many partitions run simultaneously
- **Idempotent runs** - Re-run any partition without side effects

### Defining Partitions

```python
daily_partitions = dg.DailyPartitionsDefinition(
    start_date="2024-10-22",  # NBA season start
)
```

### Attaching Partitions to Assets

```python
@dg.asset(
    partitions_def=daily_partitions,
    backfill_policy=dg.BackfillPolicy.multi_run(
        max_partitions_per_run=10  # Process up to 10 dates per run
    ),
)
def my_asset(context: dg.AssetExecutionContext):
    partition_date = context.partition_key  # e.g., "2024-11-15"
    # Process data for this specific date
```

### Backfill Policy

The `BackfillPolicy` controls how partitions are processed during a backfill:

```python
# Process multiple partitions in separate runs (good for API rate limits)
backfill_policy=dg.BackfillPolicy.multi_run(max_partitions_per_run=10)

# Process all selected partitions in a single run (good for bulk operations)
backfill_policy=dg.BackfillPolicy.single_run()
```

### Running a Backfill

In the Dagster UI:
1. Navigate to an asset
2. Click "Materialize" > "Backfill"
3. Select date range (e.g., entire 2024-25 NBA season)
4. Dagster automatically chunks the range based on your `BackfillPolicy`

### Partition-Aware dbt

The `PartitionedDbtComponent` passes the partition date to dbt as a variable:

```python
dbt_vars = {"execution_date": partition_date}
yield from dbt.cli(
    ["build", "--vars", str(dbt_vars)],
    context=context,
).stream()
```

In dbt models, you can then use:
```sql
WHERE game_date = '{{ var("execution_date") }}'
```

---

## How dbt Integration Works

### dbt Project Setup

The dbt project lives in `dbt_project/` and uses DuckDB as the local warehouse:

```yaml
# profiles.yml
nba_analytics:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: nba_analytics.duckdb
```

### Model Layers

| Layer | Directory | Purpose |
|-------|-----------|---------|
| **Staging** | `models/staging/` | Clean and type raw API data |
| **Marts** | `models/marts/` | Business logic, fact/dimension tables |
| **Reports** | `models/reports/` | Tableau-ready aggregations |

### Connecting API Sources to dbt

dbt sources in `staging/schema.yml` must match the upstream asset keys:

```yaml
sources:
  - name: nba_raw          # Matches AssetKey(["nba_raw", ...])
    tables:
      - name: games         # Matches AssetKey(["nba_raw", "games"])
      - name: player_stats  # Matches AssetKey(["nba_raw", "player_stats"])
      - name: team_stats    # Matches AssetKey(["nba_raw", "team_stats"])
```

This automatically creates the dependency: `nba_raw/games -> stg_games`

### dbt as a Component

Instead of using the built-in `DbtProjectComponent`, this project uses a custom `PartitionedDbtComponent` that adds:

- Daily partitions to all dbt models
- Partition-aware variable injection (`execution_date`)
- Backfill policy for concurrency control
- Demo mode support with local DuckDB profiles

```yaml
# defs.yaml
type: dbt_partitions_components.components.partitioned_dbt_component.PartitionedDbtComponent

attributes:
  dbt_project_dir: dbt_project
  partition_start_date: "2024-10-22"
  max_partitions_per_run: 10
  demo_mode: true
```

---

## Schedules

Four schedules orchestrate the daily pipeline:

| Schedule | Cron | Selection | Purpose |
|----------|------|-----------|---------|
| `nba_daily_ingestion` | `0 6 * * *` | `group:nba_raw_ingestion` | Fetch latest NBA data |
| `nba_dbt_daily_build` | `30 6 * * *` | `kind:dbt` | Transform data through dbt |
| `nba_tableau_refresh` | `0 7 * * *` | `group:tableau_dashboards` | Refresh Tableau extracts |
| `nba_weekly_full_refresh` | `0 2 * * 0` | `*` | Full pipeline rebuild (Sundays) |

Schedules use **asset selection syntax** instead of hardcoded asset keys, making them resilient to changes in the asset graph.

---

## Demo Mode

All components support `demo_mode: true` in their YAML configuration. When enabled:

- **NBA API Component**: Generates realistic synthetic NBA data (game scores, player stats, team records) using seeded random generators for deterministic results
- **dbt Component**: Uses local DuckDB profile instead of production warehouse
- **Tableau Component**: Simulates API calls and returns mock refresh metadata

To switch to production, set `demo_mode: false` in each component's `defs.yaml` and configure the real connection credentials.

---

## Validation Commands

```bash
# Validate all component YAML and definitions load correctly
uv run dg check defs

# List all assets with their dependencies
uv run dg list defs

# Parse dbt project (needed after model changes)
uv run dbt parse --project-dir dbt_project --profiles-dir dbt_project

# Check dependency chain in detail
uv run dg list defs --json | python -c "
import sys, json
data = json.load(sys.stdin)
for a in data['assets']:
    deps = a.get('deps', [])
    print(f\"{a['key']} <- {', '.join(deps) if deps else '(source)'}\")
"
```

---

## Extending This Project

### Adding a New API Table

Add a table entry to `nba_api_ingestion/defs.yaml`:

```yaml
tables:
  - name: playoffs
    endpoint: games
    description: "NBA playoff game data"
    expected_row_count: 4
```

### Adding a New dbt Model

1. Create the SQL file in the appropriate `dbt_project/models/` subdirectory
2. Add it to the corresponding `schema.yml`
3. Run `uv run dbt parse --project-dir dbt_project --profiles-dir dbt_project`
4. Run `uv run dg check defs` to verify

### Adding a New Tableau Dashboard

Add a workbook entry to `tableau_dashboard/defs.yaml`:

```yaml
workbooks:
  - name: nba_game_predictions
    workbook_id: "wb-predictions-003"
    description: "ML-powered game outcome predictions"
    deps:
      - "rpt_team_standings"
      - "rpt_player_rankings"
```

---

## Learn More

- [Dagster Components Guide](https://docs.dagster.io/guides/build/projects/components)
- [Dagster Partitions](https://docs.dagster.io/concepts/partitions-schedules-sensors/partitions)
- [Dagster + dbt Integration](https://docs.dagster.io/integrations/dbt)
- [Dagster University](https://courses.dagster.io/)
