# query_model Tool

Query a semantic model with support for filters and time dimensions.

## Critical Usage Rules

1. **ALWAYS call get_model() first** to see available dimensions and measures
2. **Use correct dimension/measure names**:
   - For joined models, names MUST include table prefix (e.g., "orders.created_at")
   - Check get_model() output - if you see dots in names, the model is joined
3. **When using time_grain, MUST include the time dimension in dimensions list**:
    CORRECT: dimensions=["orders.created_at"], time_grain="year"
   L WRONG: dimensions=[], time_grain="year"  # Missing time dimension!
4. **For filters with lists, use "values" (plural), not "value"**:
    CORRECT: {"field": "status", "operator": "in", "values": ["active", "pending"]}
   L WRONG: {"field": "status", "operator": "in", "value": ["active", "pending"]}

## Arguments

- **model_name** (string, required): Name of the model to query
- **dimensions** (list[string], optional): List of dimension names to group by (e.g., ['orders.region', 'flights.destination'])
- **measures** (list[string], optional): List of measure names to aggregate (e.g., ['orders.total_sales', 'flights.avg_distance'])
- **filters** (list[dict], optional): List of JSON filter objects (see Filter Structure below)
- **order_by** (list[list[string]], optional): List of [field, direction] pairs for sorting (e.g., [['orders.total_sales', 'desc']])
- **limit** (integer, optional): Maximum number of rows to return
- **time_grain** (string, optional): Time grain for aggregating ALL time dimensions (e.g., "month", "year", or "TIME_GRAIN_MONTH")
- **time_grains** (dict, optional): Per-dimension time grains (e.g., {"order_date": "month", "ship_date": "quarter"}). Cannot be used with time_grain.
- **time_range** (dict, optional): Time range filter with 'start' and 'end' keys (ISO 8601 format)
- **chart_spec** (dict, optional): Chart specification for generating visualizations (see Chart Specification below)

## Filter Structure

### Simple Filter

```json
{
    "field": "dimension_name",
    "operator": "=",
    "value": "single_value"
}
```

For 'in'/'not in' operators:
```json
{
    "field": "dimension_name",
    "operator": "in",
    "values": ["val1", "val2"]
}
```

### Important Operator Guidelines

- Equality: Use "=" (preferred), "eq", or "equals" - all work identically
- Text matching: Use "ilike" (case-insensitive) instead of "like" for better results
- List membership: "in" requires "values" field (array), NOT "value"
- Negated list: "not in" requires "values" field (array), NOT "value"
- Pattern matching: "ilike" and "not ilike" support wildcards (%, _)
- Null checks: "is null" and "is not null" need no value/values field

### Available Operators

- "=" / "eq" / "equals": exact match (use "value")
- "!=": not equal (use "value")
- ">", ">=", "<", "<=": comparisons (use "value")
- "in": value is in list (use "values" array)
- "not in": value not in list (use "values" array)
- "ilike": case-insensitive pattern match (use "value" with % wildcards)
- "not ilike": negated case-insensitive pattern (use "value" with % wildcards)
- "like": case-sensitive pattern match (use "value" with % wildcards)
- "not like": negated case-sensitive pattern (use "value" with % wildcards)
- "is null": field is null (no value/values needed)
- "is not null": field is not null (no value/values needed)

### Common Mistakes to Avoid

1. Don't use "value" with "in"/"not in" - use "values" array instead
2. Don't filter on measures - only filter on dimensions
3. Don't use .month(), .year() etc. - use time_grain parameter instead
4. For case-insensitive text search, prefer "ilike" over "like"

### Compound Filter (AND/OR)

```json
{
    "operator": "AND",
    "conditions": [
        {
            "field": "country",
            "operator": "equals",
            "value": "US"
        },
        {
            "field": "tier",
            "operator": "in",
            "values": ["gold", "platinum"]
        },
        {
            "field": "name",
            "operator": "ilike",
            "value": "%john%"
        }
    ]
}
```

### Filter Examples

Simple filters:
```json
[
    {"field": "status", "operator": "in", "values": ["active", "pending"]},
    {"field": "name", "operator": "ilike", "value": "%smith%"},
    {"field": "created_date", "operator": ">=", "value": "2024-01-01"},
    {"field": "email", "operator": "not ilike", "value": "%spam%"}
]
```

Complex nested filter with time ranges:
```json
[{
    "operator": "AND",
    "conditions": [
        {
            "operator": "AND",
            "conditions": [
                {"field": "order_date", "operator": ">=", "value": "2024-01-01"},
                {"field": "order_date", "operator": "<", "value": "2024-04-01"}
            ]
        },
        {"field": "customer.country", "operator": "eq", "value": "US"}
    ]
}]
```

## Time Grain

Time grain for aggregating time-based dimensions.

IMPORTANT: Instead of trying to use .month(), .year(), .quarter() etc. in filters,
use time_grain or time_grains parameter to aggregate by time periods. The system will
automatically handle time dimension transformations.

### Available Time Grains

Both short and long forms are accepted: "month" or "TIME_GRAIN_MONTH"

- year / TIME_GRAIN_YEAR
- quarter / TIME_GRAIN_QUARTER
- month / TIME_GRAIN_MONTH
- week / TIME_GRAIN_WEEK
- day / TIME_GRAIN_DAY
- hour / TIME_GRAIN_HOUR
- minute / TIME_GRAIN_MINUTE
- second / TIME_GRAIN_SECOND

### Examples

- For monthly data: time_grain="month"
- For yearly data: time_grain="year"
- For daily data: time_grain="day"

### Per-Dimension Grains

Use time_grains (dict) when different time dimensions need different grains:
```python
query_model(
    model_name="orders",
    dimensions=["orders.order_date", "orders.ship_date"],
    measures=["orders.total_sales"],
    time_grains={"orders.order_date": "month", "orders.ship_date": "quarter"}
)
```

Then filter using the time_range parameter or regular date filters like:
```json
{"field": "date_column", "operator": ">=", "value": "2024-01-01"}
```

## Time Range

Optional time range filter with format:
```json
{
    "start": "2024-01-01T00:00:00Z",
    "end": "2024-12-31T23:59:59Z"
}
```

Using time_range is preferred over using filters for time-based filtering because:
1. It automatically applies to the model's primary time dimension
2. It ensures proper time zone handling with ISO 8601 format
3. It's more concise than creating complex filter conditions
4. It works seamlessly with time_grain parameter for time-based aggregations

## Chart Specification

Chart specification dictionary for generating visualizations.

Format: `{"backend": "altair"|"plotly"|"plotext", "spec": {...}, "format": "json"|"static"|"interactive"}`

When provided, returns both data and chart: `{"records": [...], "chart": {...}}`
When None, returns only data: `{"records": [...]}`

### Backend Options

- "altair": Vega-Lite charts (default, works everywhere)
- "plotly": Plotly charts (interactive, rich features)
- "plotext": Terminal charts (ASCII, for CLI display)

### Format Options

- "json": Returns chart specification as JSON (serializable)
- "static": Returns static image (PNG/SVG)
- "interactive": Returns interactive chart object

### Spec Examples

- `{"mark": "bar"}` - Bar chart
- `{"mark": "line"}` - Line chart
- `{"mark": "point"}` - Scatter plot
- `{"title": "My Chart"}` - Add title
- `{"width": 600, "height": 400}` - Set size

### Complete Example

```json
{
    "backend": "altair",
    "spec": {"mark": "line", "title": "Monthly Trends"},
    "format": "json"
}
```

## Period-over-Period Comparisons

For WoW, MoM, QoQ, YoY, or custom period-vs-period analysis, prefer the dedicated `compare_periods` tool instead of trying to force everything through `query_model`. It returns `{measure}_current`, `{measure}_previous`, `{measure}_delta`, and `{measure}_pct_change` columns in one response.

Example:
```python
compare_periods(
    model_name="orders",
    dimensions=["orders.region"],
    measures=["orders.total_sales"],
    current_time_range={"start": "2024-02-01", "end": "2024-02-29"},
    previous_time_range={"start": "2024-01-01", "end": "2024-01-31"},
    order_by=[["total_sales_delta", "desc"]]
)
```

To compare bucket by bucket, add the time dimension to `dimensions` and pass a `time_grain`:
```python
compare_periods(
    model_name="orders",
    dimensions=["orders.order_date"],
    measures=["orders.total_sales"],
    current_time_range={"start": "2024-01-01", "end": "2024-03-31"},
    previous_time_range={"start": "2023-01-01", "end": "2023-03-31"},
    time_grain="TIME_GRAIN_MONTH",
    order_by=[["order_date", "asc"]]
)
```
Each row compares the buckets at the same position in both ranges: `order_date` is the current bucket and `order_date_previous` the one it is compared with. If one range has more buckets, the extra rows have a null date, delta and pct_change: do not read them as a drop to zero.

Use `query_model` when you only need a single period or want to build your own windowed analysis.

## Common Query Patterns

### Simple Aggregation

```python
query_model(
    model_name="orders",
    dimensions=["orders.category"],
    measures=["orders.total_sales"]
)
```

### Time-based Aggregation

MUST include time dimension in dimensions list:
```python
query_model(
    model_name="orders",
    dimensions=["orders.created_at"],  #  REQUIRED when using time_grain
    measures=["orders.total_sales"],
    time_grain="year",
    order_by=[["orders.created_at", "asc"]]
)
```

### With Filters

```python
query_model(
    model_name="orders",
    dimensions=["orders.region"],
    measures=["orders.total_sales"],
    filters=[
        {"field": "orders.status", "operator": "in", "values": ["completed", "shipped"]},
        {"field": "orders.amount", "operator": ">", "value": 100}
    ]
)
```

## Returns

When chart_spec is None: Query results as JSON string `{"records": [...]}`
When chart_spec is provided: JSON with both records and chart `{"records": [...], "chart": {...}}`

## Common Errors and Solutions

- "'Table' object has no attribute 'column_name'": Check column names in get_model()
- "Column 'X' not found": You used unprefixed name in joined model (add table prefix)
- "time_range requires a time dimension": Add time dimension to dimensions parameter
