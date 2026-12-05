<!-- markdownlint-disable MD025 -->
<!-- markdownlint-disable MD022 -->
<!-- markdownlint-disable MD031 -->

# PY
```yaml
name: PY
runs_as: ETL
description: Python example
connection: "duckdb:"
active: true
```

## PYEX
```yaml
name: PYEX
description: Python example
file: delta_merge_script.py
cmd: python3 <fname>
active: true
```

```python delta_merge_script.py
print("Hello From Python!")
```
