# etl_cex

## Getting started

### Installing dependencies

Ensure [`uv`](https://docs.astral.sh/uv/) is installed following their [official documentation](https://docs.astral.sh/uv/getting-started/installation/).

Create a virtual environment, and install the required dependencies using _sync_:

```bash
uv sync
```

Then, activate the virtual environment:

| OS      | Command                     |
| ------- | --------------------------- |
| MacOS   | `source .venv/bin/activate` |
| Windows | `.venv\Scripts\activate`    |

### Running Dagster

Start the Dagster UI web server:

```bash
uv run dg dev
```

Open http://localhost:3000 in your browser to see the project.

### Dagster x dbt built in

The linage from dbt is parse and handle as asset with the new `DbtProjectComponent`
![data-lineage](./assets/dbt_dagster_lineage.png)

### Further Readings

- For dbt project setup from analytical use cases, please see [dbt/README.md](./dbt/README.md)
- For architecture level design, please see [ARCHITECTURE.md](./ARCHITECTURE.md)
