# Campaign mapping demo

Use these files for the specification-to-dbt demonstration:

- [examples/live-demo-runbook.md](live-demo-runbook.md)
- [examples/workspace-genie-prompts.md](workspace-genie-prompts.md)

The demo compares the specifications with implementation code, writes corrected layer workbooks and
an inconsistency report, then generates dbt in an existing or new target project.

The scripts below run an already emitted dbt project. They do not regenerate specifications or
contracts.

Set `PROJECT` to an emitted dbt project. Set `WAREHOUSE` to a SQL warehouse ID. Select a Databricks
profile before you run the command.

```bash
PROJECT=/path/to/emitted-project WAREHOUSE=warehouse-id \
  bash examples/run_campaign_demo.sh selected-profile main
```

Run every model:

```bash
python scripts/run_live_demo.py \
  --project /path/to/emitted-project \
  --profile selected-profile \
  --catalog main \
  --source-schema campaign_demo_source \
  --model-schema campaign_demo_model \
  --warehouse warehouse-id \
  --all
```

Use a U2M OAuth profile. The source and model schemas must have disposable names and must be
different. The runner reports created schemas and tables. It does not delete them.
