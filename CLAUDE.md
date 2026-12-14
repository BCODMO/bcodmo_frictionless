# bcodmo_frictionless

- Editing `bcodmo_frictionless/step_schema/schemas/`? bcodmo_llm_api keeps a
  copy of those files. Sync it as the README's "Step key validation" section
  describes, and commit it there too.
- Changing a processor's behavior? laminar_server's tests run real
  bcodmo_frictionless processors too (e.g. `tests/test_pipeline_sample.py`), so
  run its suite as well as this repo's.
