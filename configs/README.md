# Workflow launch configs (Run Queue → Seqera)

One folder per workflow that the dashboard's **Run Queue** page can launch on Seqera Platform.
The folder name is the `workflow_alt` the results are filed under (e.g. `phoenix`, `vaper`).
Folders starting with `_` are examples and are ignored.

```
configs/<workflow>/launch.json      how to launch it (required)
configs/<workflow>/nextflow.config  default Nextflow config added to every launch (optional)
```

## launch.json

Either name a pipeline already set up in the Seqera **Launchpad**. Its saved repository, revision,
compute environment, work directory, parameters and config are the starting point:

```json
{"launchpad": "phoenix"}
```

or give the pipeline directly:

```json
{
  "pipeline": "https://github.com/CDCgov/phoenix",
  "revision": "v2.1.1",
  "compute_env_id": "<Seqera compute environment ID>",
  "work_dir": "s3://<work bucket>/work"
}
```

Optional in both:

| Key | Meaning |
|---|---|
| `params` | Pipeline parameters (JSON object), e.g. `{"kraken2db": "s3://.../k2db"}` |
| `profiles` | Nextflow config profiles, e.g. `["aws"]` |
| `input_param` | Parameter that receives the manifest path (default `input`) |
| `outdir_param` | Parameter that receives the run folder (default `outdir`) |
| `pre_run_script` | Script Seqera runs before Nextflow starts |

Precedence: Launchpad settings < `launch.json` < the manifest and output folder, which are always set:

```
--input  s3://<prod bucket>/workflow/<workflow>/runs/<run>/manifest.csv
--outdir s3://<prod bucket>/workflow/<workflow>/runs/<run>
```

so prod2res picks the results up exactly as for other production runs.

## nextflow.config

Plain Nextflow config, appended after the Launchpad's own config text, e.g. process resources,
`aws.batch` settings or `params` defaults. Changes take effect for the next launch once the dashboard is
redeployed (the folder is copied in by `dashboard/build-rsconnect.sh`).

## Seqera settings

- Access token: the `<stack>/seqera` secret
  (`helpers/waphl_config.py put-secret seqera seqera.json`, with `{"access_token": "..."}`)
- Workspace and API: `helpers/waphl_config.py set seqera.workspace_id=<id>`
  (`seqera.api_url` defaults to `https://api.cloud.seqera.io`)
