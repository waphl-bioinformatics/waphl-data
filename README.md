## Data Transfer Workflow

```mermaid
flowchart TD
    %% ---------- Shared storage ----------
    SRC[("Source Bucket")]
    DST[("Dest Bucket")]
    TERRA[("Terra.bio<br/>Google Cloud")]

    %% ---------- AWS to AWS ----------
    subgraph AWS2AWS["AWS &rarr; AWS Workflow"]
        S3EVT{{"S3 Event Rule<br/>(suffix match)"}}
        GATHER["Gather Lambda<br/>prod2res-gather"]
        GQ[["Gather Queue<br/>(SQS)"]]
        DLQ[["Gather DLQ"]]
        COPY["Copy Lambda<br/>prod2res-cp"]
    end

    %% ---------- Terra to AWS ----------
    subgraph TERRA2AWS["Terra &rarr; AWS Workflow"]
        TCRON{{"Cron Rule<br/>rate(2 hours)"}}
        TGATHER["Terra Gather Lambda<br/>prod2res-terra-gather"]
        TQUEUE[["Batch Job Queue"]]
        TCOMPUTE["Fargate Spot<br/>Compute Env"]
        TJOB["Terra Copy Batch Job<br/>prod2res-terra-cp"]
        TLOG[/"CloudWatch<br/>Log Group"/]
        TCACHE[("Transferred-runs cache<br/>(in Dest Bucket)")]
    end

    %% ---------- Interim GBA (temporary) ----------
    subgraph GBA["Interim GBA Export &mdash; TEMPORARY (disabled)"]
        GCRON{{"Schedule Rule<br/>(DISABLED)"}}
        GBAFN["Interim GBA Lambda<br/>interim-gba"]
    end

    %% ---------- AWS to AWS flows ----------
    SRC -- "object created \n(trigger file)" --> S3EVT
    S3EVT --> GATHER
    GATHER -- "gather list of files for transfer" --> SRC
    GATHER -- "check if files already exist / write to metadata table" --> DST
    GATHER -- "submit transfer jobs (batches of file lists)" --> GQ
    GQ -. "after 3 failures" .-> DLQ
    GQ -- "initiate file transfer" --> COPY
    SRC -- "copy files (read)" --> COPY
    COPY -- "copy files (write)" --> DST

    %% ---------- Terra to AWS flows ----------
    TCRON --> TGATHER
    TGATHER -. "query run status (FireCloud API)" .-> TERRA
    TGATHER -. "query cache<br/>(skip transferred runs)" .-> TCACHE
    TGATHER -- "submit job" --> TQUEUE
    TCACHE  -.-> TGATHER
    TQUEUE --> TCOMPUTE
    TCOMPUTE --> TJOB
    TERRA   -.-> TGATHER
    TERRA -- "copy files (read)" --> TJOB
    TJOB -- "copy files (write)" --> DST
    TJOB -- "update cache" --> TCACHE
    TJOB -- "logs" --> TLOG

    %% ---------- Interim GBA flows ----------
    GCRON --> GBAFN
    GBAFN -- "read Delta table<br/>(workflow_alt=phoenix)" --> DST
    GBAFN -- "write tables/gba.csv" --> DST

    %% ---------- Styling ----------
    classDef bucket fill:#e8f0fe,stroke:#4285f4,color:#111,font-weight:bold;
    class SRC,DST,TERRA,TCACHE bucket;

    classDef api fill:#fef7e0,stroke:#f9ab00,color:#111;

    style GBA fill:#f5f5f5,stroke:#999,stroke-dasharray:5 5,color:#555;
    style GCRON fill:#eeeeee,stroke:#999,stroke-dasharray:4 4;
    style GBAFN fill:#eeeeee,stroke:#999,stroke-dasharray:4 4;
```
## Results Inspection & Reporting Workflow

```mermaid
flowchart TD
    %% ---------- Storage in Dest Bucket ----------
    subgraph DEST["Destination Bucket (from transfer pipeline)"]
        DATA[("data/<br/>transferred files")]
        META[("tables/metadata<br/>Delta table<br/>partitions: workflow, inspected")]
        RESULTS[("tables/results<br/>Delta table")]
        SCHEME{{"workflow scheme<br/>(JSON)"}}
    end

    %% ---------- Dashboard ----------
    subgraph DASH["Inspect Dashboard (Streamlit)"]
        SELECT["Select workflow<br/>+ Check Queue"]
        QUEUE["Build queue<br/>uninspected files"]
        BUILD["Build result table"]
        QC["Pre-check with<br/>QC criteria"]
        REVIEW["Reviewer accepts /<br/>rejects each row"]
        CONFIRM["Confirm submission"]
    end

    USER(["Reviewer"])

    %% ---------- Queue construction ----------
    QUEUE  -. "query: workflow_alt = X<br/>AND inspected = false" .-> META
    META -.-> QUEUE
    SELECT --> QUEUE
    USER --> SELECT

    %% ---------- Result table construction ----------
    QUEUE --> BUILD
    SCHEME -- "identify reportable files<br/>(pattern → type)" --> BUILD
    DATA -- "read summary files" --> BUILD
    SCHEME -- "summary_columns<br/>to include" --> BUILD
    BUILD --> QC
    SCHEME -- "qc_criteria" --> QC

    %% ---------- Review + submit ----------
    QC -- "pre-marked accept/reject" --> REVIEW
    USER -- "adjust decisions" --> REVIEW
    REVIEW --> CONFIRM

    %% ---------- Writes on submit ----------
    CONFIRM -- "write decisions<br/>(status, inspected_by/at,<br/>+ summary columns)" --> RESULTS
    CONFIRM -- "mark inspected = true" --> META

    %% ---------- Styling ----------
    classDef store fill:#e8f0fe,stroke:#4285f4,color:#111,font-weight:bold;
    class DATA,META,RESULTS store;

    classDef scheme fill:#fef7e0,stroke:#f9ab00,color:#111;
    class SCHEME scheme;

    classDef actor fill:#e6f4ea,stroke:#34a853,color:#111,font-weight:bold;
    class USER actor;

    style DEST fill:#f8faff,stroke:#4285f4,stroke-dasharray:4 4;
    style DASH fill:#fafafa,stroke:#666;
```

## BaseSpace Sync & Samplesheet Builder

```mermaid
flowchart TD
    BS[("BaseSpace<br/>(one or more environments)")]
    SEC[/"Secrets Manager<br/>&lt;stack&gt;/basespace"/]
    DST[("Dest Bucket")]

    subgraph BS2RES["BaseSpace &rarr; AWS Workflow (bs2res)"]
        BCRON{{"Cron Rule<br/>rate(1 hour)"}}
        BGATHER["Gather Lambda<br/>bs2res-gather"]
        BJOB["Copy Batch Job<br/>bs2res-cp"]
        BCACHE[("tables/cache/basespace<br/>one row per FASTQ generation")]
    end

    subgraph DASH["Run Queue page (Streamlit)"]
        READY["In queue / Not in queue"]
        SHEET["Launch on Seqera<br/>manifest.csv in the run folder"]
    end

    BCRON --> BGATHER
    SEC -.-> BGATHER
    BGATHER -. "runs, FASTQ generations,<br/>sample sheet checksum" .-> BS
    BGATHER -. "new or requeued?" .-> BCACHE
    BGATHER -- "submit job" --> BJOB
    BS -- "lane FASTQs (streamed)" --> BJOB
    BJOB -- "data/id=&lt;biosample&gt;/workflow=basespace/…<br/>&lt;biosample&gt;_R1/_R2.fastq.gz" --> DST
    BJOB -- "metadata, samplesheet tables" --> DST
    BJOB -- "status" --> BCACHE
    DST -.-> READY
    READY --> SHEET
    SHEET -- "tables/launches, tables/queue" --> DST
    SHEET -- "workflow/&lt;workflow&gt;/runs/&lt;run&gt;/manifest.csv" --> PRODB[("Prod Bucket")]
    SHEET -. "POST /workflow/launch" .-> SEQ[["Seqera Platform"]]
```

**What it does**

- `bs2res-gather` (hourly) checks every configured BaseSpace environment for runs created in the last
  `BaseSpaceLookbackDays`. Each run's newest FASTQ generation (BaseSpace app session) is fingerprinted from
  its dataset IDs and the sample sheet checksum, so a **requeue is picked up as a new generation** rather than
  skipped. Up to 3 copy jobs are submitted per invocation; the rest wait as `queue` in the cache.
- `bs2res-cp` merges each biosample's lane files into `<biosample>_R1.fastq.gz` / `_R2.fastq.gz` by joining
  the gzip bytes (no recompression), streamed straight into S3 (no local disk). R1 and R2 read counts must
  match or the sample isn't recorded. It also stores `SampleSheet*.csv`, `RunInfo.xml`, `RunParameters.xml`
  and a `<run>_manifest.json`, and parses the sample sheet (v1 and v2, any `<App>_Data` section) into
  `tables/samplesheet/`. Every file of a generation shares the generation's timestamp, so a requeue never
  overwrites the previous one.
- BaseSpace read sets are `workflow=basespace`, `type=raw_reads`, `reportable=false`: tracked, not reviewed.
  `schemes/basespace.json` sets `"inspect": false`, which hides them from Inspect Results.
- **Run Queue** (dashboard) holds the read sets waiting to be run, in one shared queue. New read sets join it
  automatically (a requeued run's new generation too); launching takes samples out; anyone can take samples out
  or put samples or whole BaseSpace runs back. "Workflows already run on this sample" lists the `workflow_alt`
  values recorded for the sample ID in the metadata and results tables. State is in `tables/queue/` and
  `tables/launches/`.
- **Launching** a selection writes `manifest.csv` (`sample,fastq_1,fastq_2` with the results-bucket read paths)
  to `s3://<prod bucket>/workflow/<workflow>/runs/<run>/` and starts the pipeline on Seqera Platform with that
  folder as `--outdir`, so prod2res collects the results as for any production run. How each workflow is
  launched (a Seqera Launchpad pipeline, or a repository + compute environment) and its default Nextflow config
  live in `configs/<workflow>/` (see `configs/README.md`). "Write manifest only" skips Seqera.
- **Raw reads aren't stored twice.** When a run's `manifest.csv` names reads already under the results
  bucket's `data/`, `prod2res-gather` doesn't copy them; it writes a *reference row* (`origin == current`)
  pointing at the stored object. `validate` accepts reference rows (M3/M4/R2).

**Setup**

1. Create ECR repositories `bs2res-gather` and `bs2res-cp`.
2. Set `ENABLE_BASESPACE=true` in `stacks/update-stack.sh` and run it. The stack creates an empty
   `<stack>/basespace` secret.
3. Put the BaseSpace environments in it (one access token each), then check:
   ```bash
   PYTHONPATH=src python helpers/waphl_config.py put-secret basespace basespace.json
   PYTHONPATH=src python helpers/waphl_config.py status
   ```
   where `basespace.json` is
   ```json
   {"environments": [
     {"name": "main", "api_server": "https://api.basespace.illumina.com", "access_token": "…"},
     {"name": "euc1", "api_server": "https://api.euc1.sh.basespace.illumina.com", "access_token": "…"}
   ]}
   ```
   Delete the file afterwards.

**Seqera launches** need, once: the access token
(`helpers/waphl_config.py put-secret seqera seqera.json` with `{"access_token": "..."}`), the workspace
(`helpers/waphl_config.py set seqera.workspace_id=<id>`), and a `configs/<workflow>/launch.json` per workflow,
then a dashboard redeploy. The dashboard's AWS key needs `secretsmanager:GetSecretValue` on `<stack>/seqera` and
`s3:ListBucket`/`s3:PutObject`/`s3:DeleteObject` on the production bucket's `workflow/` prefix.

**Testing or debugging locally:** `helpers/bs2res_local.py` runs the same code on your machine against the real
BaseSpace API, writing nothing to AWS. `inspect` shows every step for one run (FASTQ generations, files per sample
and read, files that don't match the Illumina naming pattern, the sample sheet); `copy --samples 2` runs the copy
job into a local folder.

```bash
PYTHONPATH=src python helpers/bs2res_local.py runs
PYTHONPATH=src python helpers/bs2res_local.py inspect --run <run id>
PYTHONPATH=src python helpers/bs2res_local.py copy --run <run id> --out ./bs2res-test --samples 2
```

To re-sync specific runs regardless of the cache, invoke `bs2res-gather` with
`{"runs": [{"env": "main", "run_id": "123456789"}], "force": true}`.

## Secrets and configuration

Nothing sensitive is passed in environment variables or stored in S3. The stack creates three places for
values, empty, and keeps them if the stack is ever deleted:

| What | Where | Holds |
|---|---|---|
| Settings | SSM parameter `/<stack>/config` | JSON: Terra project and workspaces, BaseSpace and GBA options. Anything left out uses the default in `src/shared/config.py`. |
| Google credentials | Secret `<stack>/google-credentials` | The credentials JSON for Terra.bio and GCS (service-account key or authorized-user credentials). |
| BaseSpace tokens | Secret `<stack>/basespace` | Created only with `EnableBaseSpace=true`. |
| Seqera token | Secret `<stack>/seqera` | `{"access_token": "..."}` for launching from the Run Queue. |

The stack also publishes `/<stack>/stack` (buckets, queues, job definitions, secret ARNs) so the dashboard and
helpers only need `WAPHL_STACK=<stack name>`. Lambdas and Batch jobs still get stack resource names
(`DEST_BUCKET`, `JOB_QUEUE`, …) and per-job inputs (`BS_RUN_ID`, `TERRA_SUBMISSIONID`, …) as environment
variables: those are names and job parameters, not secrets. Each function's role can read only the secret and
parameter it uses.

**How credentials are used:** Terra jobs read the Google secret when they start. GCS clients get the credentials
in memory. The Terra API library only reads a file, so for it the JSON is written to a temporary file only that
process can read, which is deleted when the process exits. Lambdas cache settings and secrets for 15 minutes,
so an edited setting or a rotated credential takes effect without a redeploy.

**Changing settings or credentials** (`helpers/waphl_config.py`; values are checked before writing, and secret
values are never printed):

```bash
export WAPHL_STACK=waphl-prod2res
PYTHONPATH=src python helpers/waphl_config.py status                   # what's set
PYTHONPATH=src python helpers/waphl_config.py show                     # settings in effect, defaults included
PYTHONPATH=src python helpers/waphl_config.py set terra.project=my-proj terra.workspaces=ws1,ws2
PYTHONPATH=src python helpers/waphl_config.py unset bs2res.lookback_days
PYTHONPATH=src python helpers/waphl_config.py put-secret google key.json
```

Settings keys: `terra.project`, `terra.workspaces`, `terra.max_new_runs`, `terra.exclude_workflow_patterns`;
`bs2res.lookback_days`, `bs2res.max_new_runs`, `bs2res.run_statuses`, `bs2res.dataset_types`, `bs2res.reads`,
`bs2res.max_workers`, `bs2res.count_reads`, `bs2res.part_size_mb`; `interim_gba.workflows`,
`interim_gba.output_key`; `seqera.workspace_id`, `seqera.api_url`.

**Moving from the old setup** (Google key file in S3, Terra project/workspaces as stack parameters):

1. Deploy the stack with this version. Until step 2 the Terra gather Lambda finds no workspaces and does nothing.
2. Copy the S3 key file and Terra settings into the new secret and config, then delete the S3 file:
   ```bash
   PYTHONPATH=src python helpers/waphl_config.py migrate --terra-project <project> --terra-workspaces ws1,ws2
   PYTHONPATH=src python helpers/waphl_config.py migrate --terra-project <project> --terra-workspaces ws1,ws2 \
       --apply --delete-s3-credentials
   ```
   If the results bucket is versioned, delete the old versions of
   `assets/google-cloud/application_default_credentials.json` too.
3. Redeploy the dashboard (`dashboard/build-rsconnect.sh`). It now needs only `WAPHL_STACK`, and its AWS key
   needs `ssm:GetParameter` on `/<stack>/stack` and `/<stack>/config`.

**Interim GBA export (temporary):** it writes to `interim_gba.output_key` (default `tables/gba.csv`). To test it
without touching the real file, point it at a test file first, then turn its schedule on with
`INTERIM_GBA_SCHEDULE_STATE=ENABLED` in `stacks/update-stack.sh`:

```bash
PYTHONPATH=src python helpers/waphl_config.py set interim_gba.output_key=tables/gba.test.csv
aws lambda invoke --function-name interim-gba /tmp/out.json      # one run now, without waiting for the schedule
```

When it's ready, `unset interim_gba.output_key` to write `tables/gba.csv` again.

**Local runs and tests:** `WAPHL_CONFIG_FILE` (a settings JSON file), `GOOGLE_CREDENTIALS_FILE` (a key file) and
`BASESPACE_ENVIRONMENTS` (JSON) replace the parameter and secrets. The old variable names (`TERRA_PROJECT`,
`TERRA_WORKSPACES`, `LOOKBACK_DAYS`, …) still override single settings.

## Repairing gaps in the results table

`helpers/repair_results.py` checks results rows for missing **raw reads**, **assemblies** and **species**,
for the rows that should have them (VAPER rows with no reference aren't expected to have an assembly or a
species), and fills them:

- **Raw reads and assemblies**: looked for first in the metadata table (same workflow, run and sample),
  matching on type or on the scheme's file patterns; then in the data dir
  (`data/id=<sample>/workflow=<w>/run=<run>/...`). Files found in the data dir are added to the metadata
  table; metadata rows that get used are marked reportable and inspected (by `repair_results`) with the
  right type.
- **Species**: read from the row's summary file the same way the Inspect page reads it. If the row has no
  summary file, it's looked for the same way first and recorded on the row when found.

Other files and summary values aren't checked. Only empty cells are filled. Ambiguous cases (two possible
summary files) and files recorded in the metadata table but missing from the bucket are reported, not guessed.

```bash
PYTHONPATH=src python helpers/repair_results.py --bucket <res-bucket>                      # dry run + report
PYTHONPATH=src python helpers/repair_results.py --bucket <res-bucket> --workflow-alt phoenix --run <run>
PYTHONPATH=src python helpers/repair_results.py --bucket <res-bucket> --overview         # list rows with gaps only
PYTHONPATH=src python helpers/repair_results.py --bucket <res-bucket> --accepted-only    # accepted results only
PYTHONPATH=src python helpers/repair_results.py --bucket <res-bucket> --apply
```

The report (`repair_report.csv`) has one line per gap with its outcome. `--apply` prints each table's version
before writing so it can be restored.
