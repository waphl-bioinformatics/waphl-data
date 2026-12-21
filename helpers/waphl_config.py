#!/usr/bin/env python3
"""
Show and change waphl-data settings and credentials (the stack creates them).

    /<stack>/config              settings (SSM parameter, JSON)
    <stack>/google-credentials   Google credentials JSON (Secrets Manager)
    <stack>/basespace            BaseSpace environments JSON (Secrets Manager)
    <stack>/seqera               Seqera Platform access token JSON (Secrets Manager)

Usage (repo root, AWS credentials allowed to read/write those):
  PYTHONPATH=src python helpers/waphl_config.py show
  PYTHONPATH=src python helpers/waphl_config.py set terra.project=my-proj terra.workspaces=ws1,ws2
  PYTHONPATH=src python helpers/waphl_config.py unset bs2res.lookback_days
  PYTHONPATH=src python helpers/waphl_config.py put-secret google key.json
  PYTHONPATH=src python helpers/waphl_config.py put-secret basespace basespace.json
  PYTHONPATH=src python helpers/waphl_config.py put-secret seqera seqera.json     # {"access_token": "..."}
  PYTHONPATH=src python helpers/waphl_config.py status

One-time move from the old setup (Google key file in S3, Terra settings as
stack parameters), after deploying the stack that creates the secrets:
  PYTHONPATH=src python helpers/waphl_config.py migrate \\
      --terra-project my-proj --terra-workspaces ws1,ws2            # dry run
  PYTHONPATH=src python helpers/waphl_config.py migrate ... --apply --delete-s3-credentials

Every command writes nothing unless it says so; `set`, `unset` and
`put-secret` write immediately, `migrate` only with --apply. Settings are
checked against src/shared/config.py before anything is written. Secret values
are never printed.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

import boto3

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from shared import config  # noqa: E402

DEFAULT_STACK = "waphl-prod2res"
OLD_GOOGLE_KEY = "assets/google-cloud/application_default_credentials.json"


def names(stack: str) -> dict:
    return {"config": f"/{stack}/config", "stack": f"/{stack}/stack",
            "google": f"{stack}/google-credentials", "basespace": f"{stack}/basespace",
            "seqera": f"{stack}/seqera"}


def read_config(ssm, name: str) -> dict:
    return json.loads(ssm.get_parameter(Name=name)["Parameter"]["Value"] or "{}")


def write_config(ssm, name: str, doc: dict) -> None:
    config.build_settings(doc, environ={})          # refuses unknown keys / bad types
    ssm.put_parameter(Name=name, Value=json.dumps(doc, indent=1, sort_keys=True), Type="String", Overwrite=True)


def parse_assignments(items) -> dict:
    out = {}
    for item in items:
        if "=" not in item or "." not in item.split("=", 1)[0]:
            raise SystemExit(f"Expected section.key=value, got {item!r}")
        key, value = item.split("=", 1)
        section, field = key.split(".", 1)
        try:
            value = json.loads(value)               # numbers, true/false, ["a","b"]
        except ValueError:
            pass                                     # plain text; lists may be comma-separated
        out.setdefault(section, {})[field] = value
    return out


def merge(doc: dict, changes: dict) -> dict:
    out = json.loads(json.dumps(doc))
    for section, values in changes.items():
        out.setdefault(section, {}).update(values)
    return out


def secret_state(sm, secret_id: str) -> str:
    try:
        value = sm.get_secret_value(SecretId=secret_id)["SecretString"]
    except sm.exceptions.ResourceNotFoundException:
        return "missing (not created by this stack)"
    except Exception as e:
        return f"unreadable ({e.__class__.__name__})"
    try:
        data = json.loads(value)
    except ValueError:
        return "set (not JSON)"
    if data in ({}, [], None, ""):
        return "EMPTY"
    if isinstance(data, dict) and "type" in data:
        return f"set ({data['type']})"
    if isinstance(data, dict) and "access_token" in data:
        return "set (access token)"
    if isinstance(data, dict) and "environments" in data:
        return f"set ({len(data['environments'])} environment(s): {', '.join(e.get('name', '?') for e in data['environments'])})"
    return "set"


def check_google(info) -> dict:
    return config.check_google_credentials(info, "the Google credentials")


def check_basespace(data) -> dict:
    os.environ[config.BASESPACE_LOCAL_ENV] = json.dumps(data)
    try:
        from bs2res import basespace
        basespace.load_environments()
    finally:
        os.environ.pop(config.BASESPACE_LOCAL_ENV, None)
    return data


def check_seqera(data) -> dict:
    if not isinstance(data, dict) or not str(data.get("access_token") or "").strip():
        raise config.ConfigError('The Seqera secret must be {"access_token": "..."}')
    return {"access_token": str(data["access_token"]).strip()}


def load_json_source(src: str, s3) -> dict:
    if src.startswith("s3://"):
        bucket, key = src[5:].split("/", 1)
        return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    with open(src) as fh:
        return json.load(fh)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--stack", default=os.environ.get(config.STACK_ENV, DEFAULT_STACK),
                    help=f"stack name (default: $WAPHL_STACK or {DEFAULT_STACK})")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("show", help="print the settings in effect (defaults filled in)")
    sub.add_parser("status", help="show whether each secret and the config are set")
    p = sub.add_parser("set", help="set settings: section.key=value ...")
    p.add_argument("assignments", nargs="+")
    p = sub.add_parser("unset", help="remove settings (back to defaults): section.key ...")
    p.add_argument("keys", nargs="+")
    p = sub.add_parser("put-secret", help="store credentials from a JSON file (or s3:// for the old Google file)")
    p.add_argument("which", choices=["google", "basespace", "seqera"])
    p.add_argument("source")
    p = sub.add_parser("migrate", help="move the S3 Google key file and Terra settings into the stack's secret/config")
    p.add_argument("--google-credentials", help="old key file (default: s3://<res bucket>/" + OLD_GOOGLE_KEY + ")")
    p.add_argument("--terra-project", default=os.environ.get("TERRA_PROJECT"))
    p.add_argument("--terra-workspaces", default=os.environ.get("TERRA_WORKSPACES"))
    p.add_argument("--apply", action="store_true", help="write (default: dry run)")
    p.add_argument("--delete-s3-credentials", action="store_true",
                   help="with --apply, delete the old S3 key file once the secret reads back the same")
    a = ap.parse_args(argv)

    n = names(a.stack)
    ssm, sm, s3 = boto3.client("ssm"), boto3.client("secretsmanager"), boto3.client("s3")

    if a.cmd == "show":
        doc = read_config(ssm, n["config"])
        print(json.dumps(config.build_settings(doc, environ={}).to_dict(), indent=2))
        return 0

    if a.cmd == "status":
        try:
            doc = read_config(ssm, n["config"])
            print(f"{n['config']}: {len(doc)} section(s) set: {', '.join(sorted(doc)) or '(all defaults)'}")
            config.build_settings(doc, environ={})
        except ssm.exceptions.ParameterNotFound:
            print(f"{n['config']}: missing (deploy the stack first)")
        except config.ConfigError as e:
            print(f"{n['config']}: INVALID: {e}")
        for k in ("google", "basespace", "seqera"):
            print(f"{n[k]}: {secret_state(sm, n[k])}")
        return 0

    if a.cmd == "set":
        doc = merge(read_config(ssm, n["config"]), parse_assignments(a.assignments))
        write_config(ssm, n["config"], doc)
        print(f"Updated {n['config']}")
        return 0

    if a.cmd == "unset":
        doc = read_config(ssm, n["config"])
        for key in a.keys:
            section, _, field = key.partition(".")
            doc.get(section, {}).pop(field, None)
            if section in doc and not doc[section]:
                doc.pop(section)
        write_config(ssm, n["config"], doc)
        print(f"Updated {n['config']}")
        return 0

    if a.cmd == "put-secret":
        data = load_json_source(a.source, s3)
        check = {"google": check_google, "basespace": check_basespace, "seqera": check_seqera}[a.which]
        data = check(data)
        sm.put_secret_value(SecretId=n[a.which], SecretString=json.dumps(data))
        print(f"Stored {a.which} credentials in {n[a.which]} ({secret_state(sm, n[a.which])})")
        return 0

    # ----- migrate -----
    wiring = json.loads(ssm.get_parameter(Name=n["stack"])["Parameter"]["Value"])
    src = a.google_credentials or f"s3://{wiring['res_bucket']}/{OLD_GOOGLE_KEY}"
    plan = []
    google = None
    try:
        google = check_google(load_json_source(src, s3))
        plan.append(f"copy Google credentials ({google['type']}) from {src} into {n['google']}")
    except Exception as e:
        plan.append(f"skip Google credentials: couldn't read {src} ({e})")
    changes = {}
    if a.terra_project:
        changes.setdefault("terra", {})["project"] = a.terra_project
    if a.terra_workspaces:
        changes.setdefault("terra", {})["workspaces"] = a.terra_workspaces
    doc = merge(read_config(ssm, n["config"]), changes)
    config.build_settings(doc, environ={})
    plan.append(f"set {n['config']} to: {json.dumps(doc, sort_keys=True)}" if changes
                else f"leave {n['config']} as is (no --terra-project / --terra-workspaces)")
    if a.delete_s3_credentials and src.startswith("s3://"):
        plan.append(f"delete {src} after checking the secret")

    print(("Applying:" if a.apply else "Dry run (add --apply):") + "\n  - " + "\n  - ".join(plan))
    if not a.apply:
        return 0
    if google is not None:
        sm.put_secret_value(SecretId=n["google"], SecretString=json.dumps(google))
    if changes:
        write_config(ssm, n["config"], doc)
    if a.delete_s3_credentials and google is not None and src.startswith("s3://"):
        stored = json.loads(sm.get_secret_value(SecretId=n["google"])["SecretString"])
        if stored != google:
            print("The secret doesn't match the S3 file; NOT deleting it.")
            return 1
        bucket, key = src[5:].split("/", 1)
        s3.delete_object(Bucket=bucket, Key=key)
        print(f"Deleted {src}. If the bucket is versioned, older versions of it remain: remove them too.")
    print("Done.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
