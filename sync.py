#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["pyyaml", "requests"]
# ///
"""Sync the jobs in jobs.yml to cron-job.org.

    ./sync.py                  check everything, show the plan (writes nothing)
    ./sync.py --apply          create/update the jobs on cron-job.org
    ./sync.py --apply --force  re-send every job, e.g. after rotating a token
    ./sync.py --apply --prune  also delete jobs that were removed from jobs.yml

Needs CRONJOB_ORG_API_KEY, and the GitHub token env vars named in jobs.yml.
Without the API key, it only runs the checks.
"""

import argparse
import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

import requests
import yaml

JOBS_FILE = Path(__file__).with_name("jobs.yml")

# Jobs on cron-job.org whose title starts with this are ours. Anything else
# there (say, made by hand) is never touched.
TITLE_PREFIX = "[crons] "

CRONJOB_API = "https://api.cron-job.org"
GITHUB_API = "https://api.github.com"
GITHUB_HEADERS = {
    "Accept": "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28",
}


def main() -> None:
    args = parse_args()
    jobs = load_jobs(JOBS_FILE)

    if not args.skip_checks:
        run_checks(jobs)

    api_key = os.environ.get("CRONJOB_ORG_API_KEY")
    if not api_key:
        print("\nCRONJOB_ORG_API_KEY is not set, so that's all: nothing compared or sent.")
        return

    cronjob = CronJobOrg(api_key)
    changes = plan_changes(jobs, cronjob.our_jobs(), force=args.force, prune=args.prune)

    print()
    for change in changes:
        print(change)

    if not args.apply:
        print("\nDry run. Pass --apply to make these changes.")
        return

    make_changes(changes, cronjob)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--apply", action="store_true", help="make the changes on cron-job.org")
    parser.add_argument("--force", action="store_true", help="update every job, even unchanged ones")
    parser.add_argument("--prune", action="store_true", help="delete jobs no longer in jobs.yml")
    parser.add_argument("--skip-checks", action="store_true", help="skip the workflow and token checks")
    return parser.parse_args()


# ---------------------------------------------------------------------------
# Jobs, as written in jobs.yml
# ---------------------------------------------------------------------------


@dataclass
class Job:
    name: str
    schedule: str  # 5-field cron, in `timezone`
    timezone: str
    enabled: bool = True
    notify_after: int = 1  # failures in a row before cron-job.org emails

    # Either a GitHub workflow to start...
    repo: str | None = None  # owner/name
    workflow: str | None = None  # file name in .github/workflows/
    ref: str | None = None  # branch to run it on
    inputs: dict = field(default_factory=dict)
    token_env: str | None = None  # env var holding the token for this repo's owner
    allow_schedule: bool = False  # don't warn if the workflow has its own schedule:

    # ...or a plain URL to GET.
    url: str | None = None

    @property
    def title(self) -> str:
        return TITLE_PREFIX + self.name

    @property
    def is_github(self) -> bool:
        return self.repo is not None

    @property
    def token(self) -> str | None:
        return os.environ.get(self.token_env) if self.token_env else None

    def as_cronjob(self, with_token: bool = True) -> dict:
        """This job in cron-job.org's format."""
        job = {
            "title": self.title,
            "enabled": self.enabled,
            "schedule": cron_to_cronjob_schedule(self.schedule, self.timezone),
            "requestTimeout": 30,  # seconds
            "saveResponses": True,  # keep responses, to see why a run failed
            "redirectSuccess": False,
            "notification": {
                "onFailure": True,
                "onFailureCount": self.notify_after,
                "onSuccess": True,  # i.e. "it's working again" after a failure
                "onDisable": True,
            },
        }

        if not self.is_github:
            job["url"] = self.url
            job["requestMethod"] = 0  # GET
            return job

        headers = {**GITHUB_HEADERS, "Content-Type": "application/json"}
        if with_token:
            headers["Authorization"] = f"Bearer {self.token}"
        body = {"ref": self.ref}
        if self.inputs:
            body["inputs"] = {key: str(value) for key, value in self.inputs.items()}

        job["url"] = f"{GITHUB_API}/repos/{self.repo}/actions/workflows/{self.workflow}/dispatches"
        job["requestMethod"] = 1  # POST
        job["extendedData"] = {"headers": headers, "body": json.dumps(body)}
        return job


def load_jobs(path: Path) -> list[Job]:
    config = yaml.safe_load(path.read_text())
    default_timezone = (config.get("defaults") or {}).get("timezone", "UTC")
    token_envs = config.get("tokens") or {}

    jobs = []
    for name, spec in (config.get("jobs") or {}).items():
        try:
            jobs.append(job_from_spec(name, spec, default_timezone, token_envs))
        except (ConfigError, KeyError) as error:
            sys.exit(f"jobs.yml, job {name!r}: {error}")
    return jobs


def job_from_spec(name: str, spec: dict, default_timezone: str, token_envs: dict) -> Job:
    job = Job(
        name=name,
        schedule=spec["schedule"],
        timezone=spec.get("timezone", default_timezone),
        enabled=spec.get("enabled", True),
        notify_after=int(spec.get("notify_after", 1)),
    )
    # Parse the schedule now, so a typo fails here and not halfway through a sync.
    cron_to_cronjob_schedule(job.schedule, job.timezone)

    if "github" in spec:
        owner = spec["github"].split("/")[0]
        if owner not in token_envs:
            raise ConfigError(f"no token env var for {owner!r} under tokens:")
        if "ref" not in spec:
            raise ConfigError("needs a ref: (the branch to run the workflow on)")
        job.repo = spec["github"]
        job.workflow = spec["workflow"]
        job.ref = spec["ref"]
        job.inputs = spec.get("inputs") or {}
        job.token_env = token_envs[owner]
        job.allow_schedule = spec.get("allow_schedule", False)
    elif "url" in spec:
        job.url = spec["url"]
    else:
        raise ConfigError("needs either github: or url:")
    return job


class ConfigError(Exception):
    pass


# ---------------------------------------------------------------------------
# Cron syntax -> cron-job.org's schedule format
#
# cron-job.org wants a list of values per field instead of a cron string:
# "*/20 9-10 * * 1" becomes minutes [0, 20, 40], hours [9, 10], weekdays [1],
# and [-1] means "every".
# ---------------------------------------------------------------------------

CRON_FIELDS = [
    # (name, cron-job.org key, lowest, highest)
    ("minute", "minutes", 0, 59),
    ("hour", "hours", 0, 23),
    ("day-of-month", "mdays", 1, 31),
    ("month", "months", 1, 12),
    ("day-of-week", "wdays", 0, 7),  # 0 and 7 are both Sunday
]


def cron_to_cronjob_schedule(cron: str, timezone: str) -> dict:
    parts = cron.split()
    if len(parts) != 5:
        raise ConfigError(f"schedule {cron!r} needs 5 fields")

    schedule = {"timezone": timezone, "expiresAt": 0}
    for text, (name, key, lowest, highest) in zip(parts, CRON_FIELDS):
        schedule[key] = expand_cron_field(text, name, lowest, highest)

    # Cron runs a job when EITHER of these matches; cron-job.org doesn't say
    # what it does. Rather than guess, don't allow it.
    if schedule["mdays"] != [-1] and schedule["wdays"] != [-1]:
        raise ConfigError(f"schedule {cron!r} restricts both day-of-month and day-of-week")
    return schedule


def expand_cron_field(text: str, name: str, lowest: int, highest: int) -> list[int]:
    """'*' -> [-1]; '1-5' -> [1, 2, 3, 4, 5]; '*/15' -> [0, 15, 30, 45]; '1,3' -> [1, 3]."""
    if text == "*":
        return [-1]

    values = set()
    for part in text.split(","):
        span, _, step = part.partition("/")
        try:
            step = int(step) if step else 1
            if span == "*":
                start, end = lowest, highest
            elif "-" in span:
                start, end = (int(n) for n in span.split("-", 1))
            elif part != span:  # "5/15" means from 5 to the end, every 15
                start, end = int(span), highest
            else:
                start = end = int(span)
        except ValueError:
            raise ConfigError(f"can't read {name} {text!r} (numbers only, no names like MON)")
        if step < 1 or not lowest <= start <= end <= highest:
            raise ConfigError(f"{name} {text!r} is outside {lowest}-{highest}")
        values.update(range(start, end + 1, step))

    if name == "day-of-week" and 7 in values:
        values.remove(7)
        values.add(0)
    return sorted(values)


# ---------------------------------------------------------------------------
# Checks, before anything is sent
#
# For each GitHub job: can the workflow be started from outside, is it safe
# to start twice, and does its token work? Any error stops the run.
# ---------------------------------------------------------------------------


def run_checks(jobs: list[Job]) -> None:
    any_errors = False
    for job in jobs:
        if not job.is_github:
            continue
        errors, warnings = check_job(job)
        for message in errors:
            print(f"ERROR {job.name}: {message}")
        for message in warnings:
            print(f"warn  {job.name}: {message}")
        if not errors and not warnings:
            print(f"ok    {job.name}: {job.repo}/{job.workflow}")
        any_errors = any_errors or bool(errors)

    if any_errors:
        sys.exit("Fix the errors above (or pass --skip-checks).")


def check_job(job: Job) -> tuple[list[str], list[str]]:
    errors, warnings = [], []

    workflow = fetch_workflow(job)
    if workflow is None:
        errors.append(f"can't read .github/workflows/{job.workflow} on {job.ref}")
    else:
        triggers = workflow_triggers(workflow)
        if "workflow_dispatch" not in triggers:
            errors.append("no workflow_dispatch trigger, so it can't be started from outside")
        if not has_concurrency_group(workflow):
            errors.append("no concurrency group, so a late or repeated start could run alongside another run")
        if "schedule" in triggers and not job.allow_schedule:
            warnings.append("still has its own schedule: trigger, so it'll also run then")

    if problem := token_problem(job):
        errors.append(problem)

    return errors, warnings


def fetch_workflow(job: Job) -> dict | None:
    """The workflow file as pushed to GitHub, read with your own gh login."""
    result = subprocess.run(
        ["gh", "api", "-H", "Accept: application/vnd.github.raw",
         f"repos/{job.repo}/contents/.github/workflows/{job.workflow}?ref={job.ref}"],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        return None
    return yaml.safe_load(result.stdout) or {}


def workflow_triggers(workflow: dict) -> list[str]:
    # YAML 1.1 reads a bare `on:` key as the boolean True.
    on = workflow.get("on", workflow.get(True))
    if isinstance(on, str):
        return [on]
    return list(on or [])


def has_concurrency_group(workflow: dict) -> bool:
    """For the whole workflow, or else for every one of its jobs."""
    if "concurrency" in workflow:
        return True
    jobs = (workflow.get("jobs") or {}).values()
    return bool(jobs) and all("concurrency" in job for job in jobs)


def token_problem(job: Job) -> str | None:
    """Can the job's token see its workflow? That catches tokens that are
    unset, expired, or don't cover the repo. It can't tell whether the token
    may also *start* the workflow: that shows at the first scheduled run."""
    if not job.token:
        return f"${job.token_env} is not set"
    try:
        response = requests.get(
            f"{GITHUB_API}/repos/{job.repo}/actions/workflows/{job.workflow}",
            headers={**GITHUB_HEADERS, "Authorization": f"Bearer {job.token}"},
            timeout=30,
        )
    except requests.RequestException as error:
        return f"can't reach GitHub to check ${job.token_env}: {error}"

    if response.status_code == 401:
        return f"${job.token_env} is invalid or expired"
    if response.status_code == 403:
        return f"${job.token_env} lacks the Actions permission"
    if response.status_code == 404:
        return f"${job.token_env} doesn't cover {job.repo}"
    if not response.ok:
        return f"${job.token_env}: GitHub said HTTP {response.status_code}"
    return None


# ---------------------------------------------------------------------------
# cron-job.org
#
# The free API allows 100 requests a day: a sync costs one to list the jobs,
# plus one for each job it creates, updates or deletes.
# ---------------------------------------------------------------------------


class CronJobOrg:
    def __init__(self, api_key: str):
        self.api_key = api_key

    def our_jobs(self) -> dict[str, dict]:
        """Our jobs on cron-job.org, by name (their title minus TITLE_PREFIX)."""
        listing = self.request("GET", "/jobs")
        if listing.get("someFailed"):
            sys.exit("cron-job.org couldn't list all the jobs; not syncing against a partial list.")
        return {
            job["title"].removeprefix(TITLE_PREFIX): job
            for job in listing.get("jobs", [])
            if job.get("title", "").startswith(TITLE_PREFIX)
        }

    def create(self, job: Job) -> int:
        return self.request("PUT", "/jobs", {"job": job.as_cronjob()})["jobId"]

    def update(self, job_id: int, job: Job) -> None:
        self.request("PATCH", f"/jobs/{job_id}", {"job": job.as_cronjob()})

    def delete(self, job_id: int) -> None:
        self.request("DELETE", f"/jobs/{job_id}")

    def request(self, method: str, path: str, payload: dict | None = None) -> dict:
        try:
            response = requests.request(
                method, CRONJOB_API + path, json=payload, timeout=30,
                headers={"Authorization": f"Bearer {self.api_key}"},
            )
        except requests.RequestException as error:
            sys.exit(f"cron-job.org {method} {path}: {error}")
        if not response.ok:
            sys.exit(f"cron-job.org {method} {path}: HTTP {response.status_code} {response.text}")
        return response.json() if response.content else {}


# ---------------------------------------------------------------------------
# Planning and making the changes
# ---------------------------------------------------------------------------


@dataclass
class Change:
    action: str  # create, update, unchanged, delete, or orphan (not in jobs.yml)
    name: str
    job: Job | None = None  # what we want (None for delete/orphan)
    job_id: int | None = None  # what's on cron-job.org (None for create)
    reason: str = ""

    def __str__(self) -> str:
        line = f"{self.action:9} {self.name}"
        return f"{line}  ({self.reason})" if self.reason else line


def plan_changes(jobs: list[Job], existing: dict[str, dict], force: bool, prune: bool) -> list[Change]:
    changes = []
    for job in jobs:
        if job.name not in existing:
            changes.append(Change("create", job.name, job=job))
            continue

        current = existing[job.name]
        differences = fields_that_differ(job.as_cronjob(with_token=False), current)
        if differences or force:
            reason = ", ".join(differences) or "--force"
            changes.append(Change("update", job.name, job=job, job_id=current["jobId"], reason=reason))
        else:
            changes.append(Change("unchanged", job.name))

    wanted = {job.name for job in jobs}
    for name, current in existing.items():
        if name in wanted:
            continue
        if prune:
            changes.append(Change("delete", name, job_id=current["jobId"]))
        else:
            changes.append(Change("orphan", name, reason="not in jobs.yml; --prune deletes it"))
    return changes


def fields_that_differ(wanted: dict, current: dict) -> list[str]:
    """Compares what cron-job.org's job list shows. Headers, body and
    notification settings aren't in that list, so changes to those (like a
    new token) need --force."""
    differences = [
        key
        for key in ["url", "enabled", "requestMethod", "requestTimeout", "saveResponses", "redirectSuccess"]
        if wanted[key] != current.get(key)
    ]

    current_schedule = current.get("schedule") or {}
    if wanted["schedule"]["timezone"] != current_schedule.get("timezone"):
        differences.append("timezone")
    for key in ["minutes", "hours", "mdays", "months", "wdays"]:
        if sorted(wanted["schedule"][key]) != sorted(current_schedule.get(key) or []):
            differences.append(key)
    return differences


def make_changes(changes: list[Change], cronjob: CronJobOrg) -> None:
    # Check every token first (even with --skip-checks), so a sync never
    # stops halfway with some jobs changed and others not.
    missing = sorted({
        change.job.token_env
        for change in changes
        if change.action in ("create", "update") and change.job.is_github and not change.job.token
    })
    if missing:
        sys.exit(f"Not set: {', '.join(missing)}. Nothing was changed.")

    created = 0
    for change in changes:
        if change.action == "create":
            if created:
                time.sleep(12.5)  # cron-job.org allows 5 creates a minute
            job_id = cronjob.create(change.job)
            created += 1
            print(f"created {change.name} (job {job_id})")
        elif change.action == "update":
            cronjob.update(change.job_id, change.job)
            print(f"updated {change.name}")
            time.sleep(0.3)
        elif change.action == "delete":
            cronjob.delete(change.job_id)
            print(f"deleted {change.name}")
            time.sleep(1.1)


if __name__ == "__main__":
    main()
