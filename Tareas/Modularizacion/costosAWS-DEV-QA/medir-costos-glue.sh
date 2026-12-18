#!/usr/bin/env bash
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
cat > medir_costos_glue.py <<'PY'
import boto3
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

PRICE = 0.44
START = datetime(2026, 9, 1, tzinfo=timezone.utc)
CUT = datetime(2026, 11, 24, 14, 8, tzinfo=timezone.utc)
PERIODS = ["2026-09", "2026-10", "2026-11 a corte", "2026-11 resto", "2026-12"]


def period(moment):
    month = moment.strftime("%Y-%m")
    if month != "2026-11":
        return month
    return "2026-11 a corte" if moment < CUT else "2026-11 resto"


def dpu_hours(run):
    seconds = run.get("DPUSeconds")
    if seconds is None:
        seconds = run.get("ExecutionTime", 0) * run.get("MaxCapacity", 0)
    return seconds / 3600


def recent_runs(glue, name):
    for page in glue.get_paginator("get_job_runs").paginate(JobName=name):
        for run in page["JobRuns"]:
            if run["StartedOn"] < START:
                return
            yield run


glue = boto3.client("glue")
cost = defaultdict(lambda: defaultdict(float))
count = defaultdict(int)
failed = defaultdict(float)
oldest = None
for page in glue.get_paginator("get_jobs").paginate():
    for job in page["Jobs"]:
        name = job["Name"]
        try:
            for run in recent_runs(glue, name):
                usd = dpu_hours(run) * PRICE
                cost[name][period(run["StartedOn"])] += usd
                count[name] += 1
                if run["JobRunState"] in ("FAILED", "STOPPED", "TIMEOUT", "ERROR"):
                    failed[name] += usd
                oldest = min(oldest or run["StartedOn"], run["StartedOn"])
        except Exception as error:
            print("SIN LEER", name, type(error).__name__)

print("== 1. Glue por job, USD estimados a 0,44 por DPU-hora")
print("ejecucion mas antigua disponible:", oldest)
print("|".join(["job", "ejecuciones"] + PERIODS + ["total", "no exitosas"]))
for name in sorted(cost, key=lambda item: -sum(cost[item].values()))[:40]:
    values = [cost[name][item] for item in PERIODS]
    print("|".join([name, str(count[name])] + [f"{v:.1f}" for v in values + [sum(values), failed[name]]]))
totals = [sum(row[item] for row in cost.values()) for item in PERIODS]
print("|".join(["TOTAL", str(sum(count.values()))] + [f"{v:.1f}" for v in totals + [sum(totals), sum(failed.values())]]))


def show_billing(title, dimension, service=None):
    print(title)
    request = {
        "TimePeriod": {"Start": "2026-09-01", "End": str(date.today() + timedelta(days=1))},
        "Granularity": "MONTHLY",
        "Metrics": ["UnblendedCost"],
        "GroupBy": [{"Type": "DIMENSION", "Key": dimension}],
    }
    if service:
        request["Filter"] = {"Dimensions": {"Key": "SERVICE", "Values": [service]}}
    try:
        answer = boto3.client("ce").get_cost_and_usage(**request)
    except Exception as error:
        print("SIN ACCESO A COST EXPLORER:", type(error).__name__)
        return
    for month in answer["ResultsByTime"]:
        rows = [(float(g["Metrics"]["UnblendedCost"]["Amount"]), g["Keys"][0]) for g in month["Groups"]]
        print(month["TimePeriod"]["Start"], f"total {sum(r[0] for r in rows):.2f}")
        for amount, key in sorted(rows, reverse=True)[:8]:
            print(f"   {amount:10.2f}  {key}")


show_billing("== 2. Costo real por servicio", "SERVICE")
show_billing("== 3. Costo real de Glue por tipo de uso", "USAGE_TYPE", "AWS Glue")
PY
python3 medir_costos_glue.py | tee "costos-glue-${1:-dev}.txt"
