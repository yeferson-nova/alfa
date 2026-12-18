#!/usr/bin/env bash
set -o pipefail
case "${1:-}" in
  dev|qa) ;;
  *) echo "Uso: bash medir-costos-glue.sh dev|qa"; exit 1 ;;
esac
export AWS_PAGER=""
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
cat > medir_costos_glue.py <<'PY'
import json
import re
import sys
import time
from collections import defaultdict, namedtuple
from datetime import datetime, timedelta, timezone

import boto3

ENVIRONMENT = sys.argv[1]
PRICE = 0.44
NOW = datetime.now(timezone.utc)
START = datetime(2026, 9, 1, tzinfo=timezone.utc)
NOVEMBER = datetime(2026, 11, 1, tzinfo=timezone.utc)
DECEMBER = datetime(2026, 12, 1, tzinfo=timezone.utc)
OBSERVER_LOG = f"/aws/lambda/ALFA-{ENVIRONMENT.upper()}-DATALAKE-PipelineObserver"
MONTHS = ["2026-09", "2026-10", "2026-11", "2026-12"]
SERVICES = [
    "AWS Glue",
    "Amazon Simple Storage Service",
    "Amazon Virtual Private Cloud",
    "AWS Key Management Service",
    "AWS CloudTrail",
    "AWS Config",
]
UNSUCCESSFUL = ("FAILED", "STOPPED", "TIMEOUT", "ERROR")
Run = namedtuple("Run", "name started usd minutes state")


def safely(title, action):
    print(title)
    try:
        return action()
    except Exception as error:
        print("   SIN ACCESO O SIN DATOS:", type(error).__name__, re.sub(r"\d{12}", "<cuenta>", str(error))[:200])
        return None


def read_runs():
    glue = boto3.client("glue")
    shapes, runs, unread = {}, {}, []
    for page in glue.get_paginator("get_jobs").paginate():
        for job in page["Jobs"]:
            size = f"{job.get('WorkerType', '-')}x{job.get('NumberOfWorkers', '-')}"
            shapes[job["Name"]] = f"{size} limite {job.get('Timeout', '-')} min"
    if not any(f"-{ENVIRONMENT}-" in name for name in shapes):
        sys.exit(f"La cuenta no corresponde al ambiente {ENVIRONMENT}: no hay jobs con -{ENVIRONMENT}- en el nombre")
    for name in shapes:
        try:
            for page in glue.get_paginator("get_job_runs").paginate(JobName=name):
                recent = [run for run in page["JobRuns"] if run["StartedOn"] >= START]
                for run in recent:
                    seconds = run.get("DPUSeconds")
                    if seconds is None:
                        seconds = run.get("ExecutionTime", 0) * run.get("MaxCapacity", 0)
                    runs[run["Id"]] = Run(
                        name, run["StartedOn"], seconds / 3600 * PRICE, run.get("ExecutionTime", 0) / 60, run["JobRunState"]
                    )
                if len(recent) < len(page["JobRuns"]):
                    break
        except Exception:
            unread.append(name)
    print(f"   jobs actuales: {len(shapes)} | ejecuciones desde el 1 sep: {len(runs)} | jobs sin leer: {unread}")
    return shapes, runs


def billed_by_day():
    answer = boto3.client("ce").get_cost_and_usage(
        TimePeriod={"Start": "2026-11-01", "End": "2026-12-01"},
        Granularity="DAILY",
        Metrics=["UnblendedCost"],
        Filter={"Dimensions": {"Key": "SERVICE", "Values": ["AWS Glue"]}},
        GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}],
    )
    return {
        day["TimePeriod"]["Start"]: sum(
            float(group["Metrics"]["UnblendedCost"]["Amount"])
            for group in day["Groups"]
            if "ETL-DPU-Hour" in group["Keys"][0]
        )
        for day in answer["ResultsByTime"]
    }


def show_days(runs):
    billed = billed_by_day()
    estimated = defaultdict(float)
    for run in runs.values():
        estimated[run.started.strftime("%Y-%m-%d")] += run.usd
    print("   dia|facturado|jobs actuales|diferencia")
    for day, usd in billed.items():
        print(f"   {day}|{usd:.1f}|{estimated[day]:.1f}|{usd - estimated[day]:.1f}")
    november = sum(estimated[day] for day in billed)
    print(f"   TOTAL|{sum(billed.values()):.1f}|{november:.1f}|{sum(billed.values()) - november:.1f}")


def find_value(node, wanted):
    if isinstance(node, dict):
        for key, value in node.items():
            if key.lower() in wanted and not isinstance(value, (dict, list)):
                return value
        node = list(node.values())
    if isinstance(node, list):
        for item in node:
            found = find_value(item, wanted)
            if found is not None:
                return found
    return None


def show_observer(names, runs):
    pages = boto3.client("logs").get_paginator("filter_log_events").paginate(
        logGroupName=OBSERVER_LOG,
        startTime=int(NOVEMBER.timestamp() * 1000),
        endTime=int(DECEMBER.timestamp() * 1000),
        filterPattern='"dpuHours"',
    )
    missing, seen, sample, without_id = defaultdict(lambda: [0, 0.0]), set(), None, 0
    for page in pages:
        for event in page["events"]:
            text = event["message"]
            sample = sample or text
            try:
                record = json.loads(text[text.index("{"):])
            except ValueError:
                continue
            record.pop("_aws", None)
            hours = find_value(record, {"dpuhours"})
            name = find_value(record, {"jobname", "job_name"}) or find_value(record, {"job", "name"})
            run_id = find_value(record, {"jobrunid", "job_run_id", "runid", "run_id"})
            if hours is None:
                continue
            if run_id is None:
                without_id += 1
                if name in names:
                    continue
            elif run_id in runs or run_id in seen:
                continue
            seen.add(run_id)
            missing[name][0] += 1
            missing[name][1] += float(hours) * PRICE
    print("   muestra:", re.sub(r"\d{12}", "<cuenta>", sample or "ninguna")[:700])
    print("   registros sin id de ejecucion:", without_id)
    print("   job|el job existe hoy|ejecuciones fuera de la lista|USD")
    for name, (count, usd) in sorted(missing.items(), key=lambda item: -item[1][1]):
        print(f"   {name}|{'si' if name in names else 'no'}|{count}|{usd:.1f}")
    print(f"   TOTAL|{sum(v[0] for v in missing.values())}|{sum(v[1] for v in missing.values()):.1f}")


def trail_events(name, end):
    token = {}
    client = boto3.client("cloudtrail")
    while True:
        page = client.lookup_events(
            LookupAttributes=[{"AttributeKey": "EventName", "AttributeValue": name}],
            StartTime=NOVEMBER, EndTime=end, MaxResults=50, **token,
        )
        for event in page["Events"]:
            yield event["EventTime"], json.loads(event["CloudTrailEvent"])
        if not page.get("NextToken"):
            return
        token = {"NextToken": page["NextToken"]}
        time.sleep(0.6)


def show_trail(names, runs):
    print("   borrados desde el 1 nov: job|fecha|existe hoy")
    for moment, event in trail_events("DeleteJob", NOW):
        name = (event.get("requestParameters") or {}).get("jobName")
        print(f"   {name}|{moment:%Y-%m-%d %H:%M}|{'si' if name in names else 'no'}")
    started = defaultdict(list)
    for moment, event in trail_events("StartJobRun", DECEMBER):
        run_id = (event.get("responseElements") or {}).get("jobRunId")
        if run_id and run_id not in runs:
            started[(event.get("requestParameters") or {}).get("jobName")].append(moment)
    print("   ejecuciones de noviembre que ya no estan en Glue: job|existe hoy|ejecuciones|primera|ultima")
    for name, moments in sorted(started.items(), key=lambda item: -len(item[1])):
        print(f"   {name}|{'si' if name in names else 'no'}|{len(moments)}|{min(moments):%Y-%m-%d %H:%M}|{max(moments):%Y-%m-%d %H:%M}")


def billing(service, granularity, start, end, keys):
    request = dict(
        TimePeriod={"Start": start, "End": end},
        Granularity=granularity,
        Metrics=["UnblendedCost", "UsageQuantity"],
        Filter={"Dimensions": {"Key": "SERVICE", "Values": [service]}},
        GroupBy=[{"Type": "DIMENSION", "Key": key} for key in keys],
    )
    client = boto3.client("ce")
    while True:
        answer = client.get_cost_and_usage(**request)
        yield from answer["ResultsByTime"]
        if not answer.get("NextPageToken"):
            return
        request["NextPageToken"] = answer["NextPageToken"]


def show_service(service):
    table = defaultdict(lambda: defaultdict(lambda: [0.0, 0.0]))
    tomorrow = str((NOW + timedelta(days=1)).date())
    for month in billing(service, "MONTHLY", "2026-09-01", tomorrow, ["USAGE_TYPE", "OPERATION"]):
        for group in month["Groups"]:
            cell = table[" / ".join(group["Keys"])][month["TimePeriod"]["Start"][:7]]
            cell[0] += float(group["Metrics"]["UnblendedCost"]["Amount"])
            cell[1] += float(group["Metrics"]["UsageQuantity"]["Amount"])
    print("   uso / operacion|" + "|".join(f"{month} USD (cantidad)" for month in MONTHS))
    ranked = sorted(table.items(), key=lambda item: -max(cell[0] for cell in item[1].values()))
    for key, row in ranked[:15]:
        print(f"   {key}|" + "|".join(f"{row[month][0]:.1f} ({row[month][1]:,.0f})" for month in MONTHS))


def show_daily(service):
    for day in billing(service, "DAILY", "2026-10-25", "2026-12-06", ["USAGE_TYPE"]):
        rows = [(float(g["Metrics"]["UnblendedCost"]["Amount"]), g["Keys"][0]) for g in day["Groups"]]
        top = ", ".join(f"{key} {usd:.1f}" for usd, key in sorted(rows, reverse=True)[:3])
        print(f"   {day['TimePeriod']['Start']}|{sum(row[0] for row in rows):.1f}|{top}")


def show_buckets():
    cloudwatch = boto3.client("cloudwatch")
    sizes = defaultdict(dict)
    for page in cloudwatch.get_paginator("list_metrics").paginate(Namespace="AWS/S3", MetricName="BucketSizeBytes"):
        for metric in page["Metrics"]:
            bucket = next(d["Value"] for d in metric["Dimensions"] if d["Name"] == "BucketName")
            points = cloudwatch.get_metric_statistics(
                Namespace="AWS/S3", MetricName="BucketSizeBytes", Dimensions=metric["Dimensions"],
                StartTime=START, EndTime=NOW, Period=86400, Statistics=["Average"],
            )["Datapoints"]
            for point in points:
                day = point["Timestamp"].strftime("%Y-%m-%d")
                sizes[bucket][day] = sizes[bucket].get(day, 0) + point["Average"] / 1024 ** 3
    s3 = boto3.client("s3")
    marks = ["2026-09-01", "2026-10-01", "2026-11-01", "2026-12-01", str((NOW - timedelta(days=2)).date())]
    print("   bucket|" + "|".join(f"{mark} GB" for mark in marks) + "|versionado|ciclo de vida")
    for bucket, days in sorted(sizes.items(), key=lambda item: -max(item[1].values(), default=0))[:15]:
        try:
            versioning = s3.get_bucket_versioning(Bucket=bucket).get("Status", "no")
        except Exception as error:
            versioning = type(error).__name__
        try:
            rules = s3.get_bucket_lifecycle_configuration(Bucket=bucket)["Rules"]
            lifecycle = f"{sum(rule['Status'] == 'Enabled' for rule in rules)} reglas"
        except Exception as error:
            lifecycle = "ninguna" if "NoSuchLifecycle" in str(error) else type(error).__name__
        values = [f"{days[mark]:,.0f}" if mark in days else "-" for mark in marks]
        print(f"   {re.sub(r'[0-9]{12}', '<cuenta>', bucket)}|" + "|".join(values) + f"|{versioning}|{lifecycle}")


def show_network():
    ec2 = boto3.client("ec2")
    for item in ec2.describe_vpc_endpoints()["VpcEndpoints"]:
        zones = len(item.get("SubnetIds", []))
        print(f"   endpoint|{item['VpcEndpointType']}|{item['ServiceName']}|zonas {zones}|{item['State']}|creado {item['CreationTimestamp']:%Y-%m-%d}")
    for item in ec2.describe_nat_gateways()["NatGateways"]:
        print(f"   nat|{item['State']}|creado {item['CreateTime']:%Y-%m-%d}")
    interfaces = defaultdict(int)
    for page in ec2.get_paginator("describe_network_interfaces").paginate():
        for item in page["NetworkInterfaces"]:
            if item.get("Association", {}).get("PublicIp"):
                interfaces[item.get("InterfaceType", "-")] += 1
    print("   interfaces con IP publica por tipo:", dict(interfaces))


def show_jobs(shapes, runs):
    table = defaultdict(lambda: defaultdict(lambda: [0, 0, 0.0, 0.0, 0.0]))
    for run in runs.values():
        for name in (run.name, "TOTAL"):
            cell = table[name][run.started.strftime("%Y-%m")]
            cell[0] += 1
            cell[1] += run.state == "SUCCEEDED"
            cell[2] += run.minutes
            cell[3] += run.usd
            cell[4] += run.usd if run.state in UNSUCCESSFUL else 0
    print("   cada mes: ejecuciones/exitosas/minutos/USD/USD no exitosas")
    print("   job|maquinas|" + "|".join(MONTHS))
    for name, months in sorted(table.items(), key=lambda item: -sum(cell[3] for cell in item[1].values()))[:60]:
        cells = [f"{c[0]}/{c[1]}/{c[2]:.0f}/{c[3]:.1f}/{c[4]:.1f}" for c in (months[month] for month in MONTHS)]
        print(f"   {name}|{shapes.get(name, '-')}|" + "|".join(cells))


def show_totals():
    tomorrow = str((NOW + timedelta(days=1)).date())
    answer = boto3.client("ce").get_cost_and_usage(
        TimePeriod={"Start": "2026-09-01", "End": tomorrow},
        Granularity="MONTHLY",
        Metrics=["UnblendedCost"],
        GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}],
    )
    table = defaultdict(lambda: defaultdict(float))
    for month in answer["ResultsByTime"]:
        for group in month["Groups"]:
            usd = float(group["Metrics"]["UnblendedCost"]["Amount"])
            for name in (group["Keys"][0], "TOTAL"):
                table[name][month["TimePeriod"]["Start"][:7]] += usd
    print("   servicio|" + "|".join(MONTHS))
    for name, months in sorted(table.items(), key=lambda item: -max(item[1].values()))[:16]:
        print(f"   {name}|" + "|".join(f"{months[month]:.1f}" for month in MONTHS))


print("ambiente:", ENVIRONMENT, "| fecha:", f"{NOW:%Y-%m-%d %H:%M} UTC")
current = safely("== 1. Jobs y ejecuciones que hoy existen en Glue", read_runs)
if current:
    job_names, job_runs = current
    safely("== 2. Glue por dia de noviembre, USD", lambda: show_days(job_runs))
    safely("== 3. PipelineObserver: ejecuciones que ya no estan en Glue", lambda: show_observer(job_names, job_runs))
    safely("== 4. CloudTrail: jobs borrados y ejecuciones que ya no estan en Glue", lambda: show_trail(job_names, job_runs))
    safely("== 5. Glue por job y por mes", lambda: show_jobs(job_names, job_runs))
safely("== 6. Costo real por servicio, USD", show_totals)
for service_name in SERVICES:
    safely(f"== 7. {service_name} por tipo de uso", lambda: show_service(service_name))
safely("== 8. VPC por dia, USD", lambda: show_daily("Amazon Virtual Private Cloud"))
safely("== 9. S3 por dia, USD", lambda: show_daily("Amazon Simple Storage Service"))
safely("== 10. Tamano de los buckets", show_buckets)
safely("== 11. Red: endpoints, NAT e IP publicas", show_network)
PY
python3 -u medir_costos_glue.py "$1" | tee "costos-$1.txt"
