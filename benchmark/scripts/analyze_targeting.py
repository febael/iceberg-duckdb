#!/usr/bin/env python3
"""
Analyze targeting condition field usage across recent messages in MongoDB.

Console output: summary only (field frequency + top tags with names).
JSON output:    full detail — per-message list, tag/attribute/condition breakdowns.

Usage:
    python3 analyze_targeting.py
    python3 analyze_targeting.py --months 3 --limit 5000
    python3 analyze_targeting.py --uri mongodb://... --db hesabimstb --out report.json
"""

import sys
import json
import argparse
from collections import defaultdict, Counter
from datetime import datetime, timezone, timedelta
from pathlib import Path

try:
    from pymongo import MongoClient
except ImportError:
    print("pymongo not installed. Run: pip3 install pymongo")
    sys.exit(1)

TARGETING_FIELDS = [
    "tags", "segments", "profile", "behavior", "response",
    "location", "deviceModel", "appVersion", "operatingSystem",
    "telcoOperator", "platform", "permission", "lastDevice",
    "multiAppDevice", "appInstallation", "appTracking", "category",
    "source", "uninstall", "optOut", "funnel", "peopleInsight",
    "customerByReceived", "screenCounts", "exitsByScreen", "screenFlows",
    "serviceProvider", "groupCondition", "promotions", "locationAuthorizations",
    "retentionCohort", "adTrackers", "adidEnabled", "read", "unread",
    "deviceType", "channel", "workflowAnalytics", "uninstallByCampaign",
    "deviceCounts", "controlGroup",
]

# Terminal statuses have an endDate; ACTIVE is continuous (no end)
TERMINAL_STATUSES   = ["FINISHED", "STOPPED", "FAILED", "DEACTIVE"]
CONTINUOUS_STATUSES = ["ACTIVE", "SENDING"]
ALL_SENT_STATUSES   = TERMINAL_STATUSES + CONTINUOUS_STATUSES


def walk_condition(node, field_name, stats):
    if not isinstance(node, dict):
        return
    ctype = node.get("type", "unknown")
    stats["condition_types"][field_name][ctype] += 1

    if ctype == "TAG":
        tag_id = node.get("tag")
        if tag_id is not None:
            stats["tag_ids"][int(tag_id)] += 1
        return

    if ctype in ("PROFILE", "USER_PROPERTY", "INST_PROPERTY",
                 "USER_PROP_EXISTS", "INST_PROP_EXISTS"):
        expr = node.get("expression") or {}
        code = expr.get("code")
        if code:
            stats["attribute_codes"][field_name][code] += 1
        op = expr.get("operator")
        if op:
            stats["operators"][field_name][op] += 1
        return

    if ctype == "SEGMENT":
        seg_id = node.get("segmentId") or node.get("segment")
        if seg_id is not None:
            stats["segment_ids"][str(seg_id)] += 1
        return

    if ctype == "PLATFORM":
        for v in node.get("values") or ([node["value"]] if node.get("value") else []):
            stats["platform_values"][str(v)] += 1
        return

    for sub in node.get("conditions") or []:
        walk_condition(sub, field_name, stats)
    child = node.get("condition")
    if isinstance(child, dict):
        walk_condition(child, field_name, stats)


def fmt_duration(seconds):
    if seconds is None:
        return None
    s = int(seconds)
    h, m, s = s // 3600, (s % 3600) // 60, s % 60
    if h:
        return f"{h}h {m:02d}m"
    if m:
        return f"{m}m {s:02d}s"
    return f"{s}s"


def fmt_date(dt):
    if not dt:
        return "—"
    if isinstance(dt, datetime):
        return dt.strftime("%Y-%m-%d %H:%M")
    return str(dt)


def load_tag_names(db):
    """Load all tags from appTags → {id: {name, type}}."""
    tag_map = {}
    try:
        for doc in db.appTags.find({}, {"id": 1, "name": 1, "type": 1, "_id": 0}):
            tid = doc.get("id")
            if tid is not None:
                tag_map[int(tid)] = {
                    "name": doc.get("name", f"tag_{tid}"),
                    "type": doc.get("type", "UNKNOWN"),
                }
        print(f"  Loaded {len(tag_map):,} tag definitions from appTags")
    except Exception as e:
        print(f"  Warning: could not load tag names ({e})")
    return tag_map


def analyze(args):
    client = MongoClient(args.uri, serverSelectionTimeoutMS=10_000)
    db = client[args.db]

    tag_names = load_tag_names(db)

    cutoff = datetime.now(tz=timezone.utc) - timedelta(days=args.months * 30)
    query = {
        "sendStatus": {"$in": ALL_SENT_STATUSES},
        "$or": [
            {"sendDate":  {"$gte": cutoff}},
            {"startDate": {"$gte": cutoff}},
        ],
    }

    total_count = db.message.count_documents(query)
    print(f"  Messages sent in last {args.months} months: {total_count:,}")
    print(f"  Sampling up to {args.limit:,} most recent…\n")

    stats = {
        "total":           0,
        "send_to_all":     0,
        "continuous":      0,
        "with_workflow":   0,
        "field_usage":     Counter(),
        "condition_types": defaultdict(Counter),
        "attribute_codes": defaultdict(Counter),
        "operators":       defaultdict(Counter),
        "tag_ids":         Counter(),
        "segment_ids":     Counter(),
        "platform_values": Counter(),
    }

    messages = []

    projection = {
        "_id": 1, "sendStatus": 1, "sendDate": 1, "startDate": 1, "endDate": 1,
        "targetAudience": 1, "workflowRefKey": 1, "msgType": 1, "targeting": 1,
    }

    cursor = db.message.find(query, projection).sort("_id", -1).limit(args.limit)

    for doc in cursor:
        stats["total"] += 1
        status = doc.get("sendStatus", "?")

        send_date = doc.get("sendDate") or doc.get("startDate")
        end_date  = doc.get("endDate")

        is_continuous = status in CONTINUOUS_STATUSES
        duration_s = None
        if not is_continuous and isinstance(send_date, datetime) and isinstance(end_date, datetime):
            duration_s = max(0, (end_date - send_date).total_seconds())

        t = doc.get("targeting") or {}
        active_fields = [f for f in TARGETING_FIELDS if t.get(f) is not None]
        is_send_to_all = t.get("sendToAll", False) or not active_fields

        if is_continuous:
            stats["continuous"] += 1
        if doc.get("workflowRefKey"):
            stats["with_workflow"] += 1
        if is_send_to_all:
            stats["send_to_all"] += 1

        if not is_send_to_all:
            for field in active_fields:
                stats["field_usage"][field] += 1
                walk_condition(t[field], field, stats)

        messages.append({
            "id":          doc["_id"],
            "status":      status,
            "continuous":  is_continuous,
            "send_date":   send_date.isoformat() if isinstance(send_date, datetime) else None,
            "end_date":    end_date.isoformat()  if isinstance(end_date,  datetime) else None,
            "duration_s":  duration_s,
            "duration":    "ongoing" if is_continuous else (fmt_duration(duration_s) or "?"),
            "target_aud":  doc.get("targetAudience", 0),
            "workflow":    bool(doc.get("workflowRefKey")),
            "msg_type":    doc.get("msgType", "?"),
            "conditions":  active_fields,
            "send_to_all": is_send_to_all,
        })

    # Resolve tag IDs to names + types
    resolved_tags = {}
    tag_type_usage = Counter()  # how many message uses per tag type
    for tid, count in stats["tag_ids"].most_common():
        info = tag_names.get(tid, {"name": f"tag_{tid}", "type": "UNKNOWN"})
        resolved_tags[info["name"]] = {"count": count, "type": info["type"], "id": tid}
        tag_type_usage[info["type"]] += count

    return stats, messages, tag_names, resolved_tags, tag_type_usage


def print_summary(stats, resolved_tags, tag_type_usage):
    total = stats["total"]
    if total == 0:
        print("No messages found.")
        return

    targeted = total - stats["send_to_all"]

    print("=" * 60)
    print("  Targeting Summary")
    print("=" * 60)
    print(f"  Total messages analysed : {total:,}")
    print(f"  Send-to-all             : {stats['send_to_all']:,}  ({100*stats['send_to_all']/total:.1f}%)")
    print(f"  With conditions         : {targeted:,}  ({100*targeted/total:.1f}%)")
    print(f"  Continuous/automated    : {stats['continuous']:,}  ({100*stats['continuous']/total:.1f}%)")
    print(f"  Workflow-triggered      : {stats['with_workflow']:,}  ({100*stats['with_workflow']/total:.1f}%)")

    print("\n── Condition field frequency (% of targeted messages) ──────\n")
    base = targeted or 1
    for field, count in stats["field_usage"].most_common():
        pct = 100 * count / base
        bar = "█" * int(pct / 2)
        print(f"  {field:<28}  {count:>5,}  ({pct:5.1f}%)  {bar}")

    print("\n── Tag type breakdown (by message uses) ────────────────────\n")
    print("  Note: TAG conditions use bitmap lookup on user.slot — not")
    print("  attribute queries. AUTO/EVENT tags had conditions at creation")
    print("  time but those are opaque at query time.\n")
    for ttype, count in tag_type_usage.most_common():
        print(f"  {ttype:<12}  {count:>5,} uses")

    print("\n── Top tags (by message use count) ─────────────────────────\n")
    items = list(resolved_tags.items())[:20]
    for name, info in items:
        print(f"  [{info['type']:<10}]  {name:<36}  {info['count']:>5,}")
    if len(resolved_tags) > 20:
        print(f"  … and {len(resolved_tags)-20} more tags")


def load_jobexs_decoded(decoded_path: str = "nm.jobexs_decoded.json") -> dict:
    """
    Load decoded tag creation conditions from nm.jobexs_decoded.json.
    Returns {jobexs_id: decoded_info} or {} if the file doesn't exist.
    All records are tagUsersByQuery jobs (condbin decoded from Fory binary).
    """
    for p in [Path(decoded_path), Path(__file__).parent.parent / decoded_path]:
        if p.exists():
            try:
                data = json.loads(p.read_text())
                print(f"  Loaded {len(data)} decoded tag conditions from {p}")
                return data
            except Exception as e:
                print(f"  Warning: could not load {p}: {e}")
    return {}


def save_json(stats, messages, resolved_tags, tag_type_usage, path):
    # Load decoded tag creation conditions from nm.jobexs_decoded.json
    jobexs_decoded = load_jobexs_decoded()

    # Summarise condition types across all 117 tagUsersByQuery jobs
    cond_type_dist: dict = {}
    if jobexs_decoded:
        from collections import Counter
        kind_counter = Counter(d["kind"] for d in jobexs_decoded.values())
        cond_type_dist = dict(kind_counter.most_common())

    out = {
        "total":              stats["total"],
        "send_to_all":        stats["send_to_all"],
        "continuous":         stats["continuous"],
        "with_workflow":      stats["with_workflow"],
        "field_usage":        dict(stats["field_usage"].most_common()),
        "tags":               {name: info for name, info in resolved_tags.items()},
        "tag_type_usage":     dict(tag_type_usage.most_common()),
        "tag_ids":            {str(k): v for k, v in stats["tag_ids"].most_common()},
        "segment_ids":        dict(stats["segment_ids"].most_common()),
        "platform_values":    dict(stats["platform_values"].most_common()),
        "attribute_codes":    {f: dict(c.most_common()) for f, c in stats["attribute_codes"].items()},
        "condition_types":    {f: dict(c.most_common()) for f, c in stats["condition_types"].items()},
        "operators":          {f: dict(c.most_common()) for f, c in stats["operators"].items()},
        # Decoded tag creation conditions from nm.jobexs_decoded.json
        "tag_creation_condition_distribution": cond_type_dist,
        "tag_creation_conditions": {
            jid: {
                "kind":    d["kind"],
                "details": d["details"],
                "sql_hint": d.get("sql_hint"),
            }
            for jid, d in jobexs_decoded.items()
        },
        "messages": messages,
    }
    with open(path, "w") as f:
        json.dump(out, f, indent=2, default=str)
    print(f"\n  Full detail saved to: {path}")
    if cond_type_dist:
        print(f"  Tag creation condition distribution: {cond_type_dist}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--uri", default=(
        "mongodb://netmera-mongo-prod:756cb06f6812285fe93de3c7b3faf4b7"
        "@10.34.167.11:27017,10.34.167.12:27017,10.34.167.13:27017"
        "/?authSource=admin&readPreference=secondary"))
    p.add_argument("--db",     default="hesabimstb")
    p.add_argument("--limit",  type=int, default=10_000)
    p.add_argument("--months", type=int, default=3)
    p.add_argument("--out",    default="targeting_analysis.json")
    args = p.parse_args()

    print(f"\n  MongoDB Targeting Analysis")
    print(f"  DB: {args.db}   Months: {args.months}   Limit: {args.limit:,}\n")

    stats, messages, tag_names, resolved_tags, tag_type_usage = analyze(args)
    print_summary(stats, resolved_tags, tag_type_usage)
    save_json(stats, messages, resolved_tags, tag_type_usage, args.out)


if __name__ == "__main__":
    main()
