"""Capture a batch of player histories using player IDs from a saved bootstrap."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import time
from datetime import UTC, datetime, timedelta

from botocore.exceptions import ClientError

from infrastructure.bronze import bronze_client, list_objects, read_object


def roster_player_ids(raw: bytes) -> list[int]:
    bootstrap = json.loads(raw)
    if not isinstance(bootstrap, dict) or not isinstance(bootstrap.get("elements"), list):
        raise ValueError("Bootstrap must contain an elements array")
    player_ids = []
    for player in bootstrap["elements"]:
        player_id = player.get("id") if isinstance(player, dict) else None
        if type(player_id) is not int or player_id <= 0:
            raise ValueError("Bootstrap player IDs must be positive integers")
        player_ids.append(player_id)

    if len(player_ids) != len(set(player_ids)):
        raise ValueError("Bootstrap contains duplicate player IDs")
    if not player_ids:
        raise ValueError("Bootstrap roster is empty")
    return sorted(player_ids)


def select_player_ids(raw: bytes, limit: int) -> list[int]:
    player_ids = roster_player_ids(raw)
    if len(player_ids) < limit:
        raise ValueError(f"Requested {limit} players but bootstrap contains only {len(player_ids)}")
    return player_ids[:limit]


def plan_player_histories(season: str, slot: datetime, limit: int) -> dict:
    key = f"bronze/bootstrap-static/season={season}/date={slot:%Y-%m-%d}/{slot:%H-%M-%S}.json"
    try:
        raw, _ = read_object(bronze_client(), os.environ["FPL_S3_BUCKET"], key)
        player_ids = select_player_ids(raw, limit)
    except (ClientError, ValueError) as error:
        raise RuntimeError(f"Could not select players from {key}: {error}") from error
    return {
        "season": season,
        "slot": slot.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "bootstrap_key": key,
        "player_ids": player_ids,
    }


def plan_due_player_histories(season: str, slot: datetime, limit: int) -> dict:
    """Freeze one hourly plan. Missing histories come first, then the oldest commits."""
    s3 = bronze_client()
    bucket = os.environ["FPL_S3_BUCKET"]
    suffix = f"season={season}/date={slot:%Y-%m-%d}/{slot:%H-%M-%S}.json"
    plan_key = f"plans/player-history/{suffix}"
    try:
        raw, _ = read_object(s3, bucket, plan_key)
    except ClientError as error:
        if error.response["Error"]["Code"] not in {"NoSuchKey", "404", "NotFound"}:
            raise
    else:
        return json.loads(raw)

    bootstrap_key = f"bronze/bootstrap-static/{suffix}"
    raw, _ = read_object(s3, bucket, bootstrap_key)
    player_ids = roster_player_ids(raw)
    latest_commit = {}
    history_prefix = f"bronze/player-history/season={season}/"
    for obj in list_objects(s3, bucket, history_prefix):
        match = re.fullmatch(r"date=\d{4}-\d{2}-\d{2}/id=(\d+)/\d{2}-\d{2}-\d{2}\.json",
                             obj["Key"][len(history_prefix):])
        if match:
            player_id = int(match.group(1))
            committed_at = obj["LastModified"]
            if player_id not in latest_commit or committed_at > latest_commit[player_id]:
                latest_commit[player_id] = committed_at

    # Refresh ahead of the next hourly tick so a capture can stay within a day.
    refresh_before = slot - timedelta(hours=23)
    never_captured = datetime.min.replace(tzinfo=UTC)
    due = [player_id for player_id in player_ids
           if latest_commit.get(player_id, never_captured) <= refresh_before]
    due.sort(key=lambda player_id: (latest_commit.get(player_id, never_captured), player_id))
    plan = {
        "season": season,
        "slot": slot.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "bootstrap_key": bootstrap_key,
        "player_ids": due[:limit],
        "plan_key": plan_key,
        "roster_count": len(player_ids),
        "never_captured_count": sum(player_id not in latest_commit for player_id in player_ids),
        "due_count": len(due),
    }
    body = json.dumps(plan).encode()
    try:
        s3.put_object(
            Bucket=bucket, Key=plan_key, Body=body, ContentType="application/json",
            Metadata={"sha256": hashlib.sha256(body).hexdigest()}, IfNoneMatch="*",
        )
    except ClientError as error:
        if error.response["Error"]["Code"] not in {"PreconditionFailed", "412"}:
            raise
        raw, _ = read_object(s3, bucket, plan_key)
        return json.loads(raw)
    return plan


def capture_selected_histories(
    plan: dict, *, executable: str, run_id: str | None = None, continue_on_missing: bool = False,
) -> list[int]:
    print(json.dumps({"event": "player_history_batch_started", **plan}), flush=True)

    completed = []
    for index, player_id in enumerate(plan["player_ids"]):
        if index:
            # Each Go process has its own rate limiter. Space out the calls in this batch.
            time.sleep(1)
        command = [
            executable, "player-history",
            "--id", str(player_id),
            "--season", plan["season"],
            "--slot", plan["slot"],
        ]
        if run_id is not None:
            command.extend(["--run-id", run_id])
        result = subprocess.run(command)
        if continue_on_missing and result.returncode == 3:
            print(json.dumps({"event": "player_history_unavailable", "player_id": player_id}), flush=True)
            continue
        if result.returncode:
            raise RuntimeError(
                f"Player {player_id} failed after {len(completed)} successful captures or reuses. "
                "Retry the same slot and limit."
            )
        completed.append(player_id)

    print(json.dumps({
        "event": "player_history_batch_completed",
        "requested": len(plan["player_ids"]),
        "completed": len(completed),
    }), flush=True)
    return completed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", required=True)
    parser.add_argument("--slot", required=True, help="UTC bootstrap slot (YYYY-MM-DDTHH:MM:SSZ)")
    parser.add_argument("--limit", type=int, default=20)
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}", args.season):
        parser.error("--season must use YYYY-YY")
    if args.limit <= 0:
        parser.error("--limit must be positive")
    try:
        slot = datetime.strptime(args.slot, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
    except ValueError:
        parser.error("--slot must use YYYY-MM-DDTHH:MM:SSZ")
    try:
        plan = plan_player_histories(args.season, slot, args.limit)
        capture_selected_histories(plan, executable="bin/fpl-ingest")
    except RuntimeError as error:
        raise SystemExit(str(error)) from error


if __name__ == "__main__":
    main()
