"""Capture a batch of player histories using player IDs from a saved bootstrap."""

import argparse
import json
import os
import re
import subprocess
import time
from datetime import UTC, datetime

from botocore.exceptions import ClientError

from infrastructure.bronze import bronze_client, read_object


def select_player_ids(raw: bytes, limit: int) -> list[int]:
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
    if len(player_ids) < limit:
        raise ValueError(f"Requested {limit} players but bootstrap contains only {len(player_ids)}")
    return sorted(player_ids)[:limit]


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


def capture_selected_histories(plan: dict, *, executable: str, run_id: str | None = None) -> None:
    print(json.dumps({"event": "player_history_batch_started", **plan}), flush=True)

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
        if result.returncode:
            raise RuntimeError(
                f"Player {player_id} failed after {index} successful captures or reuses. "
                "Retry the same slot and limit."
            )

    print(json.dumps({
        "event": "player_history_batch_completed",
        "requested": len(plan["player_ids"]),
        "completed": len(plan["player_ids"]),
    }), flush=True)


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
