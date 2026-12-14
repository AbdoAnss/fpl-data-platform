"""List Bronze objects or inspect a snapshot and verify its payload checksum."""

import argparse
import json
import os

from infrastructure.bronze import bronze_client, list_objects, read_object


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("key", nargs="?", help="exact Bronze object key")
    args = parser.parse_args()

    bucket = os.environ["FPL_S3_BUCKET"]
    client = bronze_client()
    if args.key is None:
        for obj in list_objects(client, bucket, "bronze/"):
            print(f'{obj["Size"]:>9}  {obj["Key"]}')
        return

    try:
        raw, metadata = read_object(client, bucket, args.key)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc

    print(json.dumps({
        "key": args.key,
        "bytes": len(raw),
        "metadata": metadata,
    }, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
