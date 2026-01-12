import argparse
import yaml
from datetime import datetime, timezone

from sim.src.ground_truth import ground_truth_records, to_jsonl
from sim.src.minio_uploader import s3_client, put_text

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", required=True)
    ap.add_argument("--endpoint", default="http://localhost:9000")
    ap.add_argument("--access-key", default="minio")
    ap.add_argument("--secret-key", default="minio123")
    ap.add_argument("--bucket", default="raw")
    ap.add_argument("--prefix", default="ground_truth_faults")
    args = ap.parse_args()

    with open(args.scenario, "r") as f:
        cfg = yaml.safe_load(f)

    recs = ground_truth_records(cfg)
    body = to_jsonl(recs)

    dt = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    key = f"{args.prefix}/dt={dt}/{cfg.get('scenario_name','scenario')}.jsonl"

    c = s3_client(args.endpoint, args.access_key, args.secret_key)
    put_text(c, args.bucket, key, body)

    print(f"Wrote ground truth: s3://{args.bucket}/{key} ({len(recs)} faults)")

if __name__ == "__main__":
    main()
