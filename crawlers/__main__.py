"""Chạy tay: python -m crawlers --source vietnamworks [--date YYYY-MM-DD]"""

import argparse
import json
import logging
from datetime import date

from crawlers import CRAWLERS
from crawlers.pipeline import run

parser = argparse.ArgumentParser(description="Crawl tin tuyển dụng vào MinIO landing zone")
parser.add_argument("--source", required=True, choices=sorted(CRAWLERS))
parser.add_argument("--date", default=date.today().isoformat(), help="Ngày crawl (mặc định: hôm nay)")
args = parser.parse_args()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
print(json.dumps(run(args.source, args.date), indent=2, ensure_ascii=False))
