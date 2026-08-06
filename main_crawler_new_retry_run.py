import httpx
import asyncio
import os
import aiofiles
import logging
import sys
import json


SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

def load_config(config_path=None):
	if config_path is None:
		config_path = os.path.join(SCRIPT_DIR, "config.json")
	try:
		with open(config_path, 'r') as f:
			return json.load(f)
	except FileNotFoundError:
		logging.error(f"Config file not found: {config_path}")
		sys.exit(1)
	except json.JSONDecodeError as e:
		logging.error(f"Invalid JSON in config file: {e}")
		sys.exit(1)

config = load_config()

MAX_CONCURRENT_DOMAINS = config['crawler']['max_concurrent_domains']
HTTP_TIMEOUT = config['crawler']['http_timeout']
HTTP2_ENABLED = config['crawler']['http2_enabled']
PATHS = config['paths']
REQUEST_HEADERS = config.get('headers', {})

RETRY_LIST_PATH = os.path.join(PATHS['state_dir'], "retry_queue.jsonl")
LOG_FILE = os.path.join(PATHS['logs_dir'], "crawler_retry_run.log")
RETRY_SUCCESS_200_PATH = os.path.join(PATHS['state_dir'], "retry_success_200.txt")

domain_file_locks = {}

os.makedirs(PATHS['logs_dir'], exist_ok=True)
os.makedirs(PATHS['state_dir'], exist_ok=True)
os.makedirs(PATHS['output_dir'], exist_ok=True)

logging.basicConfig(
	level=getattr(logging, config['logging']['level']),
	format=config['logging']['format'],
	handlers=[
		logging.FileHandler(LOG_FILE),
		logging.StreamHandler(sys.stdout)
	]
)

async def fetch_http(url, ua, client):
	headers = dict(REQUEST_HEADERS)
	headers["User-Agent"] = ua
	try:
		resp = await client.get(url, headers=headers)
		final_url = str(resp.url)
		redirect_count = len(resp.history)
		redirect_chain = [str(r.url) for r in resp.history] + [final_url]
		return resp, final_url, redirect_count, redirect_chain
	except Exception as e:
		logging.error(f"HTTP fetch error for {url}: {e}")
		raise


def _safe_str(s):
	if s is None:
		return None
	if isinstance(s, bytes):
		return s.decode('utf-8', errors='replace')
	return str(s)


async def update_output_for_retry(retry_item, resp, final_url, redirect_count, redirect_chain):
	domain = retry_item["domain"]
	output_file = os.path.join(PATHS['output_dir'], domain + ".json")
	if domain not in domain_file_locks:
		domain_file_locks[domain] = asyncio.Lock()
	domain_lock = domain_file_locks[domain]

	if not os.path.exists(output_file):
		logging.warning(f"{domain}: Output file not found, skipping retry update")
		return

	async with domain_lock:
		async with aiofiles.open(output_file, "r", encoding="utf-8") as f:
			record = json.loads(await f.read())

		if retry_item["type"] == "ua":
			index = retry_item["index"]
			ua = retry_item["ua"]
			record[f"ua{index+1}"] = {
				"method": "http_retry",
				"status": resp.status_code,
				"headers": dict(resp.headers),
				"final_url": final_url,
				"redirect_count": redirect_count,
				"redirect_chain": redirect_chain,
				"user_agent": ua,
				"html": _safe_str(resp.text) if resp.status_code < 400 else None
			}
		elif retry_item["type"] == "path":
			path = retry_item["path"]
			updated = False
			for key in record:
				if key.startswith("special_") and isinstance(record[key], dict) and record[key].get("path") == path:
					record[key] = {
						"method": "http_retry",
						"status": resp.status_code,
						"headers": dict(resp.headers),
						"path": path,
						"final_url": final_url,
						"redirect_count": redirect_count,
						"redirect_chain": redirect_chain,
						"user_agent": retry_item.get("ua", ""),
						"content": _safe_str(resp.text) if resp.status_code < 400 else None
					}
					updated = True
					break
			if not updated:
				logging.warning(f"{domain}: No matching special path entry for {path}")

		async with aiofiles.open(output_file, "w", encoding="utf-8") as f:
			await f.write(json.dumps(record, ensure_ascii=False))


async def process_retry_item(retry_item, client, stats):
	domain = retry_item.get("domain")
	url = retry_item.get("url")
	if not domain or not url:
		logging.warning("Retry item missing domain or url, skipping")
		return

	ua = retry_item.get("ua") or ""
	try:
		resp, final_url, redirect_count, redirect_chain = await fetch_http(url, ua, client)
		logging.info(f"{domain}: Retry {retry_item['type']} {url} -> {resp.status_code}")
		if resp.status_code == 200:
			stats["success_200"] += 1
		await update_output_for_retry(retry_item, resp, final_url, redirect_count, redirect_chain)
	except Exception as e:
		logging.error(f"{domain}: Retry failed for {url}: {e}")


def load_retry_items():
	if not os.path.exists(RETRY_LIST_PATH):
		logging.error(f"Retry list not found: {RETRY_LIST_PATH}")
		sys.exit(1)
	items = []
	with open(RETRY_LIST_PATH, "r", encoding="utf-8") as f:
		for line in f:
			line = line.strip()
			if not line:
				continue
			try:
				items.append(json.loads(line))
			except json.JSONDecodeError:
				logging.warning("Skipping invalid JSONL line in retry list")
	return items


async def main():
	retry_items = load_retry_items()
	total = len(retry_items)
	logging.info(f"Starting retry run. Items: {total}")
	stats = {"success_200": 0, "total": total}

	semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOMAINS)

	async with httpx.AsyncClient(
		follow_redirects=True,
		max_redirects=3,
		timeout=HTTP_TIMEOUT,
		http2=HTTP2_ENABLED
	) as http_client:
		tasks = []
		for item in retry_items:
			async def run_with_sem(it=item):
				async with semaphore:
					await process_retry_item(it, http_client, stats)
			tasks.append(asyncio.create_task(run_with_sem()))

		await asyncio.gather(*tasks, return_exceptions=True)

	async with aiofiles.open(RETRY_SUCCESS_200_PATH, "w", encoding="utf-8") as f:
		await f.write(f"success_200={stats['success_200']}\n")
		await f.write(f"total_retries={stats['total']}\n")
	logging.info(f"Retry run finished. 200 OK: {stats['success_200']}/{stats['total']}")


if __name__ == "__main__":
	asyncio.run(main())
