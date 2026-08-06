import httpx
import asyncio
import os
import aiofiles
import logging
from urllib.parse import urljoin
import sys
import json
import time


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

USER_AGENTS = config['user_agents']
SPECIAL_PATHS = [(sp['name'], sp['path']) for sp in config['special_paths']]
MAX_CONCURRENT_DOMAINS = config['crawler']['max_concurrent_domains']
BATCH_SIZE = config['crawler']['batch_size']
BASE_DELAY = config['crawler']['base_delay']
HTTP_TIMEOUT = config['crawler']['http_timeout']
HTTP2_ENABLED = config['crawler']['http2_enabled']
ADAPTIVE_DELAYS = config['adaptive_delays']
PATHS = config['paths']
REQUEST_HEADERS = config.get('headers', {})

RETRY_LIST_PATH = os.path.join(PATHS['state_dir'], "retry_queue.jsonl")
LOG_FILE = os.path.join(PATHS['logs_dir'], "crawler_first_run.log")

progress_lock = asyncio.Lock()
retry_file_lock = asyncio.Lock()

os.makedirs(PATHS['logs_dir'], exist_ok=True)
os.makedirs(PATHS['state_dir'], exist_ok=True)
os.makedirs(PATHS['output_dir'], exist_ok=True)


def _safe_str(s):
	if s is None:
		return None
	if isinstance(s, bytes):
		return s.decode('utf-8', errors='replace')
	return str(s)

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


def parse_robots_txt(content):
	lines = content.split('\n')
	current_uas = []
	rules_applied = False
	ua_rules = {}
    
	for line in lines:
		line = line.strip()
		if not line or line.startswith('#'):
			continue
        
		if line.lower().startswith('user-agent:'):
			ua = line.split(':', 1)[1].strip()
			if rules_applied and current_uas:
				current_uas = []
				rules_applied = False
			current_uas.append(ua)
			if ua not in ua_rules:
				ua_rules[ua] = {'allow': [], 'disallow': []}
		elif current_uas and line.lower().startswith('allow:'):
			path = line.split(':', 1)[1].strip()
			for ua in current_uas:
				ua_rules[ua]['allow'].append(path)
			rules_applied = True
		elif current_uas and line.lower().startswith('disallow:'):
			path = line.split(':', 1)[1].strip()
			for ua in current_uas:
				ua_rules[ua]['disallow'].append(path)
			rules_applied = True
    
	allowed_ua_list = []
	for ua, rules in ua_rules.items():
		if ua == '*':
			continue
		if '/' in rules['allow'] or (len(rules['disallow']) == 0) or (rules['disallow'] and '/' not in rules['disallow']):
			allowed_ua_list.append(ua)
    
	disallowed_ua_list = []
	for ua, rules in ua_rules.items():
		if ua == '*':
			continue
		if '/' in rules['disallow']:
			disallowed_ua_list.append(ua)
    
	return allowed_ua_list, disallowed_ua_list


def find_matching_ua(robots_ua_list, predefined_ua_list):
	predefined_lower = [ua.lower() for ua in predefined_ua_list]
	for robots_ua in robots_ua_list:
		if robots_ua.lower() in predefined_lower:
			idx = predefined_lower.index(robots_ua.lower())
			return predefined_ua_list[idx], "from_robots_in_predefined"
	if robots_ua_list:
		return robots_ua_list[0], "from_robots_only"
	if predefined_ua_list:
		return predefined_ua_list[0], "from_predefined_fallback"
	return None, None


def calculate_delay(status, base):
	if status == 429:
		return base * ADAPTIVE_DELAYS['429_multiplier']
	if status == 403:
		return base * ADAPTIVE_DELAYS['403_multiplier']
	if status == 430:
		return base * ADAPTIVE_DELAYS['430_multiplier']
	return base


async def record_retry(item):
	async with retry_file_lock:
		async with aiofiles.open(RETRY_LIST_PATH, "a", encoding="utf-8") as f:
			await f.write(json.dumps(item, ensure_ascii=False) + "\n")


async def fetch_root_ua(domain, base_url, ua, i, base_delay, http_client, ua_type=None):
	url = base_url + "/"
	headers_data = {}
	ua_pick_source = ua_type or "configured_user_agent"
	ua_label = f" ({ua_type})" if ua_type else ""
	logging.info(f"{domain}: Fetching root with UA{i+1}{ua_label}")
    
	try:
		resp, final_url, redirect_count, redirect_chain = await fetch_http(url, ua, http_client)

		if resp.status_code == 406:
			logging.info(f"{domain}: 406 Not Acceptable - STOPPING")
			return "STOP", headers_data

		if resp.status_code in (403, 429, 430):
			await record_retry({
				"domain": domain,
				"type": "ua",
				"url": url,
				"index": i,
				"ua": ua,
				"ua_source": ua_pick_source,
				"status_code": resp.status_code
			})

		if redirect_count > 0:
			chain_str = " -> ".join(redirect_chain)
			logging.info(f"{domain}: UA{i+1} redirect chain: {chain_str} ({redirect_count} redirects, status: {resp.status_code})")
		else:
			logging.info(f"{domain}: Fetched root_ua{i+1} (status: {resp.status_code})")
		headers_data[f"ua{i+1}"] = {
			"method": "http",
			"status": resp.status_code,
			"headers": dict(resp.headers),
			"final_url": final_url,
			"redirect_count": redirect_count,
			"redirect_chain": redirect_chain,
			"user_agent": ua,
			"ua_pick_source": ua_pick_source,
			"html": _safe_str(resp.text) if resp.status_code < 400 else None
		}
		if ua_type:
			headers_data[f"ua{i+1}"]["ua_type"] = ua_type
		await asyncio.sleep(calculate_delay(resp.status_code, base_delay))
    
	except Exception as e:
		logging.error(f"{domain}: Error fetching root with UA{i+1}: {e}")
		headers_data[f"ua{i+1}"] = {
			"method": "error",
			"error": str(e),
			"final_url": None,
			"user_agent": ua,
			"ua_pick_source": ua_pick_source
		}
		if ua_type:
			headers_data[f"ua{i+1}"]["ua_type"] = ua_type
    
	return "OK", headers_data


async def fetch_special_path(domain, base_url, fname, path, base_delay, http_client):
	url = urljoin(base_url, path)
	headers_data = {}
    
	logging.info(f"{domain}: Fetching {path}")
    
	try:
		resp, final_url, redirect_count, redirect_chain = await fetch_http(url, USER_AGENTS[0], http_client)

		if resp.status_code == 406:
			logging.info(f"{domain}: 406 Not Acceptable on {path} - STOPPING")
			return "STOP", headers_data

		if resp.status_code in (403, 429, 430):
			await record_retry({
				"domain": domain,
				"type": "path",
				"url": url,
				"path": path,
				"fname": fname,
				"status_code": resp.status_code
			})

		content = _safe_str(resp.text) if resp.status_code < 400 else None
		if resp.status_code < 400:
			if redirect_count > 0:
				chain_str = " -> ".join(redirect_chain)
				logging.info(f"{domain}: {path} redirect chain: {chain_str} ({redirect_count} redirects, status: {resp.status_code})")
			else:
				logging.info(f"{domain}: Fetched {fname} (status: {resp.status_code})")
		else:
			logging.info(f"{domain}: {path} returned {resp.status_code}, skipping")
        
		headers_data = {
			"method": "http",
			"status": resp.status_code,
			"headers": dict(resp.headers),
			"path": path,
			"final_url": final_url,
			"redirect_count": redirect_count,
			"redirect_chain": redirect_chain,
			"user_agent": USER_AGENTS[0],
			"ua_pick_source": "configured_user_agent",
			"content": content
		}
    
	except Exception as e:
		logging.error(f"{domain}: Error fetching {path}: {e}")
		headers_data = {
			"method": "error",
			"error": str(e),
			"path": path,
			"final_url": None,
			"user_agent": USER_AGENTS[0]
		}
    
	return "OK", headers_data


async def crawl_domain_with_semaphore(domain, base_delay, semaphore, processed_count, total_count, completed_domains):
	async with semaphore:
		try:
			result = await crawl_domain(domain, base_delay)
            
			await mark_completed(domain)
			completed_domains.add(domain)
			async with progress_lock:
				processed_count[0] += 1
				status_msg = "(STOP - 406 response)" if result == "STOP" else ""
				logging.info(f"Progress: {processed_count[0]}/{total_count} domains {status_msg} ({processed_count[0]/total_count*100:.2f}%)")
            
			return result
		except Exception as e:
			logging.error(f"{domain}: Failed to crawl (exception), NOT marking complete: {e}")
			raise


async def crawl_domain(domain, base_delay):
	output_file = os.path.join(PATHS['output_dir'], domain + ".json")
	base_url = f"https://{domain}"
    
	async with httpx.AsyncClient(
		follow_redirects=True,
		max_redirects=3,
		timeout=HTTP_TIMEOUT,
		http2=HTTP2_ENABLED
	) as http_client:
		robots_url = urljoin(base_url, "/robots.txt")
		logging.info(f"{domain}: Fetching robots.txt first")
        
		allowed_ua = None
		disallowed_ua = None
		allowed_ua_type = None
		disallowed_ua_type = None
		headers_data = {}
        
		try:
			robots_resp, robots_final_url, robots_redirect_count, robots_redirect_chain = await fetch_http(
				robots_url, USER_AGENTS[0], http_client
			)
            
			if robots_resp.status_code == 406:
				logging.info(f"{domain}: 406 Not Acceptable on robots.txt - STOPPING")
				return "STOP"
            
			robots_content = _safe_str(robots_resp.text) if robots_resp.status_code == 200 else ""
            
			allowed_ua_list, disallowed_ua_list = parse_robots_txt(robots_content)
            
			allowed_ua, allowed_ua_type = find_matching_ua(
				allowed_ua_list,
				config['predefined_user_agents']['allowed']
			)
            
			if allowed_ua:
				logging.info(f"{domain}: Selected allowed UA: {allowed_ua} (source: {allowed_ua_type})")
			else:
				logging.warning(f"{domain}: No allowed UA found (empty robots.txt or predefined list)")
            
			disallowed_ua, disallowed_ua_type = find_matching_ua(
				disallowed_ua_list,
				config['predefined_user_agents']['disallowed']
			)
            
			if disallowed_ua:
				logging.info(f"{domain}: Selected disallowed UA: {disallowed_ua} (source: {disallowed_ua_type})")
			else:
				logging.warning(f"{domain}: No disallowed UA found (empty robots.txt or predefined list)")

			headers_data["ua_selection"] = {
				"allowed": {
					"selected_ua": allowed_ua,
					"selection_source": allowed_ua_type,
					"candidates": allowed_ua_list,
				},
				"disallowed": {
					"selected_ua": disallowed_ua,
					"selection_source": disallowed_ua_type,
					"candidates": disallowed_ua_list,
				},
				"base_user_agents": USER_AGENTS,
			}
            
			if robots_resp.status_code < 400:
				if robots_redirect_count > 0:
					chain_str = " -> ".join(robots_redirect_chain)
					logging.info(f"{domain}: robots.txt redirect chain: {chain_str} ({robots_redirect_count} redirects, status: {robots_resp.status_code})")
				else:
					logging.info(f"{domain}: Fetched robots.txt (status: {robots_resp.status_code})")
			else:
				logging.info(f"{domain}: robots.txt returned {robots_resp.status_code}, skipping")
            
			headers_data["special_1_robots"] = {
				"method": "http",
				"status": robots_resp.status_code,
				"headers": dict(robots_resp.headers),
				"path": "/robots.txt",
				"final_url": robots_final_url,
				"redirect_count": robots_redirect_count,
				"redirect_chain": robots_redirect_chain,
				"user_agent": USER_AGENTS[0],
				"content": robots_content if robots_resp.status_code < 400 else None
			}
        
		except Exception as e:
			logging.error(f"{domain}: Error fetching robots.txt: {e}")
			allowed_ua = config['predefined_user_agents']['allowed'][0] if config['predefined_user_agents']['allowed'] else None
			disallowed_ua = config['predefined_user_agents']['disallowed'][0] if config['predefined_user_agents']['disallowed'] else None
			allowed_ua_type = "error_fallback_predefined"
			disallowed_ua_type = "error_fallback_predefined"
			headers_data["special_1_robots"] = {
				"method": "error",
				"error": str(e),
				"path": "/robots.txt",
				"user_agent": USER_AGENTS[0],
				"ua_pick_source": "configured_user_agent"
			}
        
		additional_uas = []
		additional_ua_types = []
        
		if allowed_ua is not None:
			additional_uas.append(allowed_ua)
			additional_ua_types.append(allowed_ua_type)
		else:
			logging.warning(f"{domain}: Skipping allowed UA (None)")
        
		if disallowed_ua is not None:
			additional_uas.append(disallowed_ua)
			additional_ua_types.append(disallowed_ua_type)
		else:
			logging.warning(f"{domain}: Skipping disallowed UA (None)")
        
		final_user_agents = USER_AGENTS + additional_uas
		ua_types = [None] * len(USER_AGENTS) + additional_ua_types
        
		ua_tasks = [
			fetch_root_ua(domain, base_url, ua, i, base_delay, http_client, ua_types[i])
			for i, ua in enumerate(final_user_agents)
		]
		ua_results = await asyncio.gather(*ua_tasks, return_exceptions=True)
    
		for i, result in enumerate(ua_results):
			if isinstance(result, Exception):
				logging.error(f"{domain}: Exception in UA{i+1} request: {result}")
				headers_data[f"ua{i+1}"] = {"method": "error", "error": str(result), "user_agent": final_user_agents[i]}
				if ua_types[i] is not None:
					headers_data[f"ua{i+1}"]["ua_type"] = ua_types[i]
				else:
					headers_data[f"ua{i+1}"]["ua_pick_source"] = "configured_user_agent"
			else:
				status, ua_headers = result
				if status == "STOP":
					logging.info(f"{domain}: STOP signal received from UA{i+1}, writing partial record and aborting")
					async with aiofiles.open(output_file, "w", encoding="utf-8") as f:
						await f.write(json.dumps({"domain": domain, **headers_data}, ensure_ascii=False))
					return "STOP"
				headers_data.update(ua_headers)
        
		remaining_special_paths = [(fname, path) for fname, path in SPECIAL_PATHS if path != "/robots.txt"]
		special_tasks = [
			fetch_special_path(domain, base_url, fname, path, base_delay, http_client)
			for fname, path in remaining_special_paths
		]
		special_results = await asyncio.gather(*special_tasks, return_exceptions=True)
        
		special_index = 2
		for i, result in enumerate(special_results):
			if isinstance(result, Exception):
				logging.error(f"{domain}: Exception in special path {remaining_special_paths[i][0]}: {result}")
				headers_data[f"special_{special_index}"] = {
					"method": "error",
					"error": str(result),
					"path": remaining_special_paths[i][1],
					"user_agent": USER_AGENTS[0],
					"ua_pick_source": "configured_user_agent"
				}
			else:
				status, special_headers = result
				if status == "STOP":
					logging.info(f"{domain}: STOP signal received from {remaining_special_paths[i][0]}, writing partial record and aborting")
					async with aiofiles.open(output_file, "w", encoding="utf-8") as f:
						await f.write(json.dumps({"domain": domain, **headers_data}, ensure_ascii=False))
					return "STOP"
				headers_data[f"special_{special_index}_{remaining_special_paths[i][0].replace('.txt', '').replace('_', '-')}"] = special_headers
			special_index += 1
        
		ua_redirected_final_urls = []
		total_ua_requests = 0
		requests_with_redirects = 0
        
		for key, value in headers_data.items():
			if key.startswith("ua") and isinstance(value, dict):
				total_ua_requests += 1
				redirect_count = value.get("redirect_count", 0)
				final_url = value.get("final_url")
                
				if redirect_count > 0 and final_url:
					requests_with_redirects += 1
					ua_redirected_final_urls.append(final_url)
        
		if requests_with_redirects > 0:
			unique_urls = set(ua_redirected_final_urls)
			all_same = len(unique_urls) == 1
			if all_same:
				logging.info(f"{domain}: REDIRECT_CHECK -> {requests_with_redirects}/{total_ua_requests} UA requests had redirects -> All redirected to SAME final URL: {list(unique_urls)[0]}")
			else:
				logging.info(f"{domain}: REDIRECT_CHECK -> {requests_with_redirects}/{total_ua_requests} UA requests had redirects -> {len(unique_urls)} DIFFERENT final URLs: {list(unique_urls)}")
            
			headers_data["redirect_analysis"] = {
				"all_same_destination": all_same,
				"unique_destinations": len(unique_urls),
				"final_urls": list(unique_urls),
				"total_ua_requests": total_ua_requests,
				"requests_with_redirects": requests_with_redirects
			}
		else:
			logging.info(f"{domain}: REDIRECT_CHECK -> No redirects occurred for any of the {total_ua_requests} UA requests")
			headers_data["redirect_analysis"] = {
				"all_same_destination": None,
				"unique_destinations": 0,
				"final_urls": [],
				"total_ua_requests": total_ua_requests,
				"requests_with_redirects": 0,
				"note": "no redirects to analyze"
			}
        
		async with aiofiles.open(output_file, "w", encoding="utf-8") as f:
			await f.write(json.dumps({"domain": domain, **headers_data}, ensure_ascii=False))

	return "OK"


def load_completed_domains():
	try:
		with open(PATHS['completed_file']) as f:
			return set(line.strip() for line in f if line.strip())
	except FileNotFoundError:
		return set()


async def mark_completed(domain):
	async with progress_lock:
		async with aiofiles.open(PATHS['completed_file'], "a") as f:
			await f.write(domain + "\n")


def load_all_domains(filepath=None):
	if filepath is None:
		filepath = PATHS['domains_file']
	if not os.path.exists(filepath):
		logging.error(f"Domains file not found: {filepath}")
		sys.exit(1)
    
	domains = []
	with open(filepath, "r") as f:
		for line in f:
			line = line.strip()
			if line and ',' in line:
				parts = line.split(',', 1)
				if len(parts) == 2:
					domain = parts[1].strip()
					if domain:
						domains.append(domain)
    
	logging.info(f"Loaded {len(domains)} domains from {filepath}")
	return domains


async def main():
	global progress_lock, retry_file_lock
	progress_lock = asyncio.Lock()
	retry_file_lock = asyncio.Lock()

	if os.path.exists(RETRY_LIST_PATH):
		timestamp = time.strftime("%Y%m%d_%H%M%S")
		backup_path = f"{RETRY_LIST_PATH}.{timestamp}.bak"
		os.replace(RETRY_LIST_PATH, backup_path)
		logging.info(f"Backed up existing retry list to {backup_path}")

	all_domains = load_all_domains()
	total_count = len(all_domains)
	completed_domains = load_completed_domains()
    
	logging.info(f"Starting crawler (first run). Total domains: {total_count}")
	logging.info(f"Concurrency: {MAX_CONCURRENT_DOMAINS} parallel domains")
	logging.info(f"Batch size: {BATCH_SIZE} domains per batch")
	logging.info(f"Retry list: {RETRY_LIST_PATH}")
	if completed_domains:
		logging.info(f"Resuming: {len(completed_domains)} domains already completed")
    
	semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOMAINS)
	processed_count = [len(completed_domains)]
    
	for i in range(0, len(all_domains), BATCH_SIZE):
		batch = all_domains[i:i + BATCH_SIZE]
		remaining = [d for d in batch if d not in completed_domains]
        
		if not remaining:
			logging.info(f"Skipping batch: all {len(batch)} domains already completed")
			continue
        
		if len(remaining) < len(batch):
			logging.info(f"Batch: {len(remaining)}/{len(batch)} domains remaining (skipped {len(batch)-len(remaining)} completed)")
        
		tasks = []
		for domain in remaining:
			task = asyncio.create_task(
				crawl_domain_with_semaphore(domain, BASE_DELAY, semaphore, processed_count, total_count, completed_domains)
			)
			tasks.append(task)
        
		results = await asyncio.gather(*tasks, return_exceptions=True)
        
		for domain, result in zip(remaining, results):
			if isinstance(result, Exception):
				logging.exception(f"CRITICAL ERROR for {domain}: {result}")
    
	logging.info("\n" + "="*60)
	logging.info(f"Crawler finished successfully! Processed {processed_count[0]}/{total_count} domains")


if __name__ == "__main__":
	asyncio.run(main())
