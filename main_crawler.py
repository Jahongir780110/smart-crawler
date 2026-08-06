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

progress_lock = asyncio.Lock()
retry_queue = []  # List of {url, retry_time, domain, type, index, ua/path}
retry_lock = asyncio.Lock()
pending_retries = {}  # domain -> list of pending retry indices
domain_file_locks = {}  # domain -> asyncio.Lock for headers.json writes
worker_id_pool = None  # asyncio.Queue of worker ids

os.makedirs(PATHS['logs_dir'], exist_ok=True)
os.makedirs(PATHS['state_dir'], exist_ok=True)
os.makedirs(PATHS['output_dir'], exist_ok=True)


def _safe_str(s):
    """Ensure a string is safe to embed in JSON (handles None, bytes, etc.)"""
    if s is None:
        return None
    if isinstance(s, bytes):
        return s.decode('utf-8', errors='replace')
    return str(s)

logging.basicConfig(
    level=getattr(logging, config['logging']['level']),
    format=config['logging']['format'],
    handlers=[
        logging.FileHandler(PATHS['log_file']),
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
        
        # Extract full redirect chain (history contains all URLs that returned redirects, final is destination)
        redirect_chain = [str(r.url) for r in resp.history] + [final_url]
        
        return resp, final_url, redirect_count, redirect_chain
    except Exception as e:
        logging.error(f"HTTP fetch error for {url}: {e}")
        raise


def parse_robots_txt(content):
    """
    Parse robots.txt content to find all allowed and disallowed user agents.
    Returns (allowed_ua_list, disallowed_ua_list) tuple of lists.
    """
    lines = content.split('\n')
    current_uas = []
    rules_applied = False
    ua_rules = {}  # ua -> {'allow': [], 'disallow': []}
    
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
    
    # Find all allowed (has Allow: / or no Disallow: /)
    allowed_ua_list = []
    for ua, rules in ua_rules.items():
        if ua == '*':
            continue
        if '/' in rules['allow'] or (len(rules['disallow']) == 0) or (rules['disallow'] and '/' not in rules['disallow']):
            allowed_ua_list.append(ua)
    
    # Find all disallowed (has Disallow: /)
    disallowed_ua_list = []
    for ua, rules in ua_rules.items():
        if ua == '*':
            continue
        if '/' in rules['disallow']:
            disallowed_ua_list.append(ua)
    
    return allowed_ua_list, disallowed_ua_list


def find_matching_ua(robots_ua_list, predefined_ua_list):
    """
    Find the best matching user agent based on priority:
    1. First UA from robots.txt that exists in predefined list (case-insensitive)
    2. First UA from robots.txt
    3. First UA from predefined list
    
    """
    # Normalize predefined list for case-insensitive comparison
    predefined_lower = [ua.lower() for ua in predefined_ua_list]
    
    # Priority 1: Find first UA from robots.txt that exists in predefined list
    for robots_ua in robots_ua_list:
        if robots_ua.lower() in predefined_lower:
            # Return the original case version from predefined list
            idx = predefined_lower.index(robots_ua.lower())
            return predefined_ua_list[idx], "from_robots_in_predefined"
    
    # Priority 2: Use first UA from robots.txt
    if robots_ua_list:
        return robots_ua_list[0], "from_robots_only"
    
    # Priority 3: Use first UA from predefined list
    if predefined_ua_list:
        return predefined_ua_list[0], "from_predefined_fallback"
    
    return None, None



async def crawl_domain_with_semaphore(domain, base_delay, semaphore, processed_count, total_count, completed_domains, worker_ids):
    async with semaphore:
        worker_id = await worker_ids.get()
        logging.info(f"Worker {worker_id}/{MAX_CONCURRENT_DOMAINS} starting domain {domain}")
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
        finally:
            worker_ids.put_nowait(worker_id)
            logging.info(f"Worker {worker_id}/{MAX_CONCURRENT_DOMAINS} finished domain {domain}")

async def fetch_root_ua(domain, base_url, ua, i, base_delay, http_client, ua_type=None):
    url = base_url + "/"
    headers_data = {}
    ua_pick_source = ua_type or "configured_user_agent"
    
    ua_label = f" ({ua_type})" if ua_type else ""
    logging.info(f"{domain}: Fetching root with UA{i+1}{ua_label}")
    
    try:
        resp, final_url, redirect_count, redirect_chain = await fetch_http(url, ua, http_client)

        # Stop if 406 (Not Acceptable)
        if resp.status_code == 406:
            logging.info(f"{domain}: 406 Not Acceptable - STOPPING")
            return "STOP", headers_data

        # Queue retry for 403, 429, or 430
        if resp.status_code in (403, 429, 430):
            delay = calculate_delay(resp.status_code, base_delay)
            retry_time = time.time() + delay
            async with retry_lock:
                retry_queue.append({
                    "url": url,
                    "retry_time": retry_time,
                    "domain": domain,
                    "type": "ua",
                    "index": i,
                    "ua": ua,
                    "ua_source": ua_pick_source,
                    "status_code": resp.status_code
                })
                if domain not in pending_retries:
                    pending_retries[domain] = []
                pending_retries[domain].append(("ua", i))
            logging.info(f"{domain}: Got {resp.status_code} on UA{i+1}, queued retry for {delay}s later")
            headers_data[f"ua{i+1}"] = {"method": "pending_retry", "status": resp.status_code}
        else:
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
                "html": _safe_str(resp.text)
            }
            if ua_type:
                headers_data[f"ua{i+1}"]["ua_type"] = ua_type
            await asyncio.sleep(calculate_delay(resp.status_code, base_delay))
    
    except Exception as e:
        logging.error(f"{domain}: Error fetching root with UA{i+1}: {e}")
        headers_data[f"ua{i+1}"] = {"method": "error", "error": str(e), "final_url": None, "user_agent": ua, "ua_pick_source": ua_pick_source}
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

        # Queue retry for 403, 429, or 430
        if resp.status_code in (403, 429, 430):
            delay = calculate_delay(resp.status_code, base_delay)
            retry_time = time.time() + delay
            async with retry_lock:
                retry_queue.append({
                    "url": url,
                    "retry_time": retry_time,
                    "domain": domain,
                    "type": "path",
                    "index": path.split('/')[-1],  # robots.txt, ai.txt, etc.
                    "path": path,
                    "fname": fname,
                    "ua_source": "configured_user_agent",
                    "status_code": resp.status_code
                })
                if domain not in pending_retries:
                    pending_retries[domain] = []
                pending_retries[domain].append(("path", path))
            logging.info(f"{domain}: Got {resp.status_code} on {path}, queued retry for {delay}s later")
            headers_data = {
                "method": "pending_retry",
                "status": resp.status_code,
                "path": path
            }
            return "OK", headers_data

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


async def crawl_domain(domain, base_delay):
    output_file = os.path.join(PATHS['output_dir'], domain + ".json")

    base_url = f"https://{domain}"
    
    # Create single HTTP client for this domain's requests (persistent connections)
    async with httpx.AsyncClient(
        follow_redirects=True,
        max_redirects=3,
        timeout=HTTP_TIMEOUT,
        http2=HTTP2_ENABLED
    ) as http_client:
        # STEP 1: Fetch robots.txt first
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
            
            # Parse robots.txt to find allowed/disallowed UAs
            allowed_ua_list, disallowed_ua_list = parse_robots_txt(robots_content)
            
            # Find best matching allowed UA
            allowed_ua, allowed_ua_type = find_matching_ua(
                allowed_ua_list,
                config['predefined_user_agents']['allowed']
            )
            
            if allowed_ua:
                logging.info(f"{domain}: Selected allowed UA: {allowed_ua} (source: {allowed_ua_type})")
            else:
                logging.warning(f"{domain}: No allowed UA found (empty robots.txt or predefined list)")
            
            # Find best matching disallowed UA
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
            
            # Store robots.txt
            if robots_resp.status_code < 400:
                if robots_redirect_count > 0:
                    chain_str = " -> ".join(robots_redirect_chain)
                    logging.info(f"{domain}: robots.txt redirect chain: {chain_str} ({robots_redirect_count} redirects, status: {robots_resp.status_code})")
                else:
                    logging.info(f"{domain}: Fetched robots.txt (status: {robots_resp.status_code})")
            else:
                logging.info(f"{domain}: robots.txt returned {robots_resp.status_code}, skipping")
            
            # Store robots.txt headers + content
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
            # Fall back to first predefined UAs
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
        
        # STEP 2: Build final UA list and fetch root with all UAs
        # Filter out None values from allowed_ua and disallowed_ua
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
    
        # Don't overwrite headers_data - it already contains robots.txt info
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
        
        # STEP 3: Fetch remaining special paths (exclude robots.txt since already fetched)
        remaining_special_paths = [(fname, path) for fname, path in SPECIAL_PATHS if path != "/robots.txt"]
        special_tasks = [
            fetch_special_path(domain, base_url, fname, path, base_delay, http_client)
            for fname, path in remaining_special_paths
        ]
        special_results = await asyncio.gather(*special_tasks, return_exceptions=True)
        
        special_index = 2  # Start from 2 since robots.txt is special_1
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
        
        # Check if UA requests that HAD redirects ended up at the same final URL
        ua_redirected_final_urls = []
        total_ua_requests = 0
        requests_with_redirects = 0
        
        for key, value in headers_data.items():
            # Only check UA requests (ua1, ua2, ua3, ua4, ua5 - variable count)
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


def calculate_delay(status, base):
    """Calculate delay without blocking - returns seconds"""
    if status == 429:
        return base * ADAPTIVE_DELAYS['429_multiplier']
    elif status == 403:
        return base * ADAPTIVE_DELAYS['403_multiplier']
    elif status == 430:
        return base * ADAPTIVE_DELAYS['430_multiplier']
    else:
        return base


async def process_retry_with_http(retry_item):
    """Process a single retry using regular HTTP fetching."""
    domain = retry_item["domain"]
    url = retry_item["url"]
    
    logging.info(f"{domain}: Processing retry for {url} with HTTP")
    
    output_file = os.path.join(PATHS['output_dir'], domain + ".json")
    
    # Get or create per-domain lock for output file writes
    if domain not in domain_file_locks:
        domain_file_locks[domain] = asyncio.Lock()
    domain_lock = domain_file_locks[domain]
    
    try:
        async with httpx.AsyncClient(
            follow_redirects=True,
            max_redirects=3,
            timeout=HTTP_TIMEOUT,
            http2=HTTP2_ENABLED
        ) as http_client:
            if retry_item["type"] == "ua":
                ua = retry_item["ua"]
                index = retry_item["index"]
                resp, final_url, redirect_count, redirect_chain = await fetch_http(url, ua, http_client)

                if redirect_count > 0:
                    chain_str = " -> ".join(redirect_chain)
                    logging.info(f"{domain}: UA{index+1} (HTTP retry) redirect chain: {chain_str} ({redirect_count} redirects, status: {resp.status_code})")
                else:
                    logging.info(f"{domain}: Fetched root_ua{index+1} via HTTP retry (status: {resp.status_code})")

                async with domain_lock:
                    if os.path.exists(output_file):
                        async with aiofiles.open(output_file, "r", encoding="utf-8") as f:
                            record = json.loads(await f.read())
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
                        async with aiofiles.open(output_file, "w", encoding="utf-8") as f:
                            await f.write(json.dumps(record, ensure_ascii=False))

            elif retry_item["type"] == "path":
                path = retry_item["path"]
                resp, final_url, redirect_count, redirect_chain = await fetch_http(url, USER_AGENTS[0], http_client)

                if resp.status_code < 400:
                    if redirect_count > 0:
                        chain_str = " -> ".join(redirect_chain)
                        logging.info(f"{domain}: {path} (HTTP retry) redirect chain: {chain_str} ({redirect_count} redirects, status: {resp.status_code})")
                    else:
                        logging.info(f"{domain}: Fetched {path} via HTTP retry (status: {resp.status_code})")

                async with domain_lock:
                    if os.path.exists(output_file):
                        async with aiofiles.open(output_file, "r", encoding="utf-8") as f:
                            record = json.loads(await f.read())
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
                                    "user_agent": USER_AGENTS[0],
                                    "content": _safe_str(resp.text) if resp.status_code < 400 else None
                                }
                                break
                        async with aiofiles.open(output_file, "w", encoding="utf-8") as f:
                            await f.write(json.dumps(record, ensure_ascii=False))
        
        # Remove from pending
        async with retry_lock:
            if domain in pending_retries:
                retry_type = (retry_item["type"], retry_item.get("index") or retry_item.get("path"))
                if retry_type in pending_retries[domain]:
                    pending_retries[domain].remove(retry_type)
                if not pending_retries[domain]:
                    del pending_retries[domain]
    
    except Exception as e:
        logging.error(f"{domain}: Error processing retry for {url}: {e}")


RETRY_BATCH_SIZE = config['crawler'].get('retry_batch_size', 100)


async def process_ready_retries(semaphore, worker_ids, max_batch=None):
    """Process ready retries (whose retry_time has elapsed). Caps per-cycle batch to avoid bursts."""
    if max_batch is None:
        max_batch = RETRY_BATCH_SIZE
    
    ready = []
    next_retry_in = None
    async with retry_lock:
        now = time.time()
        still_pending = []
        for item in retry_queue:
            if now >= item["retry_time"] and len(ready) < max_batch:
                ready.append(item)
            else:
                still_pending.append(item)
                delay = item["retry_time"] - now
                if next_retry_in is None or delay < next_retry_in:
                    next_retry_in = delay
        retry_queue[:] = still_pending
    
    if not ready:
        if still_pending:
            next_in = max(0.0, next_retry_in) if next_retry_in is not None else None
            next_msg = f"; next ready in {next_in:.1f}s" if next_in is not None else ""
            logging.info(f"Retry queue pending: {len(still_pending)} (ready=0{next_msg})")
        return 0
    
    logging.info(
        f"Processing {len(ready)} ready retries (cap={max_batch}); pending after dequeue: {len(still_pending)}"
    )
    tasks = []
    for retry in ready:
        async def process_with_sem(r=retry):
            async with semaphore:
                worker_id = await worker_ids.get()
                try:
                    logging.info(
                        f"Retry worker {worker_id}/{MAX_CONCURRENT_DOMAINS} processing {r['domain']}: {r['url']}"
                    )
                    await process_retry_with_http(r)
                finally:
                    worker_ids.put_nowait(worker_id)
        tasks.append(asyncio.create_task(process_with_sem()))
    await asyncio.gather(*tasks, return_exceptions=True)
    return len(ready)


async def retry_worker(semaphore, stop_event, worker_ids):
    """Background task that continuously processes ready retries during crawling."""
    while not stop_event.is_set():
        await process_ready_retries(semaphore, worker_ids)
        # Check every 2 seconds for ready retries
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=2.0)
        except asyncio.TimeoutError:
            pass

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
    global progress_lock, retry_queue, retry_lock, pending_retries, domain_file_locks, worker_id_pool
    progress_lock = asyncio.Lock()
    retry_queue = []
    retry_lock = asyncio.Lock()
    pending_retries = {}
    domain_file_locks = {}
    
    all_domains = load_all_domains()
    total_count = len(all_domains)
    completed_domains = load_completed_domains()
    
    logging.info(f"Starting crawler. Total domains: {total_count}")
    logging.info(f"Concurrency: {MAX_CONCURRENT_DOMAINS} parallel domains")
    logging.info(f"Batch size: {BATCH_SIZE} domains per batch")
    if completed_domains:
        logging.info(f"Resuming: {len(completed_domains)} domains already completed")
    
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOMAINS)
    logging.info(f"Semaphore instance id: {id(semaphore)} (max={MAX_CONCURRENT_DOMAINS})")
    worker_id_pool = asyncio.Queue()
    for worker_id in range(1, MAX_CONCURRENT_DOMAINS + 1):
        worker_id_pool.put_nowait(worker_id)
    processed_count = [len(completed_domains)]  # Start with already completed count
    
    # Start background retry worker
    stop_event = asyncio.Event()
    retry_task = asyncio.create_task(retry_worker(semaphore, stop_event, worker_id_pool))
    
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
                crawl_domain_with_semaphore(
                    domain,
                    BASE_DELAY,
                    semaphore,
                    processed_count,
                    total_count,
                    completed_domains,
                    worker_id_pool,
                )
            )
            tasks.append(task)
        
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        for domain, result in zip(remaining, results):
            if isinstance(result, Exception):
                logging.exception(f"CRITICAL ERROR for {domain}: {result}")
    
    # Stop background retry worker
    stop_event.set()
    await retry_task
    
    # Process any remaining retries that haven't become ready yet
    if retry_queue:
        logging.info(f"Processing remaining retries: {len(retry_queue)} in queue")
        
        # Wait until all retries are ready (wait for the latest one)
        async with retry_lock:
            latest = max(item["retry_time"] for item in retry_queue)
        wait_time = latest - time.time()
        if wait_time > 0:
            logging.info(f"Waiting {wait_time:.1f}s for all retries to become ready...")
            await asyncio.sleep(wait_time)
        
        # Drain queue in batches
        while retry_queue:
            processed = await process_ready_retries(semaphore, worker_id_pool)
            if processed == 0:
                break
    
    logging.info("\n" + "="*60)
    logging.info(f"Crawler finished successfully! Processed {processed_count[0]}/{total_count} domains")
    logging.info(f"Retry mechanism: URL-level non-blocking queue with HTTP retry")


if __name__ == "__main__":
    asyncio.run(main())
