import argparse, asyncio, httpx, random, time, json, os
from typing import Optional, Any, List, Dict
from pathlib import Path
from datetime import datetime
try:
    from asyncio_throttle import Throttler
except ImportError:  # fallback if lib missing
    Throttler = None  # type: ignore
from typing import Dict, Any, List

# --- helpers for ID handling ---
def singularize(entity_type: str) -> str:
    # naive singularization: drop trailing 's' if present
    return entity_type[:-1] if entity_type.endswith('s') and len(entity_type) > 1 else entity_type

def make_unknown_pseudo_id(rand: random.Random, entity_type: str) -> str:
    # generate a pseudo ID that should not exist in the server's link map
    prefix = singularize(entity_type)
    token = ''.join(rand.choice('abcdefghijklmnopqrstuvwxyz0123456789') for _ in range(12))
    return f"{prefix}_ps_{token}"

# Simple moving stats collector
class LatencyStats:
    def __init__(self):
        self.samples: List[float] = []
    def add(self, v: float):
        self.samples.append(v)
    def summary(self):
        if not self.samples:
            return {}
        s = sorted(self.samples)
        return {
            'count': len(s),
            'avg_ms': sum(s)/len(s)*1000,
            'p50_ms': s[int(0.5*len(s))]*1000,
            'p95_ms': s[int(0.95*len(s))-1]*1000,
        }

# Variable logger for debugging: writes transactions and ID snapshots to files
class VarLogger:
    def __init__(self, base_dir: str, log_transactions: bool, truncate_per_entity: int = 500):
        self.base = Path(base_dir)
        self.base.mkdir(parents=True, exist_ok=True)
        self.txn_path = self.base / 'transactions.jsonl'
        self.ids_path = self.base / 'ids.json'
        self.log_transactions = log_transactions
        self.truncate_per_entity = truncate_per_entity
        self._lock = asyncio.Lock()
        # Create an initial empty ids.json so the file is present early
        if not self.ids_path.exists():
            self.ids_path.write_text(json.dumps({'ts': datetime.utcnow().isoformat() + 'Z', 'ids': {}}, indent=2))

    async def log_transaction(self, et: str, req: Dict[str, Any], resp: Dict[str, Any], extra: Dict[str, Any] | None = None):
        if not self.log_transactions:
            return
        rec = {
            'ts': datetime.utcnow().isoformat() + 'Z',
            'entity_type': et,
            'request': req,
            'response': {'id': resp.get('id'), 'entity_type': resp.get('entity_type')},
        }
        if extra:
            rec.update({'extra': extra})
        line = json.dumps(rec)
        async with self._lock:
            with self.txn_path.open('a') as f:
                f.write(line + '\n')

    async def save_ids_snapshot(self, id_bag: Dict[str, List[str]]):
        snap = {}
        for et, ids in id_bag.items():
            if self.truncate_per_entity > 0 and len(ids) > self.truncate_per_entity:
                snap[et] = ids[-self.truncate_per_entity:]
            else:
                snap[et] = ids
        async with self._lock:
            self.ids_path.write_text(json.dumps({'ts': datetime.utcnow().isoformat() + 'Z', 'ids': snap}, indent=2))

def build_nested_refs(rand: random.Random, id_bag: Dict[str, List[str]], entity_types: List[str], depth: int, breadth: int, refs_per_node: int, link_prob: float = 0.8) -> Dict[str, Any]:
    node: Dict[str, Any] = {'meta': {'d': depth, 'b': breadth, 'r': refs_per_node}}
    # inject some refs at this node
    node['refs'] = []
    for _ in range(rand.randint(1, max(1, refs_per_node))):
        if id_bag:
            et = rand.choice([et for et in entity_types if id_bag.get(et)]) if entity_types else None
            if et and id_bag.get(et):
                node['refs'].append({'type': et, 'id': rand.choice(id_bag[et])})
    # children
    if depth > 0:
        node['children'] = []
        for _ in range(rand.randint(1, max(1, breadth))):
            if rand.random() < link_prob:
                node['children'].append(build_nested_refs(rand, id_bag, entity_types, depth-1, breadth, refs_per_node, link_prob))
            else:
                node['children'].append({'leaf': True, 'note': rand.random()})
    return node

async def fetch_entity_types(client, base_url):
    r = await client.get(f"{base_url}/schema")
    r.raise_for_status()
    return r.json()['entity_types']

async def worker(name: int, cfg, client, entity_types, id_bag, stats, errors, throttler, var_logger: VarLogger):
    rand = random.Random(cfg.seed + name)
    while True:
        if stats['done'] >= cfg.total:
            return
        et = rand.choice(entity_types)
        amplify = rand.randint(1, cfg.max_amplify)
        payload = {
            'note': f"worker {name} seq {stats['done']}",
            'rand': rand.random(),
            'refs': []
        }
        # Insert a few previously seen IDs to create link potential
        used_valid = 0
        for _ in range(rand.randint(1, cfg.max_refs_per_doc)):
            if id_bag:
                candidates = [k for k,v in id_bag.items() if v]
                if candidates:
                    ref_et = rand.choice(candidates)
                    payload['refs'].append({
                        'type': ref_et,
                        'id': rand.choice(id_bag[ref_et])
                    })
                    used_valid += 1
        # Ensure a minimum number of valid IDs per request if configured
        min_per_req = getattr(cfg, 'use_ids_min_per_req', 0)
        while id_bag and used_valid < min_per_req:
            candidates = [k for k,v in id_bag.items() if v]
            if not candidates:
                break
            ref_et = rand.choice(candidates)
            payload['refs'].append({'type': ref_et, 'id': rand.choice(id_bag[ref_et])})
            used_valid += 1
        # Build nested graph of refs inside the payload to create deep linking
        if cfg.req_nest_depth > 0 and cfg.req_nest_breadth > 0:
            payload['graph'] = build_nested_refs(rand, id_bag, entity_types, cfg.req_nest_depth, cfg.req_nest_breadth, cfg.req_refs_per_node, cfg.req_link_prob)

        body = {
            'payload': payload,
            'amplify': amplify,
            'ref_max_depth': rand.randint(2, cfg.max_nest),
            'ref_max_refs': rand.randint(1, cfg.max_refs_global),
            'blob_text_size': rand.randint(cfg.min_blob_text, cfg.max_blob_text),
            'blob_numbers': rand.randint(cfg.min_blob_numbers, cfg.max_blob_numbers),
            'blob_flags': rand.randint(cfg.min_blob_flags, cfg.max_blob_flags),
            'compact': cfg.compact
        }
        # Optionally inject unknown pseudo IDs to provoke expected failures in strict replay
        inj_prob = getattr(cfg, 'inject_unknown_id_prob', 0.0)
        if inj_prob > 0.0 and rand.random() < inj_prob:
            count = max(1, getattr(cfg, 'unknown_id_count', 1))
            for _ in range(count):
                ref_et = rand.choice(entity_types)
                payload['refs'].append({'type': ref_et, 'id': make_unknown_pseudo_id(rand, ref_et)})
        start = time.perf_counter()
        try:
            # Optional global RPS throttle
            if throttler is not None:
                async with throttler:
                    resp = await client.post(f"{cfg.server}/create/{et}", json=body, timeout=cfg.timeout)
            else:
                resp = await client.post(f"{cfg.server}/create/{et}", json=body, timeout=cfg.timeout)
            if resp.status_code == 200:
                data = resp.json()
                stats['done'] += 1
                lid = data['id']
                id_bag.setdefault(et, []).append(lid)
                # Persist IDs immediately so stopping mid-run still leaves latest IDs on disk
                try:
                    await var_logger.save_ids_snapshot(id_bag)
                except Exception:
                    pass
                latency = time.perf_counter() - start
                stats['latencies'].add(latency)
                await var_logger.log_transaction(et, body, data, extra={'worker': name})
                if cfg.save_ids_every > 0 and stats['done'] % cfg.save_ids_every == 0:
                    await var_logger.save_ids_snapshot(id_bag)
                # Optional verification GET
                if cfg.verify_get_every > 0 and stats['done'] % cfg.verify_get_every == 0:
                    try:
                        get_url = f"{cfg.server}/get/{et}/{lid}"
                        gr = await client.get(get_url)
                        if gr.status_code != 200:
                            errors.append({'get_code': gr.status_code, 'url': get_url})
                        else:
                            gj = gr.json()
                            await var_logger.log_transaction(et, {'method': 'GET', 'url': get_url}, gj, extra={'worker': name, 'op': 'get'})
                    except Exception as ge:
                        errors.append({'get_ex': str(ge)})
                # Occasionally fetch aggregate to generate large nested reads
                if cfg.aggregate_every > 0 and stats['done'] % cfg.aggregate_every == 0:
                    try:
                        agg = await client.get(f"{cfg.server}/aggregate/{cfg.aggregate_sample}")
                        if agg.status_code != 200:
                            errors.append({'aggregate_code': agg.status_code})
                        else:
                            jd = agg.json()
                            if jd.get('disabled'):
                                # Stop future aggregate calls
                                cfg.aggregate_every = 0
                    except Exception as e:
                        errors.append({'aggregate_ex': str(e)})
            else:
                errors.append({'code': resp.status_code, 'text': resp.text})
        except Exception as e:
            errors.append({'ex': str(e)})
            # Backoff on burst errors
            if cfg.error_backoff > 0:
                await asyncio.sleep(cfg.error_backoff)
        # Optional per-request delay (random between min/max)
        if cfg.max_delay > 0:
            if cfg.min_delay > cfg.max_delay:
                cfg.min_delay, cfg.max_delay = cfg.max_delay, cfg.min_delay  # swap just in case
            await asyncio.sleep(random.uniform(cfg.min_delay, cfg.max_delay))

        if stats['done'] % cfg.report_every == 0 and stats['done'] > 0:
            summ = stats['latencies'].summary()
            print(f"[PROGRESS] {stats['done']}/{cfg.total} avg={summ.get('avg_ms',0):.1f}ms p95={summ.get('p95_ms',0):.1f}ms errors={len(errors)}")

async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--server', default='http://localhost:8000')
    ap.add_argument('--total', type=int, default=1000)
    ap.add_argument('--concurrency', type=int, default=50)
    ap.add_argument('--timeout', type=float, default=30.0)
    ap.add_argument('--max-amplify', type=int, default=5)
    ap.add_argument('--max-ref-per-doc', type=int, default=8, dest='max_refs_per_doc')
    ap.add_argument('--seed', type=int, default=1337)
    ap.add_argument('--max-nest', type=int, default=6)
    ap.add_argument('--max-refs-global', type=int, default=15, dest='max_refs_global')
    ap.add_argument('--min-blob-text', type=int, default=64, dest='min_blob_text')
    ap.add_argument('--max-blob-text', type=int, default=512, dest='max_blob_text')
    ap.add_argument('--min-blob-numbers', type=int, default=16, dest='min_blob_numbers')
    ap.add_argument('--max-blob-numbers', type=int, default=64, dest='max_blob_numbers')
    ap.add_argument('--min-blob-flags', type=int, default=8, dest='min_blob_flags')
    ap.add_argument('--max-blob-flags', type=int, default=64, dest='max_blob_flags')
    ap.add_argument('--aggregate-every', type=int, default=500, dest='aggregate_every')
    # Request-side nested link graph controls
    ap.add_argument('--req-nest-depth', type=int, default=3)
    ap.add_argument('--req-nest-breadth', type=int, default=2)
    ap.add_argument('--req-refs-per-node', type=int, default=2)
    ap.add_argument('--req-link-prob', type=float, default=0.8, dest='req_link_prob')
    ap.add_argument('--aggregate-sample', type=int, default=30, dest='aggregate_sample')
    # Slowing options
    ap.add_argument('--rps', type=float, default=0.0, help='Global approximate requests per second (0 to disable)')
    ap.add_argument('--min-delay', type=float, default=0.0, dest='min_delay', help='Minimum per-request sleep (seconds)')
    ap.add_argument('--max-delay', type=float, default=0.0, dest='max_delay', help='Maximum per-request sleep (seconds)')
    ap.add_argument('--report-every', type=int, default=250, dest='report_every')
    # Connection control
    ap.add_argument('--max-connections', type=int, default=50, dest='max_connections', help='Maximum simultaneous connections in pool')
    ap.add_argument('--max-keepalive', type=int, default=20, dest='max_keepalive', help='Maximum keep-alive (idle) connections')
    ap.add_argument('--http2', action='store_true', help='Enable HTTP/2 if server supports')
    # Convenience slow mode
    ap.add_argument('--slow-mode', action='store_true', help='Alias to set low RPS (2) and delays (0.1-0.3) unless overridden')
    # Error handling
    ap.add_argument('--error-backoff', type=float, default=0.0, dest='error_backoff', help='Seconds to sleep after a request error')
    ap.add_argument('--compact', action='store_true', help='Send compact=true to server to shrink payloads')
    ap.add_argument('--ramp-every', type=int, default=0, dest='ramp_every', help='If >0, increase concurrency by 1 every N successful calls (soft ramp)')
    # Variable logging & verification
    ap.add_argument('--vars-dir', type=str, default='data/vars', dest='vars_dir', help='Directory to save IDs and transactions')
    ap.add_argument('--log-transactions', action='store_true', help='Log each successful request/response to transactions.jsonl')
    ap.add_argument('--save-ids-every', type=int, default=100, dest='save_ids_every', help='Save ids.json snapshot every N successes (0 to disable)')
    ap.add_argument('--verify-get-every', type=int, default=0, dest='verify_get_every', help='Every N successes, GET the created entity to verify ID usability (0 to disable)')
    # Ensure IDs appear in early requests & optionally inject unknown IDs
    ap.add_argument('--warmup-create', type=int, default=0, dest='warmup_create', help='Before starting workers, create N docs to collect initial IDs (0 to disable)')
    ap.add_argument('--use-ids-min-per-req', type=int, default=0, dest='use_ids_min_per_req', help='Ensure at least this many known IDs are included in each request (0 to disable)')
    ap.add_argument('--inject-unknown-id-prob', type=float, default=0.0, dest='inject_unknown_id_prob', help='Probability per request to append unknown pseudo ID refs (0.0 to disable)')
    ap.add_argument('--unknown-id-count', type=int, default=1, dest='unknown_id_count', help='How many unknown pseudo IDs to add when triggered')
    cfg = ap.parse_args()

    # Apply slow-mode defaults if requested and not explicitly set by user
    if cfg.slow_mode:
        if cfg.rps == 0.0:
            cfg.rps = 2.0
        if cfg.max_delay == 0.0 and cfg.min_delay == 0.0:
            cfg.min_delay, cfg.max_delay = 0.1, 0.3
        if cfg.concurrency > 10:  # tame concurrency
            cfg.concurrency = 10

    limits = httpx.Limits(max_connections=cfg.max_connections, max_keepalive_connections=cfg.max_keepalive)
    async with httpx.AsyncClient(http2=cfg.http2, limits=limits, timeout=cfg.timeout) as client:
        entity_types = await fetch_entity_types(client, cfg.server)
        stats = {'done': 0, 'latencies': LatencyStats()}
        errors: List[Any] = []
        id_bag: Dict[str, List[str]] = {}
        var_logger = VarLogger(cfg.vars_dir, cfg.log_transactions)
        throttler = None
        if cfg.rps > 0 and Throttler is not None:
            # rate_limit is number of entries per second
            throttler = Throttler(rate_limit=cfg.rps)
            print(f"[THROTTLE] Enabled global RPS limit ~{cfg.rps}")
        elif cfg.rps > 0 and Throttler is None:
            print("[WARN] asyncio-throttle not installed; --rps ignored")
        if cfg.max_delay > 0:
            print(f"[DELAY] Per-request random delay in [{cfg.min_delay}, {cfg.max_delay}] seconds")
        print(f"[POOL] max_connections={cfg.max_connections} max_keepalive={cfg.max_keepalive} http2={cfg.http2}")

        # Warmup to collect initial IDs, improving chance that recorded requests contain IDs
        if cfg.warmup_create > 0:
            created = 0
            while created < cfg.warmup_create:
                try:
                    et = random.choice(entity_types)
                    warm_body = {
                        'payload': {'note': f'warmup {created}', 'rand': random.random(), 'refs': []},
                        'amplify': 1,
                        'ref_max_depth': 2,
                        'ref_max_refs': 1,
                        'blob_text_size': 32,
                        'blob_numbers': 8,
                        'blob_flags': 4,
                        'compact': True,
                    }
                    r = await client.post(f"{cfg.server}/create/{et}", json=warm_body, timeout=cfg.timeout)
                    if r.status_code == 200:
                        jid = r.json().get('id')
                        if jid:
                            id_bag.setdefault(et, []).append(jid)
                    created += 1
                except Exception:
                    created += 1  # do not block forever on warmup errors
        tasks = [asyncio.create_task(worker(i, cfg, client, entity_types, id_bag, stats, errors, throttler, var_logger)) for i in range(cfg.concurrency)]
        if cfg.ramp_every > 0:
            # Monitor and add workers gradually
            async def ramp_controller():
                next_target = stats['done'] + cfg.ramp_every
                while stats['done'] < cfg.total:
                    await asyncio.sleep(0.5)
                    if stats['done'] >= next_target and len(tasks) < cfg.concurrency:
                        idx = len(tasks)
                        tasks.append(asyncio.create_task(worker(idx, cfg, client, entity_types, id_bag, stats, errors, throttler, var_logger)))
                        print(f"[RAMP] Added worker {idx}; active={len(tasks)}")
                        next_target += cfg.ramp_every
            await asyncio.gather(*(tasks + [ramp_controller()]))
        else:
            await asyncio.gather(*tasks)

    # Final snapshot of IDs for convenience
    try:
        import asyncio as _asyncio
        if isinstance(var_logger, VarLogger):
            # We are still in async context; safe to await
            await var_logger.save_ids_snapshot(id_bag)
    except Exception:
        pass

    print('--- DONE ---')
    print(json.dumps({'progress': stats['done'], 'errors': len(errors), 'lat_summary': stats['latencies'].summary()}, indent=2))
    if errors:
        print('sample errors', errors[:5])

if __name__ == '__main__':
    asyncio.run(main())
