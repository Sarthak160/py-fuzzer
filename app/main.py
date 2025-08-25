from fastapi import FastAPI, Body
from fastapi.middleware.gzip import GZipMiddleware
from starlette.middleware.base import BaseHTTPMiddleware
from pydantic import BaseModel, Field
from typing import List, Dict, Any, Optional
import random, string, time, os, hashlib, json
import asyncio
from pathlib import Path
from copy import deepcopy

app = FastAPI(title="Templatization Stress Test API")

# Environment-driven safety knobs for recording tools (e.g., Keploy)
COMPACT_MODE = os.getenv('RECORDING_COMPACT', '0').lower() in ('1', 'true', 'yes')
MAX_STORE_PER_ENTITY = int(os.getenv('MAX_STORE_PER_ENTITY', '0') or 0)  # 0 => unlimited
MAX_RESPONSE_BYTES = int(os.getenv('RECORDING_MAX_RESPONSE_BYTES', '0') or 0)  # 0 => unlimited
DISABLE_AGGREGATE = os.getenv('RECORDING_DISABLE_AGGREGATE', '0').lower() in ('1','true','yes')
DISABLE_GZIP = os.getenv('RECORDING_DISABLE_GZIP', '0').lower() in ('1','true','yes')
DETERMINISTIC_MODE = os.getenv('DETERMINISTIC', '0').lower() in ('1', 'true', 'yes')
DETERMINISTIC_SEED = int(os.getenv('DETERMINISTIC_SEED', '1337') or 1337)
DETERMINISTIC_TS = os.getenv('DETERMINISTIC_TS', '0').lower() in ('1', 'true', 'yes')
MAX_INFLIGHT = int(os.getenv('MAX_INFLIGHT', '0') or 0)  # 0 => unlimited
STRIP_BLOBS = os.getenv('RECORDING_STRIP_BLOBS', '0').lower() in ('1','true','yes')
STRIP_REFS = os.getenv('RECORDING_STRIP_REFS', '0').lower() in ('1','true','yes')
IDEMPOTENT_CREATES = os.getenv('IDEMPOTENT_CREATES', '0').lower() in ('1','true','yes')
FORCE_CONN_CLOSE = os.getenv('RECORDING_FORCE_CONNECTION_CLOSE', '0').lower() in ('1','true','yes')
REPLAY_ONLY = os.getenv('REPLAY_ONLY', '0').lower() in ('1','true','yes')
REPLAY_FRESH_ALIAS = os.getenv('REPLAY_FRESH_ALIAS', '0').lower() in ('1','true','yes')

# Optional gzip
if not DISABLE_GZIP:
    app.add_middleware(GZipMiddleware, minimum_size=1024)

# Optional force Connection: close to help recorders that struggle with keep-alive
if FORCE_CONN_CLOSE:
    class _ConnCloseMiddleware(BaseHTTPMiddleware):
        async def dispatch(self, request, call_next):
            response = await call_next(request)
            response.headers['Connection'] = 'close'
            return response
    app.add_middleware(_ConnCloseMiddleware)

# JSON persistence path for stable state across runs
STORE_PATH = Path(os.getenv('STORE_JSON_PATH', 'data/store.json')).resolve()
STORE_PATH.parent.mkdir(parents=True, exist_ok=True)
REPLAY_FILE_PATH = Path(os.getenv('REPLAY_FILE', 'data/replay.flag')).resolve()
REPLAY_FILE_PATH.parent.mkdir(parents=True, exist_ok=True)

# Mutable runtime config (tweakable via admin endpoint)
CONFIG: Dict[str, Any] = {
    'compact': COMPACT_MODE,
    'deterministic': DETERMINISTIC_MODE,
    'seed': DETERMINISTIC_SEED,
    'deterministic_ts': DETERMINISTIC_TS,
    'idempotent_creates': IDEMPOTENT_CREATES,
    'replay_only': REPLAY_ONLY,
    'replay_fresh_alias': REPLAY_FRESH_ALIAS,
}

# Global counter to stabilize sequences when deterministic
COUNTER = 0

# Global semaphore to limit concurrent create calls (mitigates recorder panics)
SEMAPHORE = asyncio.Semaphore(MAX_INFLIGHT) if MAX_INFLIGHT > 0 else None

# In-memory stores
STORES: Dict[str, Dict[str, Dict[str, Any]]] = {
    'users': {},
    'projects': {},
    'tasks': {},
    'comments': {},
    'files': {},
    'artifacts': {},
    'reports': {},
}

# Idempotence index: per-entity mapping from request-hash -> generated id
INDEX: Dict[str, Dict[str, str]] = {
    'users': {},
    'projects': {},
    'tasks': {},
    'comments': {},
    'files': {},
    'artifacts': {},
    'reports': {},
}

ENTITY_TYPES = list(STORES.keys())

# Helpers

# Pseudonymization maps: real ID -> pseudo ID and reverse, per-entity
LINK_MAP_FWD: Dict[str, Dict[str, str]] = {et: {} for et in STORES.keys()}
LINK_MAP_REV: Dict[str, Dict[str, str]] = {et: {} for et in STORES.keys()}
# Track all aliases issued for a real id so multiple pseudo IDs can resolve to same record
LINK_ALIASES: Dict[str, Dict[str, List[str]]] = {et: {} for et in STORES.keys()}

def _pseudo_for(entity_type: str, real_id: str) -> str:
    """Generate a pseudo id for a real id. Deterministic if CONFIG['deterministic'] else random."""
    prefix = entity_type[:-1]
    if CONFIG.get('deterministic'):
        mat = f"{CONFIG.get('seed')}::{entity_type}::{real_id}".encode()
        h = hashlib.sha256(mat).hexdigest()[:12]
        return f"{prefix}_ps_{h}"
    else:
        rng = random.Random()
        return f"{prefix}_ps_{''.join(rng.choices(string.ascii_lowercase + string.digits, k=12))}"

def _map_id(entity_type: str, real_id: str) -> str:
    """Get or create pseudo id for real id."""
    if not real_id:
        return real_id
    fwd = LINK_MAP_FWD.setdefault(entity_type, {})
    rev = LINK_MAP_REV.setdefault(entity_type, {})
    if real_id in fwd:
        return fwd[real_id]
    # Create new mapping, ensure no collision on pseudo side
    for _ in range(5):
        pseudo = _pseudo_for(entity_type, real_id)
        if pseudo not in rev:
            fwd[real_id] = pseudo
            rev[pseudo] = real_id
            _persist()
            return pseudo
    # Fallback with suffix to avoid collision if somehow deterministic collided
    suffix = hashlib.md5(real_id.encode()).hexdigest()[:6]
    pseudo = f"{entity_type[:-1]}_ps_{suffix}"
    fwd[real_id] = pseudo
    rev[pseudo] = real_id
    _persist()
    return pseudo

def _unmap_id(entity_type: str, pseudo_id: str) -> str:
    if not pseudo_id:
        return pseudo_id
    rev = LINK_MAP_REV.setdefault(entity_type, {})
    return rev.get(pseudo_id, pseudo_id)

def _issue_pseudo(entity_type: str, real_id: str, overwrite_canonical: bool = False) -> str:
    """Always create a new pseudo alias for a real id, register it and return.
    If overwrite_canonical is True, update LINK_MAP_FWD to this alias (used to flip canonical during replay).
    """
    if not real_id:
        return real_id
    rev = LINK_MAP_REV.setdefault(entity_type, {})
    aliases = LINK_ALIASES.setdefault(entity_type, {}).setdefault(real_id, [])
    # Deterministic issuance based on alias index when in deterministic mode
    if CONFIG.get('deterministic'):
        idx = len(aliases)
        mat = json.dumps({'seed': CONFIG.get('seed'), 'entity': entity_type, 'real': real_id, 'alias_idx': idx}, sort_keys=True).encode()
        base = hashlib.sha256(mat).hexdigest()[:12]
        pseudo = f"{entity_type[:-1]}_ps_{base}"
        # Ensure uniqueness if collision
        n = 0
        while pseudo in rev:
            n += 1
            mat = json.dumps({'seed': CONFIG.get('seed'), 'entity': entity_type, 'real': real_id, 'alias_idx': idx, 'n': n}, sort_keys=True).encode()
            base = hashlib.sha256(mat).hexdigest()[:12]
            pseudo = f"{entity_type[:-1]}_ps_{base}"
    else:
        rng = random.Random()
        pseudo = f"{entity_type[:-1]}_ps_{''.join(rng.choices(string.ascii_lowercase + string.digits, k=12))}"
        while pseudo in rev:
            pseudo = f"{entity_type[:-1]}_ps_{''.join(random.choices(string.ascii_lowercase + string.digits, k=12))}"
    # Register new alias
    aliases.append(pseudo)
    LINK_MAP_REV[entity_type][pseudo] = real_id
    # Canonical alias behavior
    fwd = LINK_MAP_FWD.setdefault(entity_type, {})
    if overwrite_canonical:
        fwd[real_id] = pseudo
        # Invalidate older aliases for this real id so old IDs stop working
        old_aliases = [a for a in aliases if a != pseudo]
        for oa in old_aliases:
            try:
                LINK_MAP_REV[entity_type].pop(oa, None)
            except Exception:
                pass
        # Keep only the latest alias in the list
        LINK_ALIASES[entity_type][real_id] = [pseudo]
    else:
        fwd.setdefault(real_id, pseudo)
    _persist()
    return pseudo

def _mask_refs_in_obj(obj: Any) -> Any:
    """Recursively mask link refs in arbitrary payloads (dicts/lists)."""
    if isinstance(obj, dict):
        # Link-like object
        if 'id' in obj and 'type' in obj and isinstance(obj.get('type'), str) and obj['type'] in ENTITY_TYPES and isinstance(obj.get('id'), str):
            et = obj['type']
            real_id = obj['id']
            obj = dict(obj)  # shallow copy
            obj['id'] = _map_id(et, real_id)
        # Recurse
        return {k: _mask_refs_in_obj(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [_mask_refs_in_obj(v) for v in obj]
    else:
        return obj

def _unmask_refs_in_obj(obj: Any) -> Any:
    """Recursively unmask link refs in arbitrary payloads (dicts/lists)."""
    if isinstance(obj, dict):
        if 'id' in obj and 'type' in obj and isinstance(obj.get('type'), str) and obj['type'] in ENTITY_TYPES and isinstance(obj.get('id'), str):
            et = obj['type']
            pseudo_id = obj['id']
            obj = dict(obj)
            obj['id'] = _unmap_id(et, pseudo_id)
        return {k: _unmask_refs_in_obj(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [_unmask_refs_in_obj(v) for v in obj]
    else:
        return obj

def _mask_doc_for_response(doc: Dict[str, Any], prefer_top_level_pseudo: Optional[str] = None, fresh_top_level: bool = False) -> Dict[str, Any]:
    """Return a masked copy of the stored doc, converting internal real ids to pseudo for response."""
    if not isinstance(doc, dict):
        return doc
    d = deepcopy(doc)
    et = d.get('entity_type')
    # Mask top-level id
    if isinstance(et, str) and 'id' in d and isinstance(d['id'], str) and et in ENTITY_TYPES:
        real_top = d['id']
        if prefer_top_level_pseudo and _unmap_id(et, prefer_top_level_pseudo) == real_top and not CONFIG.get('replay_fresh_alias', False):
            d['id'] = prefer_top_level_pseudo
        elif fresh_top_level:
            d['id'] = _issue_pseudo(et, real_top, overwrite_canonical=CONFIG.get('replay_fresh_alias', False))
        else:
            d['id'] = _map_id(et, real_top)
    # Mask any ref_* entries and nested
    def mask_links_inplace(o: Any):
        if isinstance(o, dict):
            # If this looks like a link object
            if 'id' in o and 'type' in o and isinstance(o.get('type'), str) and o['type'] in ENTITY_TYPES and isinstance(o.get('id'), str):
                o['id'] = _map_id(o['type'], o['id'])
            for k, v in list(o.items()):
                o[k] = mask_links_inplace(v)
        elif isinstance(o, list):
            return [mask_links_inplace(v) for v in o]
        return o
    d = mask_links_inplace(d)
    # Also mask any refs within payload
    if 'payload' in d:
        d['payload'] = _mask_refs_in_obj(d['payload'])
    return d

def _shrink_doc_copy(doc: Dict[str, Any]) -> Dict[str, Any]:
    """Return a size-limited copy of doc for safe recording without mutating the store."""
    if MAX_RESPONSE_BYTES <= 0:
        return deepcopy(doc)
    out = deepcopy(doc)
    def size(o: Any) -> int:
        try:
            return len(json.dumps(o))
        except Exception:
            return 0
    cur_size = size(out)
    while cur_size > MAX_RESPONSE_BYTES:
        shrunk = False
        # 1. Trim blobs
        if isinstance(out.get('blobs'), list) and out['blobs']:
            if len(out['blobs']) > 1:
                out['blobs'].pop()
                shrunk = True
            else:
                b = out['blobs'][0]
                if isinstance(b, dict):
                    if isinstance(b.get('text'), str) and len(b['text']) > 32:
                        b['text'] = b['text'][: len(b['text']) // 2]
                        shrunk = True
                    if isinstance(b.get('numbers'), list) and len(b['numbers']) > 8:
                        b['numbers'] = b['numbers'][: len(b['numbers']) // 2]
                        shrunk = True
        # 2. Trim ref_* nested keys if still too big
        if not shrunk and isinstance(out, dict):
            ref_keys = [k for k in list(out.keys()) if isinstance(k, str) and k.startswith('ref_')]
            if ref_keys:
                out.pop(ref_keys[-1], None)
                shrunk = True
        if not shrunk:
            break
        cur_size = size(out)
    return out

def _refresh_replay_settings_from_file() -> None:
    """Refresh replay-only and fresh-alias-on-replay settings from file if present.
    File may contain plain text (enables only replay_only) or JSON with keys:
    {"replay_only": bool, "replay_fresh_alias": bool} (alias key "fresh_alias" also accepted).
    """
    try:
        ro = CONFIG.get('replay_only', False)
        rfa = CONFIG.get('replay_fresh_alias', False)
        if REPLAY_FILE_PATH.exists():
            raw = REPLAY_FILE_PATH.read_text().strip()
            if raw:
                if raw[:1] in ('{', '['):
                    try:
                        data = json.loads(raw)
                        if isinstance(data, dict):
                            if isinstance(data.get('replay_only'), bool):
                                ro = data['replay_only']
                            # accept either key
                            fa = data.get('replay_fresh_alias')
                            if fa is None:
                                fa = data.get('fresh_alias')
                            if isinstance(fa, bool):
                                rfa = fa
                    except Exception:
                        pass
                else:
                    low = raw.lower()
                    ro = low in ('1','true','yes','on')
        CONFIG['replay_only'] = ro
        CONFIG['replay_fresh_alias'] = rfa
    except Exception:
        # keep previous settings on error
        pass

def _persist():
    """Persist stores and index to a JSON file. Best-effort; ignore failures."""
    try:
        payload = {
            'stores': STORES,
            'index': INDEX,
            'counter': COUNTER,
            'link_map_fwd': LINK_MAP_FWD,
            'link_map_rev': LINK_MAP_REV,
            'link_aliases': LINK_ALIASES,
            'config': {
                'seed': CONFIG.get('seed'),
                'deterministic': CONFIG.get('deterministic'),
                'deterministic_ts': CONFIG.get('deterministic_ts'),
                'idempotent_creates': CONFIG.get('idempotent_creates'),
                'replay_only': CONFIG.get('replay_only'),
                'replay_fresh_alias': CONFIG.get('replay_fresh_alias'),
            },
        }
        STORE_PATH.write_text(json.dumps(payload, separators=(',', ':'), sort_keys=False))
    except Exception:
        pass


def _load():
    """Load persisted state if available."""
    global COUNTER
    try:
        if not STORE_PATH.exists():
            return
        data = json.loads(STORE_PATH.read_text())
        stores = data.get('stores') or {}
        index = data.get('index') or {}
        link_fwd = data.get('link_map_fwd') or {}
        link_rev = data.get('link_map_rev') or {}
        link_aliases = data.get('link_aliases') or {}
        # Load only known entity types
        for et in ENTITY_TYPES:
            if isinstance(stores.get(et), dict):
                STORES[et] = stores[et]
        for et in ENTITY_TYPES:
            if isinstance(index.get(et), dict):
                INDEX[et] = index[et]
        for et in ENTITY_TYPES:
            if isinstance(link_fwd.get(et), dict):
                LINK_MAP_FWD[et] = link_fwd[et]
        for et in ENTITY_TYPES:
            if isinstance(link_rev.get(et), dict):
                LINK_MAP_REV[et] = link_rev[et]
        for et in ENTITY_TYPES:
            if isinstance(link_aliases.get(et), dict):
                LINK_ALIASES[et] = link_aliases[et]
        if isinstance(data.get('counter'), int):
            COUNTER = data['counter']
        cfg = data.get('config') or {}
        if isinstance(cfg.get('idempotent_creates'), bool):
            CONFIG['idempotent_creates'] = cfg['idempotent_creates']
        if isinstance(cfg.get('replay_only'), bool):
            CONFIG['replay_only'] = cfg['replay_only']
        if isinstance(cfg.get('replay_fresh_alias'), bool):
            CONFIG['replay_fresh_alias'] = cfg['replay_fresh_alias']
    except Exception:
        # Ignore malformed/corrupt file
        pass

def _rand_id(prefix: str, rng: random.Random) -> str:
    return f"{prefix}_{''.join(rng.choices(string.ascii_lowercase + string.digits, k=10))}"


def _random_text(size: int = 32, rng: random.Random = random.Random()) -> str:
    return ''.join(rng.choices(string.ascii_letters + string.digits + ' ', k=size))


def _choose_existing(entity_type: str, rng: random.Random) -> Optional[str]:
    store = STORES[entity_type]
    if not store:
        return None
    keys = list(store.keys())
    return keys[rng.randrange(0, len(keys))]


def _inject_links(doc: Dict[str, Any], rng: random.Random, max_refs: int = 5, depth: int = 0, max_depth: int = 4):
    if depth > max_depth:
        return
    for _ in range(rng.randint(1, max_refs)):
        et = ENTITY_TYPES[rng.randrange(0, len(ENTITY_TYPES))]
        ref_id = _choose_existing(et, rng)
        if ref_id:
            path = f"ref_{et}_{rng.randint(0, 9999)}"
            doc[path] = {
                'id': ref_id,
                'type': et,
                'meta': _random_text(24, rng),
                'nested': {}
            }
            # Recurse to create nesting
            if rng.random() < 0.6:
                _inject_links(doc[path]['nested'], rng=rng, max_refs=max_refs, depth=depth+1, max_depth=max_depth)


class BaseCreate(BaseModel):
    payload: Dict[str, Any] = Field(default_factory=dict)
    amplify: int = Field(1, ge=1, le=100, description="Factor to amplify size by replicating random blobs")
    # Optional overrides for server-side link injection & blob shaping
    ref_max_depth: Optional[int] = Field(None, ge=0, le=12)
    ref_max_refs: Optional[int] = Field(None, ge=0, le=40)
    blob_text_size: Optional[int] = Field(None, ge=32, le=8192)
    blob_numbers: Optional[int] = Field(None, ge=0, le=512)
    blob_flags: Optional[int] = Field(None, ge=0, le=256)
    compact: bool = Field(False, description="If true, force minimal sizes for safer recording")


@app.post('/create/{entity_type}')
async def create(entity_type: str, body: BaseCreate):
    # Optional server-side throttling
    if SEMAPHORE is not None:
        await SEMAPHORE.acquire()
        try:
            return await _create_impl(entity_type, body)
        finally:
            SEMAPHORE.release()
    else:
        return await _create_impl(entity_type, body)


async def _create_impl(entity_type: str, body: BaseCreate):
    if entity_type not in STORES:
        return {'error': 'unknown entity type'}
    global COUNTER
    # Stable idempotent key for identical request bodies
    try:
        # Accept pseudo IDs in the payload and unmask to real before hashing/storing
        incoming = body.dict()
        incoming['payload'] = _unmask_refs_in_obj(incoming.get('payload'))
        body_dict = incoming
    except Exception:
        body_dict = {}
    # Refresh replay settings (replay_only and replay_fresh_alias) from file if present
    _refresh_replay_settings_from_file()
    # Idempotence optional: if enabled, reuse prior doc for identical request
    req_key = hashlib.sha256(json.dumps(body_dict, sort_keys=True).encode()).hexdigest()
    # In replay-only mode, do not create new entries; only return if present
    if CONFIG.get('replay_only', False):
        prev_id = INDEX.get(entity_type, {}).get(req_key)
        if prev_id and prev_id in STORES.get(entity_type, {}):
            prev = STORES[entity_type][prev_id]
            # Optionally issue a fresh top-level alias in replay to change the response ID
            return _shrink_doc_copy(_mask_doc_for_response(deepcopy(prev), fresh_top_level=CONFIG.get('replay_fresh_alias', False)))
        return {'error': 'request not present', 'replay_only': True}
    if CONFIG.get('idempotent_creates', False):
        prev_id = INDEX.get(entity_type, {}).get(req_key)
        if prev_id:
            prev = STORES[entity_type].get(prev_id)
            if prev:
                masked = _mask_doc_for_response(deepcopy(prev))
                return _shrink_doc_copy(masked)
    # Choose RNG per-request
    if CONFIG['deterministic']:
        # Stable seed derived only from config seed, entity type, and request body (no counters/state)
        seed_payload = {
            'seed': CONFIG['seed'],
            'entity': entity_type,
            'body': body_dict,
        }
        # If creates are not idempotent, include a sequence counter for uniqueness but keep determinism across runs
        if not CONFIG.get('idempotent_creates', False):
            seed_payload['counter'] = COUNTER
        seed_material = json.dumps(seed_payload, sort_keys=True).encode()
        seed_int = int.from_bytes(hashlib.sha256(seed_material).digest()[:8], 'big')
        rng = random.Random(seed_int)
    else:
        rng = random.Random()
    new_id = _rand_id(entity_type[:-1], rng)

    base_doc = {
        'id': new_id,
        'entity_type': entity_type,
        'ts': (COUNTER if CONFIG['deterministic_ts'] else time.time()),
        'payload': body.payload,
        'blobs': [],
    }

    # Add amplified blobs to inflate response size (with optional compact override)
    effective_compact = body.compact or CONFIG.get('compact', False) or COMPACT_MODE
    if effective_compact:
        # Override to smaller safe values
        effective_amplify = 1
        text_size = min(body.blob_text_size or 128, 128)
        num_numbers = min(body.blob_numbers or 8, 8)
        num_flags = min(body.blob_flags or 8, 8)
        ref_max_depth = min(body.ref_max_depth or 2, 2)
        ref_max_refs = min(body.ref_max_refs or 3, 3)
    else:
        effective_amplify = body.amplify
        text_size = body.blob_text_size or 256
        num_numbers = body.blob_numbers or 32
        num_flags = body.blob_flags or 16
        ref_max_depth = body.ref_max_depth if body.ref_max_depth is not None else 5
        ref_max_refs = body.ref_max_refs if body.ref_max_refs is not None else 8

    if not STRIP_BLOBS:
        for _ in range(effective_amplify):
            blob = {
                'text': _random_text(text_size, rng),
                'numbers': [rng.randint(0, 10**6) for _ in range(num_numbers)],
                'flags': {f"f{i}": bool(rng.getrandbits(1)) for i in range(num_flags)},
            }
            base_doc['blobs'].append(blob)

    # Inject cross-entity links
    if not STRIP_REFS:
        _inject_links(
            base_doc,
            rng=rng,
            max_refs=ref_max_refs,
            depth=0,
            max_depth=ref_max_depth
        )

    # Store the unmasked payload (convert any pseudo ids to real before storing)
    base_doc['payload'] = _unmask_refs_in_obj(base_doc['payload'])
    STORES[entity_type][new_id] = base_doc
    # Always record the first-seen mapping from request hash to real id for replay-only lookups
    INDEX.setdefault(entity_type, {}).setdefault(req_key, new_id)
    # Optional pruning to keep memory / aggregate response bounded
    if MAX_STORE_PER_ENTITY > 0:
        store = STORES[entity_type]
        # While over limit, drop oldest inserted (dict preserves insertion order in Py3.7+)
        while len(store) > MAX_STORE_PER_ENTITY:
            oldest_key = next(iter(store.keys()))
            del store[oldest_key]

    # Optional response size limiter (approx by JSON length) for recording stability
    if MAX_RESPONSE_BYTES > 0:
    # Use module-level json to compute sizes
        def size(doc):
            try:
                return len(json.dumps(doc))
            except Exception:
                return 0
        cur_size = size(base_doc)
        # Iteratively shrink until under limit or cannot shrink further
        while cur_size > MAX_RESPONSE_BYTES:
            shrunk = False
            # 1. Trim blobs
            if base_doc.get('blobs'):
                if len(base_doc['blobs']) > 1:
                    base_doc['blobs'].pop()
                    shrunk = True
                else:
                    b = base_doc['blobs'][0]
                    if isinstance(b.get('text'), str) and len(b['text']) > 32:
                        b['text'] = b['text'][: len(b['text']) // 2]
                        shrunk = True
                    if len(b.get('numbers', [])) > 8:
                        b['numbers'] = b['numbers'][: len(b['numbers']) // 2]
                        shrunk = True
            # 2. Trim ref_* nested keys if still too big
            if not shrunk:
                ref_keys = [k for k in list(base_doc.keys()) if k.startswith('ref_')]
                if ref_keys:
                    base_doc.pop(ref_keys[-1])
                    shrunk = True
            if not shrunk:
                break
            cur_size = size(base_doc)
    COUNTER += 1
    _persist()
    # Return masked + size-limited copy; issue a fresh top-level pseudo id for this response
    return _shrink_doc_copy(_mask_doc_for_response(base_doc, fresh_top_level=True))


@app.get('/get/{entity_type}/{item_id}')
async def get_entity(entity_type: str, item_id: str):
    # Accept pseudo id and map to real if needed
    real_id = item_id
    if item_id not in STORES.get(entity_type, {}):
        real_id = _unmap_id(entity_type, item_id)
    doc = STORES.get(entity_type, {}).get(real_id)
    if not doc:
        return {'error': 'not found'}
    # If the requested pseudo maps to this real id, prefer echoing it back; else use canonical
    prefer = item_id if _unmap_id(entity_type, item_id) == real_id else None
    return _shrink_doc_copy(_mask_doc_for_response(doc, prefer_top_level_pseudo=prefer))


@app.get('/schema')
async def schema():
    return {'entity_types': ENTITY_TYPES}


@app.get('/aggregate/{count}')
async def aggregate(count: int = 50):
    if DISABLE_AGGREGATE:
        return {'items': [], 'total': 0, 'disabled': True}
    # Return a combined doc with nested references (may be large)
    result = []
    for et in ENTITY_TYPES:
        ids = list(STORES[et].keys())[-count:]
        for _id in ids:
            doc = STORES[et][_id]
            combined = {k: doc[k] for k in doc.keys() if k != 'blobs'}
            combined['extra'] = {}
            agg_rng = random.Random(CONFIG['seed']) if CONFIG['deterministic'] else random.Random()
            _inject_links(combined['extra'], rng=agg_rng, max_refs=12, depth=0, max_depth=6)
            result.append(_shrink_doc_copy(_mask_doc_for_response(combined)))
    return {'items': result, 'total': len(result)}


@app.get('/stats')
async def stats():
    return {et: len(STORES[et]) for et in ENTITY_TYPES}

# ---- Admin endpoints ----
class UpdateConfig(BaseModel):
    compact: Optional[bool] = None
    deterministic: Optional[bool] = None
    seed: Optional[int] = None
    deterministic_ts: Optional[bool] = None
    idempotent_creates: Optional[bool] = None
    replay_only: Optional[bool] = None


@app.post('/admin/reset')
async def admin_reset():
    global COUNTER
    for et in STORES:
        STORES[et].clear()
        INDEX[et] = {}
    LINK_MAP_FWD[et] = {}
    LINK_MAP_REV[et] = {}
    LINK_ALIASES[et] = {}
    COUNTER = 0
    # Remove persisted file to ensure clean state
    try:
        if STORE_PATH.exists():
            STORE_PATH.unlink()
    except Exception:
        pass
    return {'ok': True, 'message': 'stores cleared', 'counter': COUNTER}


@app.get('/admin/config')
async def admin_get_config():
    return {
        'compact': CONFIG['compact'],
        'deterministic': CONFIG['deterministic'],
        'seed': CONFIG['seed'],
        'deterministic_ts': CONFIG['deterministic_ts'],
    'idempotent_creates': CONFIG['idempotent_creates'],
    'replay_only': CONFIG['replay_only'],
        'env': {
            'RECORDING_COMPACT': COMPACT_MODE,
            'MAX_STORE_PER_ENTITY': MAX_STORE_PER_ENTITY,
            'RECORDING_MAX_RESPONSE_BYTES': MAX_RESPONSE_BYTES,
            'RECORDING_DISABLE_AGGREGATE': DISABLE_AGGREGATE,
            'RECORDING_DISABLE_GZIP': DISABLE_GZIP,
            'MAX_INFLIGHT': MAX_INFLIGHT,
            'RECORDING_STRIP_BLOBS': STRIP_BLOBS,
            'RECORDING_STRIP_REFS': STRIP_REFS,
            'REPLAY_ONLY': REPLAY_ONLY,
            'REPLAY_FILE': str(REPLAY_FILE_PATH),
        }
    }


@app.post('/admin/config')
async def admin_set_config(update: UpdateConfig):
    if update.compact is not None:
        CONFIG['compact'] = update.compact
    if update.deterministic is not None:
        CONFIG['deterministic'] = update.deterministic
    if update.seed is not None:
        CONFIG['seed'] = int(update.seed)
    if update.deterministic_ts is not None:
        CONFIG['deterministic_ts'] = update.deterministic_ts
    if update.idempotent_creates is not None:
        CONFIG['idempotent_creates'] = update.idempotent_creates
    if update.replay_only is not None:
        CONFIG['replay_only'] = update.replay_only
    return {'ok': True, 'config': CONFIG}


# Load persisted state at startup
_load()
