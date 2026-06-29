#!/usr/bin/env python3
"""
Capsule Tracker v3 — Robust Edition
Flow: Production → ASM (optional) → Sorting (optional) → Packing → Done
- MC1, MC2, MC3 data fully isolated by machine
- Packing entries persisted in DB (packing_entries table)
- Shift stored on bags
- Loss auto-calculated
- Bag stage transitions strictly guarded
- Summary per-machine aware
Requirements: pip install flask flask-cors
"""

from flask import Flask, jsonify, request, send_from_directory, Response
from flask_cors import CORS
import sqlite3, os, datetime, uuid, csv, io

app = Flask(__name__, static_folder='.')
CORS(app)
DB_FILE = 'capsule.db'

# ── DB helpers ────────────────────────────────────────────────────────────────
def get_db():
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn

def init_db():
    with get_db() as conn:
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS batches (
            batch_id                   TEXT PRIMARY KEY,
            color                      TEXT DEFAULT '',
            target_qty                 INTEGER DEFAULT 0,
            status                     TEXT DEFAULT 'open',
            machine                    TEXT DEFAULT '',
            created_at                 TEXT,
            dept_closed_production     INTEGER DEFAULT 0,
            dept_closed_asm            INTEGER DEFAULT 0,
            dept_closed_printing       INTEGER DEFAULT 0,
            dept_closed_sorting        INTEGER DEFAULT 0,
            dept_closed_packing        INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS bags (
            bag_id                     TEXT PRIMARY KEY,
            batch_id                   TEXT NOT NULL REFERENCES batches(batch_id),
            flag_id                    TEXT DEFAULT '',
            machine                    TEXT DEFAULT '',
            shift                      TEXT DEFAULT '',

            weight_production          REAL,

            asm_skipped                INTEGER DEFAULT 0,
            weight_before_asm          REAL,
            weight_after_asm           REAL,
            loss_asm                   REAL,

            printing_skipped           INTEGER DEFAULT 0,
            weight_before_printing     REAL,
            weight_after_printing      REAL,
            loss_printing              REAL,
            printed_matter             TEXT DEFAULT '',

            sorting_skipped            INTEGER DEFAULT 0,
            weight_before_sorting      REAL,
            weight_after_sorting       REAL,
            loss_sorting               REAL,

            weight_packing             REAL,
            boxes_packed               INTEGER,

            stage                      TEXT DEFAULT 'production',
            created_at                 TEXT,
            updated_at                 TEXT
        );

        -- Packing entries: one row per QC entry (multiple per bag possible)
        CREATE TABLE IF NOT EXISTS packing_entries (
            id                         TEXT PRIMARY KEY,
            batch_id                   TEXT,
            machine                    TEXT DEFAULT '',
            bag_id                     TEXT DEFAULT '',
            qc_number                  TEXT DEFAULT '',
            merged_bag_ids             TEXT DEFAULT '',
            capsule_size               TEXT DEFAULT '',
            average_weight             REAL,
            net_weight                 REAL,
            quantity_lakhs             REAL,
            packed_at                  TEXT
        );

        CREATE TABLE IF NOT EXISTS boxes (
            id         TEXT PRIMARY KEY,
            bag_id     TEXT,
            batch_id   TEXT,
            machine    TEXT DEFAULT '',
            boxes      INTEGER DEFAULT 0,
            total_kg   REAL DEFAULT 0,
            packed_at  TEXT
        );
        """)

    # Safe column migrations for existing DBs
    _add_col_if_missing = [
        ("batches", "dept_closed_production", "INTEGER DEFAULT 0"),
        ("batches", "dept_closed_asm",        "INTEGER DEFAULT 0"),
        ("batches", "dept_closed_printing",   "INTEGER DEFAULT 0"),
        ("batches", "dept_closed_sorting",    "INTEGER DEFAULT 0"),
        ("batches", "dept_closed_packing",    "INTEGER DEFAULT 0"),
        ("batches", "machine",                "TEXT DEFAULT ''"),
        ("batches", "loose_quantity_kg",       "REAL DEFAULT 0"),
        ("bags",    "machine",                "TEXT DEFAULT ''"),
        ("bags",    "shift",                  "TEXT DEFAULT ''"),
        ("bags",    "flag_id",                "TEXT DEFAULT ''"),
        ("bags",    "remaining_weight",       "REAL DEFAULT 0"),
        ("bags",    "printing_skipped",       "INTEGER DEFAULT 0"),
        ("bags",    "weight_before_printing", "REAL"),
        ("bags",    "weight_after_printing",  "REAL"),
        ("bags",    "loss_printing",          "REAL"),
        ("bags",    "printed_matter",         "TEXT DEFAULT ''"),
        ("boxes",   "machine",                "TEXT DEFAULT ''"),
        ("packing_entries", "bags_composition", "TEXT DEFAULT ''"),
        ("packing_entries", "tare_weight",      "REAL"),
        ("packing_entries", "gross_weight",     "REAL"),
        ("packing_entries", "box_weight",       "REAL"),
        ("packing_entries", "total_weight",     "REAL"),
        ("packing_entries", "loose_weight",     "REAL DEFAULT 0"),
        ("packing_entries", "loose_capsules",   "INTEGER DEFAULT 0"),
        ("packing_entries", "loose_status",     "TEXT DEFAULT 'exact'"),
        ("packing_entries", "box_completed",    "INTEGER DEFAULT 0"),
    ]
    with get_db() as conn:
        for table, col, typedef in _add_col_if_missing:
            try:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {typedef}")
            except Exception:
                pass

        # Create packing_entries if it came from old schema without it
        conn.execute("""
            CREATE TABLE IF NOT EXISTS packing_entries (
                id TEXT PRIMARY KEY, batch_id TEXT, machine TEXT DEFAULT '',
                bag_id TEXT DEFAULT '', qc_number TEXT DEFAULT '',
                merged_bag_ids TEXT DEFAULT '', capsule_size TEXT DEFAULT '',
                average_weight REAL, net_weight REAL, quantity_lakhs REAL,
                bags_composition TEXT DEFAULT '',
                tare_weight REAL, gross_weight REAL, box_weight REAL, total_weight REAL,
                loose_weight REAL DEFAULT 0, loose_capsules INTEGER DEFAULT 0,
                loose_status TEXT DEFAULT 'exact', box_completed INTEGER DEFAULT 0,
                packed_at TEXT
            )
        """)
        
        # Backfill remaining_weight from current weight data
        bags_to_backfill = conn.execute(
            "SELECT bag_id FROM bags WHERE remaining_weight IS NULL OR remaining_weight=0"
        ).fetchall()
        for bag_row in bags_to_backfill:
            weight_val = conn.execute(
                "SELECT COALESCE(weight_after_sorting, weight_after_printing, weight_after_asm, weight_production, 0) as w FROM bags WHERE bag_id=?",
                (bag_row['bag_id'],)
            ).fetchone()
            if weight_val:
                conn.execute(
                    "UPDATE bags SET remaining_weight=? WHERE bag_id=?",
                    (weight_val['w'], bag_row['bag_id'])
                )

        # Backfill machine on existing batches/bags from batch_id prefix
        rows = conn.execute(
            "SELECT batch_id FROM batches WHERE machine='' OR machine IS NULL"
        ).fetchall()
        for r in rows:
            mc = machine_from_batch_id(r['batch_id'])
            if mc:
                conn.execute(
                    "UPDATE batches SET machine=? WHERE batch_id=?",
                    (mc, r['batch_id'])
                )
        rows2 = conn.execute(
            "SELECT bag_id, batch_id FROM bags WHERE machine='' OR machine IS NULL"
        ).fetchall()
        for r in rows2:
            mc = machine_from_batch_id(r['batch_id'])
            if mc:
                conn.execute(
                    "UPDATE bags SET machine=? WHERE bag_id=?",
                    (mc, r['bag_id'])
                )

    print("  Database ready → capsule.db")

def now():
    return datetime.datetime.now().isoformat(timespec='seconds')

def row_to_dict(row):
    if row is None:
        return None
    d = dict(row)
    for f in ('asm_skipped', 'printing_skipped', 'sorting_skipped',
              'dept_closed_production', 'dept_closed_asm', 'dept_closed_printing',
              'dept_closed_sorting', 'dept_closed_packing', 'box_completed'):
        if f in d:
            d[f] = bool(d[f])
    return d

def machine_from_batch_id(batch_id):
    """UCM1xxx→MC1, UCM2xxx→MC2, UCM3xxx→MC3"""
    bid = (batch_id or '').strip().upper()
    if bid.startswith('UCM') and len(bid) > 3 and bid[3] in ('1', '2', '3'):
        return f'MC{bid[3]}'
    return ''

# ── Static pages ──────────────────────────────────────────────────────────────
@app.route('/')
def index(): return send_from_directory('.', 'admin.html')
@app.route('/production')
def production_page(): return send_from_directory('.', 'production.html')
@app.route('/sorting')
def sorting_page(): return send_from_directory('.', 'sorting.html')
@app.route('/asm')
def asm_page(): return send_from_directory('.', 'asm.html')
@app.route('/printing')
def printing_page(): return send_from_directory('.', 'printing.html')
@app.route('/packing')
def packing_page(): return send_from_directory('.', 'packing.html')
@app.route('/admin')
def admin_page(): return send_from_directory('.', 'admin.html')

# ── Batches ───────────────────────────────────────────────────────────────────
@app.route('/api/batches', methods=['GET'])
def get_batches():
    machine = request.args.get('machine', '').strip().upper()
    with get_db() as conn:
        if machine:
            rows = conn.execute(
                "SELECT * FROM batches WHERE machine=? ORDER BY created_at DESC",
                (machine,)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM batches ORDER BY created_at DESC"
            ).fetchall()
    return jsonify([row_to_dict(r) for r in rows])

@app.route('/api/batches', methods=['POST'])
def create_batch():
    body = request.json or {}
    batch_id = body.get('batch_id', '').strip().upper()
    if not batch_id:
        return jsonify({'error': 'batch_id required'}), 400

    machine = machine_from_batch_id(batch_id)
    if not machine:
        return jsonify({
            'error': 'Invalid batch ID. Must start with UCM1, UCM2, or UCM3 followed by digits.'
        }), 400

    client_machine = body.get('machine', '').strip().upper()
    if client_machine and client_machine != machine:
        return jsonify({
            'error': f'Batch ID {batch_id} belongs to {machine}, not {client_machine}.'
        }), 400

    try:
        with get_db() as conn:
            conn.execute(
                "INSERT INTO batches (batch_id,color,target_qty,status,machine,created_at) "
                "VALUES (?,?,?,?,?,?)",
                (batch_id, body.get('color', ''), body.get('target_qty', 0),
                 'open', machine, now())
            )
        return jsonify({
            'batch_id': batch_id, 'color': body.get('color', ''),
            'target_qty': body.get('target_qty', 0), 'status': 'open',
            'machine': machine, 'created_at': now()
        }), 201
    except sqlite3.IntegrityError:
        return jsonify({'error': 'Batch already exists'}), 409

DEPT_COLS = {
    'production': 'dept_closed_production',
    'asm':        'dept_closed_asm',
    'printing':   'dept_closed_printing',
    'sorting':    'dept_closed_sorting',
    'packing':    'dept_closed_packing',
}

@app.route('/api/batches/<batch_id>/dept-close', methods=['POST'])
def dept_close(batch_id):
    dept = (request.json or {}).get('dept', '')
    col = DEPT_COLS.get(dept)
    if not col:
        return jsonify({'error': 'Unknown dept'}), 400
    bid = batch_id.upper()
    with get_db() as conn:
        batch = conn.execute(
            "SELECT * FROM batches WHERE batch_id=?", (bid,)
        ).fetchone()
        if not batch:
            return jsonify({'error': 'Batch not found'}), 404
        if dict(batch)['status'] == 'sealed':
            return jsonify({'error': 'Batch is sealed'}), 409
        conn.execute(f"UPDATE batches SET {col}=1 WHERE batch_id=?", (bid,))
        updated = conn.execute(
            "SELECT * FROM batches WHERE batch_id=?", (bid,)
        ).fetchone()
        b = dict(updated)
        if all(b.get(c) for c in DEPT_COLS.values()):
            conn.execute(
                "UPDATE batches SET status='sealed' WHERE batch_id=?", (bid,)
            )
            updated = conn.execute(
                "SELECT * FROM batches WHERE batch_id=?", (bid,)
            ).fetchone()
    return jsonify(row_to_dict(updated))

@app.route('/api/batches/<batch_id>/dept-reopen', methods=['POST'])
def dept_reopen(batch_id):
    dept = (request.json or {}).get('dept', '')
    col = DEPT_COLS.get(dept)
    if not col:
        return jsonify({'error': 'Unknown dept'}), 400
    bid = batch_id.upper()
    with get_db() as conn:
        conn.execute(
            f"UPDATE batches SET {col}=0, status='open' WHERE batch_id=?", (bid,)
        )
        updated = conn.execute(
            "SELECT * FROM batches WHERE batch_id=?", (bid,)
        ).fetchone()
    return jsonify(row_to_dict(updated))

@app.route('/api/batches/<batch_id>/move-pending-to-loose', methods=['POST'])
def move_pending_to_loose(batch_id):
    """Bulk-close out packing: every bag still sitting in 'packing' stage (i.e. it has
    leftover remaining_weight that was never fully boxed) gets its leftover weight
    folded into the batch's persisted loose_quantity_kg pool, and the bag itself is
    marked 'done' so it disappears from the Bags Pending / dropdown list.

    Optional body: {"machine": "MC1"} to restrict the sweep to bags of one machine.
    """
    body = request.json or {}
    machine = (body.get('machine') or '').strip()
    bid = batch_id.upper()

    with get_db() as conn:
        batch = conn.execute(
            "SELECT * FROM batches WHERE batch_id=?", (bid,)
        ).fetchone()
        if not batch:
            return jsonify({'error': 'Batch not found'}), 404

        q = "SELECT bag_id, remaining_weight FROM bags WHERE batch_id=? AND stage='packing'"
        params = [bid]
        if machine:
            q += " AND machine=?"
            params.append(machine)
        pending = conn.execute(q, params).fetchall()

        if not pending:
            return jsonify({
                'moved_bags': 0,
                'moved_weight': 0,
                'loose_quantity_kg': round(float(batch['loose_quantity_kg'] or 0), 3),
                'bag_ids': [],
            })

        moved_weight = sum(float(r['remaining_weight'] or 0) for r in pending)
        bag_ids = [r['bag_id'] for r in pending]

        conn.execute(
            "UPDATE batches SET loose_quantity_kg = COALESCE(loose_quantity_kg,0) + ? WHERE batch_id=?",
            (moved_weight, bid)
        )
        conn.executemany(
            "UPDATE bags SET remaining_weight=0, stage='done', updated_at=? WHERE bag_id=?",
            [(now(), bag_id) for bag_id in bag_ids]
        )

        updated_batch = conn.execute(
            "SELECT * FROM batches WHERE batch_id=?", (bid,)
        ).fetchone()

    return jsonify({
        'moved_bags': len(bag_ids),
        'moved_weight': round(moved_weight, 3),
        'loose_quantity_kg': round(float(updated_batch['loose_quantity_kg'] or 0), 3),
        'bag_ids': bag_ids,
    })

@app.route('/api/batches/<batch_id>/admin-unseal', methods=['POST'])
def admin_unseal(batch_id):
    bid = batch_id.upper()
    with get_db() as conn:
        conn.execute(
            "UPDATE batches SET status='open' WHERE batch_id=?", (bid,)
        )
    return jsonify({'status': 'open'})

# ── Bags ──────────────────────────────────────────────────────────────────────
VALID_STAGE_TRANSITIONS = {
    'production': ['asm', 'printing', 'sorting', 'packing'],   # can skip ASM, printing, and/or sorting
    'asm':        ['printing', 'sorting', 'packing'],
    'printing':   ['sorting', 'packing'],
    'sorting':    ['packing'],
    'packing':    ['done'],
    'done':       [],
}

@app.route('/api/bags', methods=['GET'])
def get_bags():
    batch_id = request.args.get('batch_id', '').strip().upper()
    stage    = request.args.get('stage', '').strip()
    machine  = request.args.get('machine', '').strip()
    with get_db() as conn:
        base   = "SELECT * FROM bags WHERE 1=1"
        params = []
        if batch_id:
            base += " AND batch_id=?"; params.append(batch_id)
        if stage:
            base += " AND stage=?";    params.append(stage)
        if machine:
            base += " AND machine=?";  params.append(machine)
        base += " ORDER BY created_at DESC"
        rows = conn.execute(base, params).fetchall()
    return jsonify([row_to_dict(r) for r in rows])

@app.route('/api/bags', methods=['POST'])
def create_bag():
    body     = request.json or {}
    batch_id = body.get('batch_id', '').strip().upper()
    with get_db() as conn:
        batch = conn.execute(
            "SELECT * FROM batches WHERE batch_id=?", (batch_id,)
        ).fetchone()
        if not batch:
            return jsonify({'error': 'Batch not found'}), 404
        b = dict(batch)
        if b['status'] in ('closed', 'sealed'):
            return jsonify({'error': 'Batch is closed/sealed'}), 409
        if b.get('dept_closed_production'):
            return jsonify({'error': 'Production is marked complete for this batch'}), 409

        bag_id = body.get('bag_id', '').strip()
        if not bag_id:
            bag_id = f"{batch_id}-{str(uuid.uuid4())[:6].upper()}"

        machine = body.get('machine', '') or b.get('machine', '')

        try:
            conn.execute("""
                INSERT INTO bags
                  (bag_id, batch_id, flag_id, machine, shift, weight_production,
                   stage, created_at, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?)
            """, (
                bag_id, batch_id,
                body.get('flag_id', ''),
                machine,
                body.get('shift', ''),
                body.get('weight_production', None),
                'production', now(), now()
            ))
        except sqlite3.IntegrityError:
            return jsonify({'error': 'Bag ID already exists'}), 409

        bag = conn.execute(
            "SELECT * FROM bags WHERE bag_id=?", (bag_id,)
        ).fetchone()
    return jsonify(row_to_dict(bag)), 201

@app.route('/api/bags/<path:bag_id>', methods=['GET'])
def get_bag(bag_id):
    with get_db() as conn:
        bag = conn.execute(
            "SELECT * FROM bags WHERE bag_id=?", (bag_id,)
        ).fetchone()
    if not bag:
        return jsonify({'error': 'Bag not found'}), 404
    return jsonify(row_to_dict(bag))

@app.route('/api/bags/<path:bag_id>', methods=['PATCH'])
def update_bag(bag_id):
    body = request.json or {}
    allowed = [
        'flag_id', 'weight_production', 'stage', 'machine', 'shift',
        'asm_skipped', 'weight_before_asm', 'weight_after_asm',
        'printing_skipped', 'weight_before_printing', 'weight_after_printing',
        'printed_matter',
        'sorting_skipped', 'weight_before_sorting', 'weight_after_sorting',
        'weight_packing', 'boxes_packed',
    ]
    with get_db() as conn:
        row = conn.execute(
            "SELECT * FROM bags WHERE bag_id=?", (bag_id,)
        ).fetchone()
        if not row:
            return jsonify({'error': 'Bag not found'}), 404
        bag = dict(row)

        # Guard stage transitions
        new_stage = body.get('stage')
        if new_stage and new_stage != bag['stage']:
            allowed_next = VALID_STAGE_TRANSITIONS.get(bag['stage'], [])
            if new_stage not in allowed_next:
                return jsonify({
                    'error': f"Cannot move bag from '{bag['stage']}' to '{new_stage}'"
                }), 400

        for f in allowed:
            if f in body:
                bag[f] = body[f]

        # Auto-calculate losses
        try:
            if bag.get('weight_before_asm') and bag.get('weight_after_asm'):
                bag['loss_asm'] = round(
                    float(bag['weight_before_asm']) - float(bag['weight_after_asm']), 3
                )
        except (TypeError, ValueError):
            pass

        try:
            if bag.get('weight_before_printing') and bag.get('weight_after_printing'):
                bag['loss_printing'] = round(
                    float(bag['weight_before_printing']) - float(bag['weight_after_printing']), 3
                )
        except (TypeError, ValueError):
            pass

        try:
            if bag.get('weight_before_sorting') and bag.get('weight_after_sorting'):
                bag['loss_sorting'] = round(
                    float(bag['weight_before_sorting']) - float(bag['weight_after_sorting']), 3
                )
        except (TypeError, ValueError):
            pass

        # Auto-set skip flags when a bag jumps ahead of intermediate stages
        prev_stage = bag.get('stage') if not new_stage else row['stage']
        if new_stage and new_stage != row['stage']:
            order = ['production', 'asm', 'printing', 'sorting', 'packing', 'done']
            try:
                from_idx = order.index(row['stage'])
                to_idx = order.index(new_stage)
            except ValueError:
                from_idx = to_idx = 0
            skipped = set(order[from_idx:to_idx])
            if 'asm' in skipped:
                bag['asm_skipped'] = True
            if 'printing' in skipped:
                bag['printing_skipped'] = True
            if 'sorting' in skipped:
                bag['sorting_skipped'] = True
        if body.get('asm_skipped') is not None:
            bag['asm_skipped'] = body['asm_skipped']
        if body.get('printing_skipped') is not None:
            bag['printing_skipped'] = body['printing_skipped']
        if body.get('sorting_skipped') is not None:
            bag['sorting_skipped'] = body['sorting_skipped']

        bag['updated_at'] = now()

        conn.execute("""
            UPDATE bags SET
              flag_id=:flag_id, weight_production=:weight_production,
              machine=:machine, shift=:shift,
              asm_skipped=:asm_skipped, weight_before_asm=:weight_before_asm,
              weight_after_asm=:weight_after_asm, loss_asm=:loss_asm,
              printing_skipped=:printing_skipped,
              weight_before_printing=:weight_before_printing,
              weight_after_printing=:weight_after_printing, loss_printing=:loss_printing,
              printed_matter=:printed_matter,
              sorting_skipped=:sorting_skipped,
              weight_before_sorting=:weight_before_sorting,
              weight_after_sorting=:weight_after_sorting, loss_sorting=:loss_sorting,
              weight_packing=:weight_packing, boxes_packed=:boxes_packed,
              stage=:stage, updated_at=:updated_at
            WHERE bag_id=:bag_id
        """, bag)

        updated = conn.execute(
            "SELECT * FROM bags WHERE bag_id=?", (bag_id,)
        ).fetchone()
    return jsonify(row_to_dict(updated))

# ── Packing Entries (QC Log) ──────────────────────────────────────────────────
@app.route('/api/packing-entries', methods=['GET'])
def get_packing_entries():
    batch_id = request.args.get('batch_id', '').strip().upper()
    machine  = request.args.get('machine', '').strip()
    with get_db() as conn:
        base   = "SELECT * FROM packing_entries WHERE 1=1"
        params = []
        if batch_id:
            base += " AND batch_id=?"; params.append(batch_id)
        if machine:
            base += " AND machine=?";  params.append(machine)
        base += " ORDER BY packed_at DESC"
        rows = conn.execute(base, params).fetchall()
    return jsonify([row_to_dict(r) for r in rows])

def parse_bags_composition(composition_str):
    parts = []
    for segment in (composition_str or '').split(';'):
        segment = segment.strip()
        if not segment:
            continue
        if ':' not in segment:
            return None
        bag_id, weight_part = segment.split(':', 1)
        try:
            weight_taken = float(weight_part.replace('kg', '').strip())
        except ValueError:
            return None
        parts.append({'bag_id': bag_id.strip(), 'weight_taken': weight_taken})
    return parts


def format_bags_composition(parts):
    return '; '.join([f"{p['bag_id']}: {p['weight_taken']:.2f} kg" for p in parts])


@app.route('/api/packing-entries', methods=['POST'])
def create_packing_entry():
    body     = request.json or {}
    batch_id = (body.get('batch_id') or '').strip().upper()
    machine  = (body.get('machine') or '').strip()

    if not batch_id:
        return jsonify({'error': 'batch_id required'}), 400

    qc_number = (body.get('qc_number') or '').strip()
    if not qc_number:
        return jsonify({'error': 'qc_number required'}), 400

    def to_float(v):
        try:
            return float(v) if v is not None and v != '' else None
        except (TypeError, ValueError):
            return None

    tare_weight  = to_float(body.get('tare_weight'))
    gross_weight = to_float(body.get('gross_weight'))
    box_weight   = to_float(body.get('box_weight'))

    if tare_weight is None:
        return jsonify({'error': 'tare_weight required'}), 400
    if gross_weight is None:
        return jsonify({'error': 'gross_weight required'}), 400
    if box_weight is None:
        return jsonify({'error': 'box_weight required'}), 400

    # Required Gross Weight = Tare Weight + Box Weight (server recomputes for integrity,
    # rather than trusting whatever the client sent).
    total_weight = tare_weight + box_weight

    # Loose quantity: Actual (Gross) vs Required (Total) — stored as a non-negative
    # magnitude plus a direction label, recomputed server-side for integrity.
    diff = gross_weight - total_weight
    loose_weight = abs(diff)
    loose_capsules = round((loose_weight / tare_weight) * 100) if tare_weight > 0 else 0
    loose_status = 'exact' if loose_weight < 0.001 else ('surplus' if diff > 0 else 'shortage')

    box_completed = bool(body.get('box_completed'))

    # bag_id is optional — the operator may simply log a box without tying it to a
    # specific bag selected from sorting/another department.
    bag_id = (body.get('bag_id') or '').strip()

    # Legacy support: if a caller still sends the old bags_composition array, honor it
    # to deduct remaining_weight from those bags — but it is no longer required.
    bags_composition = body.get('bags_composition') or []
    merged_bag_ids = ''
    composition_str = ''

    rid = str(uuid.uuid4())[:10]
    try:
        with get_db() as conn:
            if bags_composition:
                all_fully_consumed = True
                composition_parts = []
                for bag_comp in bags_composition:
                    bc_bag_id = (bag_comp.get('bag_id') or '').strip()
                    weight_taken = float(bag_comp.get('weight_taken') or 0)

                    if not bc_bag_id:
                        return jsonify({'error': 'bag_id missing in composition'}), 400
                    if weight_taken <= 0:
                        return jsonify({'error': f'weight_taken must be > 0 for {bc_bag_id}'}), 400

                    bag = conn.execute(
                        "SELECT bag_id, remaining_weight, stage FROM bags WHERE bag_id=?",
                        (bc_bag_id,)
                    ).fetchone()

                    if not bag:
                        return jsonify({'error': f'bag {bc_bag_id} not found'}), 404

                    remaining = float(bag['remaining_weight'] or 0)
                    if weight_taken > remaining:
                        return jsonify({
                            'error': f'Cannot take {weight_taken} kg from {bc_bag_id}: only {remaining} kg available'
                        }), 400

                    new_remaining = max(0, remaining - weight_taken)
                    new_stage = 'done' if new_remaining <= 0.001 else 'packing'

                    conn.execute(
                        "UPDATE bags SET remaining_weight=?, stage=?, updated_at=? WHERE bag_id=?",
                        (new_remaining, new_stage, now(), bc_bag_id)
                    )

                    composition_parts.append({'bag_id': bc_bag_id, 'weight_taken': weight_taken})
                    if new_remaining > 0.001:
                        all_fully_consumed = False

                composition_str = format_bags_composition(composition_parts)
                if all_fully_consumed and len(composition_parts) > 1:
                    merged_bag_ids = ' + '.join([p['bag_id'] for p in composition_parts])
                if not bag_id and composition_parts:
                    bag_id = composition_parts[0]['bag_id']
            elif bag_id:
                # Single bag selected (the simplified flow) — just verify it exists.
                # We don't force a remaining_weight deduction here since the simplified
                # form doesn't track a per-box weight-taken amount against the bag.
                bag = conn.execute(
                    "SELECT bag_id FROM bags WHERE bag_id=?", (bag_id,)
                ).fetchone()
                if not bag:
                    return jsonify({'error': f'bag {bag_id} not found'}), 404

            conn.execute("""
                INSERT INTO packing_entries
                  (id, batch_id, machine, bag_id, qc_number, merged_bag_ids,
                   capsule_size, average_weight, net_weight, quantity_lakhs,
                   bags_composition, tare_weight, gross_weight, box_weight,
                   total_weight, loose_weight, loose_capsules, loose_status,
                   box_completed, packed_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                rid, batch_id, machine,
                bag_id,
                qc_number,
                merged_bag_ids,
                body.get('capsule_size', ''),
                body.get('average_weight'),
                body.get('net_weight'),
                body.get('quantity_lakhs'),
                composition_str,
                tare_weight, gross_weight, box_weight,
                total_weight, loose_weight, loose_capsules, loose_status,
                int(box_completed),
                now()
            ))

            row = conn.execute(
                "SELECT * FROM packing_entries WHERE id=?", (rid,)
            ).fetchone()
        return jsonify(row_to_dict(row)), 201
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/packing-entries/<entry_id>', methods=['GET'])
def get_packing_entry(entry_id):
    with get_db() as conn:
        row = conn.execute(
            "SELECT * FROM packing_entries WHERE id=?", (entry_id,)
        ).fetchone()
    if not row:
        return jsonify({'error': 'Packing entry not found'}), 404
    return jsonify(row_to_dict(row))


@app.route('/api/packing-entries/<entry_id>', methods=['PATCH'])
def update_packing_entry(entry_id):
    body = request.json or {}

    def to_float(v, default=None):
        try:
            return float(v) if v is not None and v != '' else default
        except (TypeError, ValueError):
            return default

    with get_db() as conn:
        existing = conn.execute(
            "SELECT * FROM packing_entries WHERE id=?", (entry_id,)
        ).fetchone()
        if not existing:
            return jsonify({'error': 'Packing entry not found'}), 404

        bags_composition = body.get('bags_composition')
        merged_bag_ids = existing['merged_bag_ids'] or ''
        composition_str = existing['bags_composition'] or ''
        bag_id = (body.get('bag_id') if 'bag_id' in body else existing['bag_id']) or ''

        # Legacy path: only touch bag remaining_weight bookkeeping if the caller
        # explicitly sends a bags_composition array. The simplified flow won't.
        if bags_composition is not None:
            old_parts = parse_bags_composition(existing['bags_composition'] or '') or []

            if not isinstance(bags_composition, list) or not bags_composition:
                return jsonify({'error': 'bags_composition must be a non-empty array when provided'}), 400

            bag_updates = {}
            for part in old_parts:
                old_bag_id = (part.get('bag_id') or '').strip()
                weight_taken = float(part.get('weight_taken') or 0)
                if not old_bag_id:
                    continue
                bag = conn.execute(
                    "SELECT bag_id, remaining_weight FROM bags WHERE bag_id=?",
                    (old_bag_id,)
                ).fetchone()
                if not bag:
                    return jsonify({'error': f'Bag {old_bag_id} from old entry not found'}), 404
                bag_updates[old_bag_id] = {
                    'available': float(bag['remaining_weight'] or 0) + weight_taken,
                    'new_weight': 0,
                }

            new_parts = []
            all_fully_consumed = True
            for bag_comp in bags_composition:
                bc_bag_id = (bag_comp.get('bag_id') or '').strip()
                weight_taken = float(bag_comp.get('weight_taken') or 0)
                if not bc_bag_id:
                    return jsonify({'error': 'bag_id missing in composition'}), 400
                if weight_taken <= 0:
                    return jsonify({'error': f'weight_taken must be > 0 for {bc_bag_id}'}), 400

                if bc_bag_id not in bag_updates:
                    bag = conn.execute(
                        "SELECT bag_id, remaining_weight FROM bags WHERE bag_id=?",
                        (bc_bag_id,)
                    ).fetchone()
                    if not bag:
                        return jsonify({'error': f'Bag {bc_bag_id} not found'}), 404
                    bag_updates[bc_bag_id] = {
                        'available': float(bag['remaining_weight'] or 0),
                        'new_weight': 0,
                    }

                available = bag_updates[bc_bag_id]['available']
                if weight_taken > available:
                    return jsonify({
                        'error': f'Cannot take {weight_taken} kg from {bc_bag_id}: only {available:.2f} kg available'
                    }), 400

                bag_updates[bc_bag_id]['new_weight'] = weight_taken
                new_parts.append({'bag_id': bc_bag_id, 'weight_taken': weight_taken})

            for upd_bag_id, update in bag_updates.items():
                new_weight = update.get('new_weight', 0)
                available = update['available']
                remaining = max(0, available - new_weight)
                stage = 'done' if remaining <= 0.001 else 'packing'
                conn.execute(
                    "UPDATE bags SET remaining_weight=?, stage=?, updated_at=? WHERE bag_id=?",
                    (remaining, stage, now(), upd_bag_id)
                )
                if remaining > 0.001:
                    all_fully_consumed = False

            merged_bag_ids = ''
            if all_fully_consumed and len(new_parts) > 1:
                merged_bag_ids = ' + '.join([p['bag_id'] for p in new_parts])

            composition_str = format_bags_composition(new_parts)
            if new_parts:
                bag_id = new_parts[0]['bag_id']

        batch_id = (body.get('batch_id') or existing['batch_id'] or '').strip().upper()
        machine = (body.get('machine') or existing['machine'] or '').strip()

        tare_weight  = to_float(body.get('tare_weight'),  existing['tare_weight'])
        gross_weight = to_float(body.get('gross_weight'), existing['gross_weight'])
        box_weight   = to_float(body.get('box_weight'),   existing['box_weight'])

        # Recompute Required Gross Weight + Loose Quantity server-side whenever
        # we have enough data, so they always stay consistent with the inputs.
        if tare_weight is not None and box_weight is not None:
            total_weight = tare_weight + box_weight
        else:
            total_weight = existing['total_weight']

        if tare_weight is not None and gross_weight is not None and total_weight is not None:
            diff = gross_weight - total_weight
            loose_weight = abs(diff)
            loose_capsules = round((loose_weight / tare_weight) * 100) if tare_weight > 0 else 0
            loose_status = 'exact' if loose_weight < 0.001 else ('surplus' if diff > 0 else 'shortage')
        else:
            loose_weight = existing['loose_weight']
            loose_capsules = existing['loose_capsules']
            loose_status = existing['loose_status']

        box_completed = body.get('box_completed', bool(existing['box_completed']))

        conn.execute("""
            UPDATE packing_entries SET
              batch_id=?, machine=?, bag_id=?, qc_number=?, merged_bag_ids=?,
              capsule_size=?, average_weight=?, net_weight=?, quantity_lakhs=?,
              bags_composition=?, tare_weight=?, gross_weight=?, box_weight=?,
              total_weight=?, loose_weight=?, loose_capsules=?, loose_status=?,
              box_completed=?
            WHERE id=?
        """, (
            batch_id,
            machine,
            bag_id,
            body.get('qc_number', existing['qc_number']),
            merged_bag_ids,
            body.get('capsule_size', existing['capsule_size']),
            body.get('average_weight', existing['average_weight']),
            body.get('net_weight', existing['net_weight']),
            body.get('quantity_lakhs', existing['quantity_lakhs']),
            composition_str,
            tare_weight, gross_weight, box_weight,
            total_weight, loose_weight, loose_capsules, loose_status,
            int(bool(box_completed)),
            entry_id
        ))

        updated = conn.execute(
            "SELECT * FROM packing_entries WHERE id=?", (entry_id,)
        ).fetchone()
    return jsonify(row_to_dict(updated))


@app.route('/api/packing-entries/<entry_id>', methods=['DELETE'])
def delete_packing_entry(entry_id):
    with get_db() as conn:
        conn.execute("DELETE FROM packing_entries WHERE id=?", (entry_id,))
    return jsonify({'deleted': entry_id})

# ── Boxes (legacy / simple box log) ──────────────────────────────────────────
@app.route('/api/boxes', methods=['GET'])
def get_boxes():
    batch_id = request.args.get('batch_id', '').strip().upper()
    with get_db() as conn:
        if batch_id:
            rows = conn.execute(
                "SELECT * FROM boxes WHERE batch_id=? ORDER BY packed_at DESC",
                (batch_id,)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM boxes ORDER BY packed_at DESC"
            ).fetchall()
    return jsonify([row_to_dict(r) for r in rows])

# ── Summary ───────────────────────────────────────────────────────────────────
@app.route('/api/summary', methods=['GET'])
def get_summary():
    machine = request.args.get('machine', '').strip().upper()
    with get_db() as conn:
        if machine:
            batches = conn.execute(
                "SELECT * FROM batches WHERE machine=? ORDER BY created_at DESC",
                (machine,)
            ).fetchall()
        else:
            batches = conn.execute(
                "SELECT * FROM batches ORDER BY created_at DESC"
            ).fetchall()

        summary = []
        for b in batches:
            b = dict(b)
            bid = b['batch_id']
            stats = conn.execute("""
                SELECT
                  COUNT(*)                                              AS total_bags,
                  SUM(CASE WHEN stage='done'       THEN 1 ELSE 0 END) AS bags_done,
                  SUM(CASE WHEN stage='packing'    THEN 1 ELSE 0 END) AS bags_in_packing,
                  SUM(CASE WHEN stage='asm'        THEN 1 ELSE 0 END) AS bags_in_asm,
                  SUM(CASE WHEN stage='printing'   THEN 1 ELSE 0 END) AS bags_in_printing,
                  SUM(CASE WHEN stage='sorting'    THEN 1 ELSE 0 END) AS bags_in_sorting,
                  SUM(CASE WHEN stage='production' THEN 1 ELSE 0 END) AS bags_in_production,
                  COALESCE(SUM(loss_asm),     0)                       AS total_loss_asm_kg,
                  COALESCE(SUM(loss_printing), 0)                      AS total_loss_printing_kg,
                  COALESCE(SUM(loss_sorting), 0)                       AS total_loss_sorting_kg
                FROM bags WHERE batch_id=?
            """, (bid,)).fetchone()

            # Count packing entries (QC entries)
            pe = conn.execute(
                "SELECT COUNT(*) AS cnt, COALESCE(SUM(net_weight),0) AS total_kg "
                "FROM packing_entries WHERE batch_id=?",
                (bid,)
            ).fetchone()

            tl = (stats['total_loss_asm_kg'] or 0) + (stats['total_loss_printing_kg'] or 0) + (stats['total_loss_sorting_kg'] or 0)
            summary.append({
                'batch_id':   bid,
                'color':      b['color'],
                'machine':    b['machine'],
                'target_qty': b['target_qty'],
                'status':     b['status'],
                'created_at': b['created_at'],
                'dept_closed_production': bool(b['dept_closed_production']),
                'dept_closed_asm':        bool(b['dept_closed_asm']),
                'dept_closed_printing':   bool(b['dept_closed_printing']),
                'dept_closed_sorting':    bool(b['dept_closed_sorting']),
                'dept_closed_packing':    bool(b['dept_closed_packing']),
                'total_bags':             stats['total_bags']         or 0,
                'bags_done':              stats['bags_done']          or 0,
                'bags_in_packing':        stats['bags_in_packing']    or 0,
                'bags_in_asm':            stats['bags_in_asm']        or 0,
                'bags_in_printing':       stats['bags_in_printing']   or 0,
                'bags_in_sorting':        stats['bags_in_sorting']    or 0,
                'bags_in_production':     stats['bags_in_production'] or 0,
                'total_loss_asm_kg':      round(stats['total_loss_asm_kg']     or 0, 3),
                'total_loss_printing_kg': round(stats['total_loss_printing_kg'] or 0, 3),
                'total_loss_sorting_kg':  round(stats['total_loss_sorting_kg'] or 0, 3),
                'total_loss_kg':          round(tl, 3),
                'packing_entries_count':  pe['cnt']      or 0,
                'total_packed_kg':        round(pe['total_kg'] or 0, 2),
            })
    return jsonify(summary)

# ── CSV Export ────────────────────────────────────────────────────────────────
@app.route('/api/export/csv', methods=['GET'])
def export_csv():
    batch_id = request.args.get('batch_id', '').strip().upper()
    machine  = request.args.get('machine', '').strip()
    with get_db() as conn:
        base   = "SELECT * FROM bags WHERE 1=1"
        params = []
        if batch_id:
            base += " AND batch_id=?"; params.append(batch_id)
        if machine:
            base += " AND machine=?";  params.append(machine)
        base += " ORDER BY batch_id, created_at"
        rows = conn.execute(base, params).fetchall()

    output = io.StringIO()
    fields = [
        'bag_id', 'batch_id', 'machine', 'flag_id', 'shift', 'stage',
        'weight_production',
        'asm_skipped', 'weight_before_asm', 'weight_after_asm', 'loss_asm',
        'printing_skipped', 'weight_before_printing', 'weight_after_printing',
        'loss_printing', 'printed_matter',
        'sorting_skipped', 'weight_before_sorting', 'weight_after_sorting', 'loss_sorting',
        'weight_packing', 'boxes_packed',
        'created_at', 'updated_at',
    ]
    writer = csv.DictWriter(output, fieldnames=fields, extrasaction='ignore')
    writer.writeheader()
    for row in rows:
        d = dict(row)
        d['asm_skipped']     = 'Yes' if d.get('asm_skipped')     else 'No'
        d['printing_skipped'] = 'Yes' if d.get('printing_skipped') else 'No'
        d['sorting_skipped'] = 'Yes' if d.get('sorting_skipped') else 'No'
        writer.writerow({k: d.get(k, '') for k in fields})

    suffix = batch_id or machine or 'all'
    return Response(
        output.getvalue(), mimetype='text/csv',
        headers={'Content-Disposition': f'attachment; filename=capsule_export_{suffix}.csv'}
    )

@app.route('/api/export/packing-csv', methods=['GET'])
def export_packing_csv():
    batch_id = request.args.get('batch_id', '').strip().upper()
    machine  = request.args.get('machine', '').strip()
    with get_db() as conn:
        base   = "SELECT * FROM packing_entries WHERE 1=1"
        params = []
        if batch_id:
            base += " AND batch_id=?"; params.append(batch_id)
        if machine:
            base += " AND machine=?";  params.append(machine)
        base += " ORDER BY packed_at"
        rows = conn.execute(base, params).fetchall()

    output = io.StringIO()
    fields = ['id', 'batch_id', 'machine', 'bag_id', 'qc_number',
              'tare_weight', 'gross_weight', 'box_weight', 'total_weight',
              'loose_weight', 'loose_capsules', 'loose_status', 'box_completed',
              'merged_bag_ids', 'capsule_size', 'average_weight',
              'net_weight', 'quantity_lakhs', 'packed_at']
    writer = csv.DictWriter(output, fieldnames=fields, extrasaction='ignore')
    writer.writeheader()
    for row in rows:
        writer.writerow({k: dict(row).get(k, '') for k in fields})

    suffix = batch_id or machine or 'all'
    return Response(
        output.getvalue(), mimetype='text/csv',
        headers={'Content-Disposition': f'attachment; filename=packing_export_{suffix}.csv'}
    )

# ── Run ───────────────────────────────────────────────────────────────────────
if __name__ == '__main__':
    import socket
    init_db()
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        local_ip = s.getsockname()[0]
        s.close()
    except Exception:
        local_ip = '127.0.0.1'

    print()
    print("=" * 60)
    print("  Capsule Tracker v3  |  Robust Edition")
    print("=" * 60)
    print(f"  Local   → http://127.0.0.1:5000/admin")
    print(f"  Network → http://{local_ip}:5000/admin")
    print()
    print(f"  Production  : http://{local_ip}:5000/production")
    print(f"  ASM         : http://{local_ip}:5000/asm")
    print(f"  Printing    : http://{local_ip}:5000/printing")
    print(f"  Sorting     : http://{local_ip}:5000/sorting")
    print(f"  Packing     : http://{local_ip}:5000/packing")
    print(f"  Admin       : http://{local_ip}:5000/admin")
    print("=" * 60)
    print()
    app.run(host='0.0.0.0', port=5000, debug=False)