import asyncio
import json
import os
import time
import logging
from datetime import datetime
from aiohttp import web, ClientSession, WSMsgType
import aiohttp

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger(__name__)

# ── In-memory store ──
trades = {}       # trade_id -> trade dict
positions = {}    # market_id -> position dict
connected = False
last_update = 0

TOKEN = os.environ.get('LIGHTER_TOKEN', '')
BASE_WS = 'wss://mainnet.zklighter.elliot.ai/stream'
BASE_HTTP = 'https://mainnet.zklighter.elliot.ai'

def parse_account_index(token):
    try:
        parts = token.split(':')
        if len(parts) >= 2:
            return parts[1]
    except:
        pass
    return None

def calc_pnl(trade, account_index):
    """Calculate realized PnL for a trade fill from position data."""
    try:
        is_ask = str(trade.get('ask_account_id', '')) == str(account_index)
        side = 'short' if is_ask else 'long'
        price = float(trade.get('price', 0))
        size = float(trade.get('size', 0))
        market_id = trade.get('market_id', 0)
        
        # Use position entry data if available
        if is_ask:
            pos_size_before = float(trade.get('maker_position_size_before') or trade.get('taker_position_size_before') or 0)
            entry_quote_before = float(trade.get('maker_entry_quote_before') or trade.get('taker_entry_quote_before') or 0)
        else:
            pos_size_before = float(trade.get('taker_position_size_before') or trade.get('maker_position_size_before') or 0)
            entry_quote_before = float(trade.get('taker_entry_quote_before') or trade.get('maker_entry_quote_before') or 0)
        
        if pos_size_before != 0 and entry_quote_before != 0:
            avg_entry = abs(entry_quote_before / pos_size_before)
            if side == 'long':
                pnl = (price - avg_entry) * size
            else:
                pnl = (avg_entry - price) * size
            return round(pnl, 6)
    except Exception as e:
        log.debug(f"PnL calc error: {e}")
    return None

async def fetch_initial_trades(session, account_index, token):
    """Load last 500 trades via REST on startup."""
    global trades
    log.info(f"Loading initial trades for account {account_index}...")
    cursor = None
    loaded = 0
    for _ in range(5):  # max 5 batches = 500 trades
        url = f"{BASE_HTTP}/api/v1/trades?account_index={account_index}&sort_by=trade_id&sort_dir=desc&limit=100&market_id=255"
        if cursor:
            url += f"&cursor={cursor}"
        try:
            async with session.get(url, headers={'Authorization': token}) as r:
                if r.status != 200:
                    log.warning(f"Initial load HTTP {r.status}")
                    break
                data = await r.json()
                raw = data.get('trades') or data.get('fills') or data.get('data') or []
                if not raw:
                    break
                for t in raw:
                    tid = str(t.get('trade_id') or t.get('id', ''))
                    is_ask = str(t.get('ask_account_index', '')) == str(account_index)
                    side = 'short' if is_ask else 'long'
                    pnl = calc_pnl(t, account_index)
                    trades[tid] = {
                        'id': tid,
                        'symbol': t.get('market') or t.get('market_name') or f"market_{t.get('market_id','?')}",
                        'side': side,
                        'price': float(t.get('price', 0)),
                        'size': float(t.get('base_amount') or t.get('size') or 0),
                        'pnl': pnl,
                        'fee': float(t.get('fee', 0) or 0),
                        'type': t.get('type', 'trade'),
                        'ts': t.get('timestamp') or t.get('created_at') or int(time.time()*1000),
                        'source': 'api'
                    }
                loaded += len(raw)
                cursor = data.get('next_cursor') or data.get('cursor')
                log.info(f"Loaded batch: {loaded} trades total")
                if not cursor or len(raw) < 100:
                    break
                await asyncio.sleep(0.3)
        except Exception as e:
            log.error(f"Initial load error: {e}")
            break
    log.info(f"Initial load complete: {loaded} trades")

async def fetch_initial_positions(session, account_index, token):
    """Load current positions with realized PnL."""
    global positions
    try:
        url = f"{BASE_HTTP}/api/v1/account?by=index&value={account_index}"
        async with session.get(url, headers={'Authorization': token}) as r:
            if r.status == 200:
                data = await r.json()
                pos_data = data.get('positions') or {}
                for mid, pos in pos_data.items():
                    positions[str(mid)] = {
                        'market_id': mid,
                        'symbol': pos.get('symbol', f'market_{mid}'),
                        'side': 'long' if int(pos.get('sign', 1)) > 0 else 'short',
                        'size': float(pos.get('position', 0)),
                        'avg_entry': float(pos.get('avg_entry_price', 0)),
                        'unrealized_pnl': float(pos.get('unrealized_pnl', 0)),
                        'realized_pnl': float(pos.get('realized_pnl', 0)),
                        'liquidation_price': float(pos.get('liquidation_price', 0)),
                        'updated_at': int(time.time()*1000)
                    }
                log.info(f"Loaded {len(positions)} positions")
    except Exception as e:
        log.error(f"Positions load error: {e}")

async def ws_listener():
    """Connect to Lighter WebSocket and listen for real-time trades."""
    global trades, positions, connected, last_update
    account_index = parse_account_index(TOKEN)
    if not TOKEN or not account_index:
        log.error("No LIGHTER_TOKEN set. Set it as environment variable.")
        return

    async with ClientSession() as session:
        await fetch_initial_trades(session, account_index, TOKEN)
        await fetch_initial_positions(session, account_index, TOKEN)

        while True:
            try:
                log.info("Connecting to Lighter WebSocket...")
                async with session.ws_connect(BASE_WS, heartbeat=60) as ws:
                    connected = True
                    log.info("WebSocket connected")

                    # Subscribe to account trades and positions
                    await ws.send_json({
                        "type": "subscribe",
                        "channel": f"account_all_trades/{account_index}",
                        "auth": TOKEN
                    })
                    await ws.send_json({
                        "type": "subscribe", 
                        "channel": f"account_all_positions/{account_index}",
                        "auth": TOKEN
                    })
                    log.info(f"Subscribed to trades and positions for account {account_index}")

                    async for msg in ws:
                        if msg.type == WSMsgType.TEXT:
                            try:
                                data = json.loads(msg.data)
                                msg_type = data.get('type', '')
                                
                                # New trade
                                if 'trade' in msg_type.lower() or 'trades' in msg_type.lower():
                                    trade_data = data.get('trade') or data.get('trades') or data.get('data')
                                    if isinstance(trade_data, list):
                                        for t in trade_data:
                                            process_ws_trade(t, account_index)
                                    elif isinstance(trade_data, dict):
                                        process_ws_trade(trade_data, account_index)
                                
                                # Position update (has realized_pnl)
                                elif 'position' in msg_type.lower():
                                    pos_data = data.get('position') or data.get('positions') or data.get('data')
                                    if isinstance(pos_data, list):
                                        for p in pos_data:
                                            process_ws_position(p)
                                    elif isinstance(pos_data, dict):
                                        process_ws_position(pos_data)
                                
                                last_update = int(time.time()*1000)
                            except Exception as e:
                                log.debug(f"WS message parse error: {e}")
                        
                        elif msg.type in (WSMsgType.CLOSED, WSMsgType.ERROR):
                            log.warning(f"WS closed/error: {msg.type}")
                            break

            except Exception as e:
                log.error(f"WS error: {e}")
                connected = False
            
            log.info("WS disconnected, reconnecting in 5s...")
            connected = False
            await asyncio.sleep(5)

def process_ws_trade(t, account_index):
    global trades, last_update
    try:
        tid = str(t.get('trade_id') or t.get('id', ''))
        if not tid:
            return
        is_ask = str(t.get('ask_account_id', '')) == str(account_index)
        side = 'short' if is_ask else 'long'
        pnl = calc_pnl(t, account_index)
        trades[tid] = {
            'id': tid,
            'symbol': t.get('market') or t.get('symbol') or f"market_{t.get('market_id','?')}",
            'side': side,
            'price': float(t.get('price', 0)),
            'size': float(t.get('size', 0)),
            'pnl': pnl,
            'fee': float(t.get('taker_fee') or t.get('maker_fee') or t.get('fee') or 0),
            'type': t.get('type', 'trade'),
            'ts': t.get('timestamp') or int(time.time()*1000),
            'source': 'ws'
        }
        last_update = int(time.time()*1000)
        log.info(f"New trade: {tid} {side} {t.get('symbol','?')} PnL={pnl}")
    except Exception as e:
        log.debug(f"process_ws_trade error: {e}")

def process_ws_position(p):
    global positions, last_update
    try:
        mid = str(p.get('market_id', ''))
        if not mid:
            return
        existing = positions.get(mid, {})
        positions[mid] = {
            'market_id': mid,
            'symbol': p.get('symbol') or existing.get('symbol', f'market_{mid}'),
            'side': 'long' if int(p.get('sign', 1)) > 0 else 'short',
            'size': float(p.get('position', 0)),
            'avg_entry': float(p.get('avg_entry_price', 0)),
            'unrealized_pnl': float(p.get('unrealized_pnl', 0)),
            'realized_pnl': float(p.get('realized_pnl', 0)),
            'liquidation_price': float(p.get('liquidation_price', 0)),
            'updated_at': int(time.time()*1000)
        }
        last_update = int(time.time()*1000)
    except Exception as e:
        log.debug(f"process_ws_position error: {e}")

# ── HTTP API endpoints ──

async def cors_headers(response):
    response.headers['Access-Control-Allow-Origin'] = '*'
    response.headers['Access-Control-Allow-Headers'] = '*'
    return response

async def handle_options(request):
    return web.Response(headers={
        'Access-Control-Allow-Origin': '*',
        'Access-Control-Allow-Methods': 'GET, OPTIONS',
        'Access-Control-Allow-Headers': '*'
    })

async def handle_status(request):
    account_index = parse_account_index(TOKEN)
    resp = web.json_response({
        'status': 'ok',
        'connected': connected,
        'account_index': account_index,
        'trades_count': len(trades),
        'positions_count': len(positions),
        'last_update': last_update,
        'server_time': int(time.time()*1000)
    })
    resp.headers['Access-Control-Allow-Origin'] = '*'
    return resp

async def handle_trades(request):
    limit = int(request.rel_url.query.get('limit', 1000))
    offset = int(request.rel_url.query.get('offset', 0))
    symbol = request.rel_url.query.get('symbol', '').lower()
    
    all_trades = sorted(trades.values(), key=lambda t: int(t.get('ts', 0) or 0), reverse=True)
    
    if symbol:
        all_trades = [t for t in all_trades if symbol in (t.get('symbol') or '').lower()]
    
    total = len(all_trades)
    page = all_trades[offset:offset+limit]
    
    resp = web.json_response({
        'trades': page,
        'total': total,
        'offset': offset,
        'limit': limit,
        'last_update': last_update
    })
    resp.headers['Access-Control-Allow-Origin'] = '*'
    return resp

async def handle_positions(request):
    resp = web.json_response({
        'positions': list(positions.values()),
        'last_update': last_update
    })
    resp.headers['Access-Control-Allow-Origin'] = '*'
    return resp

async def handle_summary(request):
    pnls = [t['pnl'] for t in trades.values() if t.get('pnl') is not None]
    total_pnl = round(sum(pnls), 4) if pnls else 0
    wins = len([p for p in pnls if p > 0])
    losses = len([p for p in pnls if p < 0])
    win_rate = round(wins / len(pnls) * 100, 1) if pnls else 0
    
    # Today
    today_start = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    today_ts = int(today_start.timestamp() * 1000)
    today_trades = [t for t in trades.values() if int(t.get('ts', 0) or 0) >= today_ts]
    today_pnls = [t['pnl'] for t in today_trades if t.get('pnl') is not None]
    today_pnl = round(sum(today_pnls), 4) if today_pnls else 0
    
    # By symbol
    by_symbol = {}
    for t in trades.values():
        sym = t.get('symbol', '?')
        if sym not in by_symbol:
            by_symbol[sym] = {'symbol': sym, 'trades': 0, 'pnl': 0, 'wins': 0, 'losses': 0}
        by_symbol[sym]['trades'] += 1
        if t.get('pnl') is not None:
            by_symbol[sym]['pnl'] += t['pnl']
            if t['pnl'] > 0: by_symbol[sym]['wins'] += 1
            elif t['pnl'] < 0: by_symbol[sym]['losses'] += 1
    for sym in by_symbol:
        by_symbol[sym]['pnl'] = round(by_symbol[sym]['pnl'], 4)
    
    resp = web.json_response({
        'total_pnl': total_pnl,
        'today_pnl': today_pnl,
        'total_trades': len(trades),
        'today_trades': len(today_trades),
        'wins': wins,
        'losses': losses,
        'win_rate': win_rate,
        'by_symbol': list(by_symbol.values()),
        'positions': list(positions.values()),
        'connected': connected,
        'last_update': last_update
    })
    resp.headers['Access-Control-Allow-Origin'] = '*'
    return resp

async def start_background_tasks(app):
    app['ws_task'] = asyncio.ensure_future(ws_listener())

async def cleanup_background_tasks(app):
    app['ws_task'].cancel()
    try:
        await app['ws_task']
    except asyncio.CancelledError:
        pass

def create_app():
    app = web.Application()
    app.router.add_get('/status', handle_status)
    app.router.add_get('/trades', handle_trades)
    app.router.add_get('/positions', handle_positions)
    app.router.add_get('/summary', handle_summary)
    app.router.add_options('/{path_info:.*}', handle_options)
    app.on_startup.append(start_background_tasks)
    app.on_cleanup.append(cleanup_background_tasks)
    return app

if __name__ == '__main__':
    port = int(os.environ.get('PORT', 8080))
    log.info(f"Starting Lighter Tracker server on port {port}")
    web.run_app(create_app(), port=port)
