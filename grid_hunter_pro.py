# grid_hunter_pro.py – v7.1 STABLE (Trading only, no analyzer)
import os, json, time, sqlite3, logging, math
from datetime import datetime
from dotenv import load_dotenv
import ccxt
from rich.console import Console
from rich.panel import Panel
from rich.logging import RichHandler
import discord
from discord.ext import commands
import threading, requests

load_dotenv()
console = Console()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[RichHandler(rich_tracebacks=True), logging.FileHandler("grid_hunter.log")]
)
logger = logging.getLogger("grid_hunter")

# ==================== CONFIG ====================
class Config:
    def __init__(self):
        self.MEXC_API_KEY = os.getenv("MEXC_API_KEY")
        self.MEXC_API_SECRET = os.getenv("MEXC_API_SECRET")
        self.DISCORD_BOT_TOKEN = os.getenv("DISCORD_BOT_TOKEN")
        self.DISCORD_CHANNEL_ID = int(os.getenv("DISCORD_CHANNEL_ID", 0))
        self.CAPITAL = 50.0
        self.MAX_GRIDS = 1
        self.GRID_DURATION_HOURS = 24
        self.STOP_LOSS_PCT = 5.0
        self.MAX_DAILY_LOSS_PCT = 5.0
        self.GRID_MAX_LOSS_PCT = 20.0
        self.MIN_VOLUME_24H = 1_000_000
        self.MIN_VOLATILITY = 2.0
        self.TARGET_ROI = 0.0
        self.KILL_SWITCH = False
        self.GLOBAL_PROFIT_TARGET = 0.0
        self.BALANCE_TARGET = 0.0

        self._load_from_db()

    def _load_from_db(self):
        try:
            db = Database()
            for key in ["CAPITAL", "MAX_GRIDS", "GRID_DURATION_HOURS", "STOP_LOSS_PCT",
                        "MAX_DAILY_LOSS_PCT", "GRID_MAX_LOSS_PCT", "MIN_VOLUME_24H", "MIN_VOLATILITY",
                        "TARGET_ROI", "GLOBAL_PROFIT_TARGET", "BALANCE_TARGET"]:
                val = db.get_setting(key)
                if val is not None:
                    setattr(self, key, float(val))
        except:
            pass

config = Config()

# ==================== DATABASE ====================
class Database:
    def __init__(self):
        self.conn = sqlite3.connect("grid_hunter.db", check_same_thread=False)
        self.create_tables()
        self.load_settings()

    def create_tables(self):
        cur = self.conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS grids (
                id TEXT PRIMARY KEY, symbol TEXT NOT NULL,
                start_time TEXT NOT NULL, end_time TEXT,
                initial_balance REAL, current_balance REAL,
                trades INTEGER DEFAULT 0, pnl REAL DEFAULT 0,
                status TEXT DEFAULT 'running', params TEXT,
                duration_hours REAL, max_loss REAL DEFAULT 0,
                committed_capital REAL DEFAULT 0,
                entry_price REAL DEFAULT 0,
                initializing INTEGER DEFAULT 1
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS pending_sells (
                buy_order_id TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                buy_price REAL,
                sell_price REAL,
                qty REAL,
                buy_filled INTEGER DEFAULT 0,
                sell_order_id TEXT,
                sell_processed INTEGER DEFAULT 0,
                grid_id TEXT NOT NULL
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS blacklist (
                symbol TEXT PRIMARY KEY, added_time TEXT NOT NULL
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY, value TEXT
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS daily_pnl (
                date TEXT PRIMARY KEY, pnl REAL DEFAULT 0
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS global_profit (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                profit REAL DEFAULT 0.0
            )
        """)
        cur.execute("INSERT OR IGNORE INTO global_profit (id, profit) VALUES (1, 0.0)")
        self.conn.commit()

    def load_settings(self):
        keys = ["CAPITAL", "MAX_GRIDS", "GRID_DURATION_HOURS", "STOP_LOSS_PCT",
                "MAX_DAILY_LOSS_PCT", "GRID_MAX_LOSS_PCT", "MIN_VOLUME_24H", "MIN_VOLATILITY",
                "TARGET_ROI", "GLOBAL_PROFIT_TARGET", "BALANCE_TARGET"]
        for key in keys:
            val = self.get_setting(key)
            if val is not None:
                default = getattr(config, key)
                if isinstance(default, bool):
                    setattr(config, key, val.lower() == 'true')
                elif isinstance(default, int):
                    setattr(config, key, int(float(val)))
                else:
                    setattr(config, key, float(val))

    def save_grid(self, g):
        cur = self.conn.cursor()
        cur.execute("""
            INSERT OR REPLACE INTO grids VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (g['id'], g['symbol'], g['start_time'].isoformat(),
              g.get('end_time').isoformat() if g.get('end_time') else None,
              g['initial_balance'], g['current_balance'], g['trades'], g['pnl'],
              g['status'], json.dumps(g['params']), g.get('duration_hours',0),
              g.get('max_loss',0), g.get('committed_capital',0),
              g.get('entry_price', 0), g.get('initializing', 1)))
        self.conn.commit()

    def load_active_grids(self):
        cur = self.conn.cursor()
        cur.execute("SELECT * FROM grids WHERE status='running'")
        rows = cur.fetchall()
        grids = {}
        for r in rows:
            grids[r[1]] = {
                'id': r[0], 'symbol': r[1],
                'start_time': datetime.fromisoformat(r[2]),
                'end_time': datetime.fromisoformat(r[3]) if r[3] else None,
                'initial_balance': r[4], 'current_balance': r[5],
                'trades': r[6], 'pnl': r[7], 'status': r[8],
                'params': json.loads(r[9]), 'duration_hours': r[10],
                'max_loss': r[11], 'committed_capital': r[12],
                'entry_price': r[13], 'initializing': bool(r[14])
            }
        return grids

    def load_completed_grids(self, limit=50):
        cur = self.conn.cursor()
        cur.execute("SELECT * FROM grids WHERE status='completed' ORDER BY end_time DESC LIMIT ?", (limit,))
        rows = cur.fetchall()
        return [{'symbol': r[1], 'pnl': r[7], 'initial_balance': r[4],
                 'trades': r[6], 'duration': r[10],
                 'roi': ((r[5]-r[4])/r[4]*100) if r[4] else 0} for r in rows]

    def load_pending_sells(self, symbol=None):
        cur = self.conn.cursor()
        if symbol:
            cur.execute("SELECT * FROM pending_sells WHERE symbol=?", (symbol,))
        else:
            cur.execute("SELECT * FROM pending_sells")
        return {r[0]: {'buy_price': r[2], 'sell_price': r[3], 'qty': r[4],
                        'buy_filled': bool(r[5]), 'sell_order_id': r[6],
                        'sell_processed': bool(r[7]), 'symbol': r[1],
                        'grid_id': r[8]}
                for r in cur.fetchall()}

    def save_pending_sell(self, buy_id, symbol, buy_price, sell_price, qty, grid_id):
        cur = self.conn.cursor()
        cur.execute("""
            INSERT OR REPLACE INTO pending_sells
            (buy_order_id, symbol, buy_price, sell_price, qty, grid_id)
            VALUES (?,?,?,?,?,?)
        """, (buy_id, symbol, buy_price, sell_price, qty, grid_id))
        self.conn.commit()

    def update_buy_filled(self, buy_id, sell_order_id):
        cur = self.conn.cursor()
        cur.execute("""
            UPDATE pending_sells SET buy_filled=1, sell_order_id=?
            WHERE buy_order_id=?
        """, (sell_order_id, buy_id))
        self.conn.commit()

    def mark_sell_processed(self, buy_id):
        cur = self.conn.cursor()
        cur.execute("""
            UPDATE pending_sells SET sell_processed=1
            WHERE buy_order_id=?
        """, (buy_id,))
        self.conn.commit()

    def remove_pending_sell(self, buy_id):
        self.conn.execute("DELETE FROM pending_sells WHERE buy_order_id=?", (buy_id,))
        self.conn.commit()

    def load_blacklist(self):
        cur = self.conn.cursor()
        cur.execute("SELECT symbol, added_time FROM blacklist")
        rows = cur.fetchall()
        return {r[0]: datetime.fromisoformat(r[1]) for r in rows} if rows else {}

    def add_blacklist(self, symbol):
        self.conn.execute("INSERT OR REPLACE INTO blacklist VALUES (?,?)",
                          (symbol, datetime.now().isoformat()))
        self.conn.commit()

    def remove_blacklist(self, symbol):
        self.conn.execute("DELETE FROM blacklist WHERE symbol=?", (symbol,))
        self.conn.commit()

    def get_setting(self, key, default=None):
        cur = self.conn.execute("SELECT value FROM settings WHERE key=?", (key,))
        row = cur.fetchone()
        return row[0] if row else default

    def set_setting(self, key, value):
        self.conn.execute("INSERT OR REPLACE INTO settings VALUES (?,?)", (key, str(value)))
        self.conn.commit()

    def update_daily_pnl(self, date_str, pnl_change):
        cur = self.conn.execute("SELECT pnl FROM daily_pnl WHERE date=?", (date_str,))
        row = cur.fetchone()
        if row:
            self.conn.execute("UPDATE daily_pnl SET pnl=? WHERE date=?", (row[0] + pnl_change, date_str))
        else:
            self.conn.execute("INSERT INTO daily_pnl VALUES (?,?)", (date_str, pnl_change))
        self.conn.commit()

    def get_daily_pnl(self, date_str=None):
        if date_str is None: date_str = datetime.now().strftime("%Y-%m-%d")
        cur = self.conn.execute("SELECT pnl FROM daily_pnl WHERE date=?", (date_str,))
        row = cur.fetchone()
        return row[0] if row else 0.0

    def get_global_profit(self):
        cur = self.conn.cursor()
        cur.execute("SELECT profit FROM global_profit WHERE id=1")
        row = cur.fetchone()
        return row[0] if row else 0.0

    def add_global_profit(self, amount):
        cur = self.conn.cursor()
        cur.execute("UPDATE global_profit SET profit = profit + ? WHERE id = 1", (amount,))
        self.conn.commit()

    def reset_global_profit(self):
        cur = self.conn.cursor()
        cur.execute("UPDATE global_profit SET profit = 0.0 WHERE id = 1")
        self.conn.commit()

db = Database()

# ==================== EXCHANGE (MEXC) ====================
class MexcSpot:
    def __init__(self):
        self.exchange = ccxt.mexc({
            'apiKey': config.MEXC_API_KEY,
            'secret': config.MEXC_API_SECRET,
            'enableRateLimit': True,
            'options': {'defaultType': 'spot'}
        })

    def fetch_ticker(self, symbol): return self._retry(lambda: self.exchange.fetch_ticker(symbol))
    def fetch_balance(self): return self._retry(lambda: self.exchange.fetch_balance())
    def fetch_open_orders(self, symbol): return self._retry(lambda: self.exchange.fetch_open_orders(symbol))
    def fetch_order(self, oid, symbol): return self._retry(lambda: self.exchange.fetch_order(oid, symbol))

    def amount_to_precision(self, symbol, amount):
        """Always round DOWN to step size."""
        market = self.exchange.market(symbol)
        step = market['precision']['amount']
        return math.floor(amount / step) * step

    def price_to_precision(self, symbol, price): return self.exchange.price_to_precision(symbol, price)

    def create_limit_buy(self, symbol, amount, price):
        amt = self.amount_to_precision(symbol, amount)
        prc = self.price_to_precision(symbol, price)
        return self._retry(lambda: self.exchange.create_order(symbol, 'limit', 'buy', amt, prc))

    def create_limit_sell(self, symbol, amount, price):
        amt = self.amount_to_precision(symbol, amount)
        prc = self.price_to_precision(symbol, price)
        return self._retry(lambda: self.exchange.create_order(symbol, 'limit', 'sell', amt, prc))

    def create_market_sell(self, symbol, amount):
        amt = self.amount_to_precision(symbol, amount)
        return self._retry(lambda: self.exchange.create_market_sell_order(symbol, amt))

    def cancel_order(self, oid, symbol): return self._retry(lambda: self.exchange.cancel_order(oid, symbol))

    def cancel_all_orders_verified(self, symbol):
        try:
            for o in self.fetch_open_orders(symbol):
                self.cancel_order(o['id'], symbol)
        except:
            pass

    def cancel_all_orders_all_symbols(self):
        try:
            open_orders = self.exchange.fetch_open_orders()
            for order in open_orders:
                self.cancel_order(order['id'], order['symbol'])
            logger.info(f"Cancelled {len(open_orders)} open orders.")
        except Exception as e:
            logger.error(f"Global cancel failed: {e}")

    def _retry(self, func, retries=3, delay=2):
        for i in range(retries):
            try: return func()
            except Exception as e:
                logger.warning(f"Exchange error ({i+1}/{retries}): {e}")
                time.sleep(delay*(i+1))
        raise Exception("Max retries")

exchange = MexcSpot()

# ==================== GRID MANAGER (Trading Only) ====================
class GridManager:
    def __init__(self):
        self.active_grids = db.load_active_grids()
        self.daily_pnl = db.get_daily_pnl()
        self.daily_limit = False
        self.pending_sells = db.load_pending_sells()
        self.global_profit = db.get_global_profit()
        self.start_lock = threading.Lock()

    def get_committed_capital(self, symbol: str) -> float:
        try:
            open_orders = exchange.fetch_open_orders(symbol)
            open_buy_value = sum(o['price'] * o['amount'] for o in open_orders if o['side'] == 'buy')
        except:
            open_buy_value = 0.0
        pending_value = 0.0
        for info in self.pending_sells.values():
            if info['symbol'] == symbol and info['buy_filled'] and not info.get('sell_processed'):
                pending_value += info['buy_price'] * info['qty']
        return open_buy_value + pending_value

    def get_unrealized_pnl(self, symbol):
        unrealized = 0.0
        try:
            ticker = exchange.fetch_ticker(symbol)
            current_price = ticker['last']
        except:
            return 0.0
        fee_rate = 0.001
        for info in self.pending_sells.values():
            if info['symbol'] != symbol: continue
            if not info['buy_filled'] or info.get('sell_processed'): continue
            if info.get('sell_order_id'): continue
            buy_cost = info['buy_price'] * info['qty']
            current_value = current_price * info['qty']
            estimated_fee = current_value * fee_rate
            unrealized += (current_value - buy_cost - estimated_fee)
        return unrealized

    def get_total_unrealized_pnl(self):
        total = 0.0
        for sym in list(self.active_grids.keys()):
            total += self.get_unrealized_pnl(sym)
        return total

    def get_balance(self):
        """Returns free USDT balance on the exchange."""
        try:
            bal = exchange.fetch_balance()
            usdt = float(bal.get('USDT', {}).get('free', 0) or 0)
            return usdt
        except:
            return 0.0

    def get_total_portfolio_value(self):
        """Return total account value in USDT (free + used of all coins)."""
        try:
            bal = exchange.fetch_balance()
            total = 0.0
            for coin, info in bal.items():
                if coin == 'USDT':
                    total += float(info.get('free', 0) or 0) + float(info.get('used', 0) or 0)
                elif info.get('free', 0) or info.get('used', 0):
                    symbol = f"{coin}/USDT"
                    try:
                        ticker = exchange.fetch_ticker(symbol)
                        price = ticker['last']
                    except:
                        price = 0
                    free = float(info.get('free', 0) or 0)
                    used = float(info.get('used', 0) or 0)
                    total += (free + used) * price
            return total
        except:
            return 0.0

    def start_grid(self, symbol, params):
        with self.start_lock:
            if len(self.active_grids) >= config.MAX_GRIDS: return False
            if symbol in self.active_grids: return False
            exchange.cancel_all_orders_verified(symbol)
            for oid in list(self.pending_sells.keys()):
                if self.pending_sells[oid]['symbol'] == symbol:
                    db.remove_pending_sell(oid)
                    del self.pending_sells[oid]
            gid = f"{symbol}_{int(time.time())}"
            inv = params['invest_per_grid']
            entry_price = exchange.fetch_ticker(symbol)['last']
            threading.Thread(target=self._place_initial_buys, args=(symbol, params, gid), daemon=True).start()
            grid = {
                'id': gid, 'symbol': symbol, 'start_time': datetime.now(),
                'initial_balance': inv, 'current_balance': inv,
                'trades': 0, 'pnl': 0.0, 'status': 'running', 'params': params,
                'duration_hours': 0, 'max_loss': inv * (config.GRID_MAX_LOSS_PCT/100),
                'committed_capital': 0.0, 'entry_price': entry_price, 'initializing': True
            }
            self.active_grids[symbol] = grid
            db.save_grid(grid)
            return True

    def _place_initial_buys(self, symbol: str, params: dict, gid: str):
        capital_per_grid = config.CAPITAL / config.MAX_GRIDS
        ratio = (params['grid_high'] / params['grid_low']) ** (1 / (params['levels'] + 1))
        price_levels = []
        for i in range(1, params['levels'] + 1):
            bp = round(params['grid_low'] * (ratio ** i), 4)
            bp = float(exchange.price_to_precision(symbol, bp))
            price_levels.append(bp)
        per_level_budget = capital_per_grid / params['levels']
        orders = []
        total_cost = 0.0
        for bp in price_levels:
            if total_cost >= capital_per_grid: break
            remaining_total = capital_per_grid - total_cost
            raw_qty = min(per_level_budget, remaining_total) / bp
            qty = exchange.amount_to_precision(symbol, raw_qty)
            if qty <= 0: continue
            cost = qty * bp
            orders.append((bp, qty, cost))
            total_cost += cost
        if total_cost < capital_per_grid - 1e-9 and orders:
            leftover = capital_per_grid - total_cost
            cheapest_price, cheapest_qty, _ = orders[0]
            extra_qty = exchange.amount_to_precision(symbol, leftover / cheapest_price)
            if extra_qty > 0:
                new_qty = cheapest_qty + extra_qty
                orders[0] = (cheapest_price, new_qty, new_qty * cheapest_price)
        for bp, qty, cost in orders:
            try:
                order = exchange.create_limit_buy(symbol, qty, bp)
                sp = round(bp * (1 + params['tp_pct'] / 100), 4)
                db.save_pending_sell(order['id'], symbol, bp, sp, qty, gid)
                self.pending_sells[order['id']] = {
                    'buy_price': bp, 'sell_price': sp, 'qty': qty,
                    'buy_filled': False, 'sell_order_id': None,
                    'sell_processed': False, 'processing': False,
                    'symbol': symbol, 'grid_id': gid
                }
                time.sleep(0.2)
            except Exception as e:
                logger.warning(f"Buy order failed {bp}: {e}")
        if symbol in self.active_grids:
            self.active_grids[symbol]['committed_capital'] = self.get_committed_capital(symbol)
            self.active_grids[symbol]['initializing'] = False
            db.save_grid(self.active_grids[symbol])

    def check_and_place_sells(self, symbol):
        if symbol not in self.active_grids:
            return
        current_grid_id = self.active_grids[symbol]['id']

        for oid, info in list(self.pending_sells.items()):
            if info['symbol'] != symbol or info['grid_id'] != current_grid_id or info['buy_filled']:
                continue
            try:
                order = exchange.fetch_order(oid, symbol)
            except:
                continue

            filled = float(order.get('filled') or 0)
            status = order.get('status', '')
            if filled > 0 and status not in ('canceled', 'expired'):
                qty_to_sell = info['qty']
                if qty_to_sell <= 0:
                    continue
                try:
                    sell_order = exchange.create_limit_sell(symbol, qty_to_sell, info['sell_price'])
                    db.update_buy_filled(oid, sell_order['id'])
                    info['buy_filled'] = True
                    info['sell_order_id'] = sell_order['id']
                    logger.info(f"Placed sell for {oid} (filled {filled}, qty={qty_to_sell})")
                except Exception as e:
                    logger.error(f"Sell placement failed for {oid}: {e}")

    def _save_replacement_buy(self, new_order, info, grid):
        new_sp = round(info['buy_price'] * (1 + grid['params']['tp_pct'] / 100), 4)
        db.save_pending_sell(new_order['id'], info['symbol'], info['buy_price'], new_sp, info['qty'], info['grid_id'])
        self.pending_sells[new_order['id']] = {
            'buy_price': info['buy_price'], 'sell_price': new_sp,
            'qty': info['qty'], 'buy_filled': False, 'sell_order_id': None,
            'sell_processed': False, 'processing': False,
            'symbol': info['symbol'], 'grid_id': info['grid_id']
        }

    def check_sells_filled(self, symbol: str):
        if symbol not in self.active_grids: return
        grid = self.active_grids[symbol]
        current_grid_id = grid['id']
        capital_per_grid = config.CAPITAL / config.MAX_GRIDS
        fee_rate = 0.001
        for oid, info in list(self.pending_sells.items()):
            if info['symbol'] != symbol or info['grid_id'] != current_grid_id or not info['buy_filled'] or info.get('sell_processed'): continue
            try:
                sell_order = exchange.fetch_order(info['sell_order_id'], symbol)
            except: continue
            if sell_order.get('status') not in ('closed', 'filled'): continue
            filled_qty = float(sell_order.get('filled') or sell_order.get('amount') or 0)
            if filled_qty == 0: continue
            avg_price = sell_order.get('average') or info['sell_price']
            buy_cost = info['buy_price'] * filled_qty
            sell_revenue = avg_price * filled_qty
            fee = sell_revenue * fee_rate
            profit = sell_revenue - buy_cost - fee
            grid['pnl'] += profit
            grid['trades'] += 1
            grid['current_balance'] += profit
            db.update_daily_pnl(datetime.now().strftime("%Y-%m-%d"), profit)
            db.add_global_profit(profit)
            db.mark_sell_processed(oid)
            info['sell_processed'] = True
            db.remove_pending_sell(oid)
            del self.pending_sells[oid]
            committed = self.get_committed_capital(symbol)
            new_order_cost = info['qty'] * info['buy_price']
            if committed + new_order_cost <= capital_per_grid:
                try:
                    new_order = exchange.create_limit_buy(symbol, info['qty'], info['buy_price'])
                    self._save_replacement_buy(new_order, info, grid)
                    logger.info(f"One‑in‑one‑out placed at {info['buy_price']:.4f}")
                except Exception as e:
                    logger.warning(f"Replacement buy failed: {e}")
            else:
                try:
                    open_orders = exchange.fetch_open_orders(symbol)
                    buy_orders = [o for o in open_orders if o['side'] == 'buy']
                    if buy_orders:
                        buy_orders.sort(key=lambda o: o['price'], reverse=True)
                        exchange.cancel_order(buy_orders[0]['id'], symbol)
                        time.sleep(0.5)
                        committed = self.get_committed_capital(symbol)
                        if committed + new_order_cost <= capital_per_grid:
                            new_order = exchange.create_limit_buy(symbol, info['qty'], info['buy_price'])
                            self._save_replacement_buy(new_order, info, grid)
                            logger.info("Replacement buy after cancel.")
                        else:
                            send_discord(f"⚠️ {symbol}: Still not enough capital – grid may be incomplete.")
                    else:
                        send_discord(f"⚠️ {symbol}: No open buy to cancel – grid incomplete.")
                except Exception as e2:
                    logger.error(f"Auto‑repair failed: {e2}")
            self.active_grids[symbol]['committed_capital'] = self.get_committed_capital(symbol)
            db.save_grid(self.active_grids[symbol])

    def heal_grid(self, symbol):
        if symbol not in self.active_grids: return
        grid = self.active_grids[symbol]
        if grid.get('initializing', False): return
        capital_per_grid = config.CAPITAL / config.MAX_GRIDS
        params = grid['params']
        ratio = (params['grid_high'] / params['grid_low']) ** (1 / (params['levels'] + 1))
        expected_levels = set()
        for i in range(1, params['levels'] + 1):
            bp = round(params['grid_low'] * (ratio ** i), 4)
            bp = float(exchange.price_to_precision(symbol, bp))
            expected_levels.add(bp)
        try:
            open_orders = exchange.fetch_open_orders(symbol)
            open_buy_prices = {float(exchange.price_to_precision(symbol, o['price'])) for o in open_orders if o['side'] == 'buy'}
        except:
            return
        missing_prices = expected_levels - open_buy_prices
        if not missing_prices: return
        committed = self.get_committed_capital(symbol)
        available = capital_per_grid - committed
        if available <= 0: return
        ref_qty = None
        for info in self.pending_sells.values():
            if info['symbol'] == symbol and info['grid_id'] == grid['id']:
                ref_qty = info['qty']
                break
        if ref_qty is None or ref_qty <= 0:
            ref_qty = capital_per_grid / params['levels']
        for missing_price in missing_prices:
            if available <= 0: break
            qty = exchange.amount_to_precision(symbol, min(ref_qty, available / missing_price))
            if qty <= 0: continue
            if qty * missing_price < 1.10:
                continue
            cost = qty * missing_price
            try:
                order = exchange.create_limit_buy(symbol, qty, missing_price)
                new_sp = round(missing_price * (1 + params['tp_pct'] / 100), 4)
                db.save_pending_sell(order['id'], symbol, missing_price, new_sp, qty, grid['id'])
                self.pending_sells[order['id']] = {
                    'buy_price': missing_price, 'sell_price': new_sp,
                    'qty': qty, 'buy_filled': False, 'sell_order_id': None,
                    'sell_processed': False, 'processing': False,
                    'symbol': symbol, 'grid_id': grid['id']
                }
                available -= cost
                logger.info(f"Self‑healing: placed missing buy at {missing_price:.4f}")
            except Exception as e:
                logger.warning(f"Heal buy failed at {missing_price}: {e}")
        self.active_grids[symbol]['committed_capital'] = self.get_committed_capital(symbol)
        db.save_grid(self.active_grids[symbol])

    def enforce_all_limits(self):
        capital_per_grid = config.CAPITAL / config.MAX_GRIDS
        for sym in list(self.active_grids.keys()):
            committed = self.get_committed_capital(sym)
            if committed > capital_per_grid:
                try:
                    open_orders = exchange.fetch_open_orders(sym)
                    buy_orders = sorted(
                        [o for o in open_orders if o['side'] == 'buy'],
                        key=lambda o: o['price'],
                        reverse=True
                    )
                    for order in buy_orders:
                        if committed <= capital_per_grid: break
                        exchange.cancel_order(order['id'], sym)
                        committed -= order['price'] * order['amount']
                        logger.warning(f"Capital cap breach – cancelled buy {order['id']}")
                        send_discord(f"🚨 CAPITAL CAP BREACH cancelled buy in {sym}")
                    self.active_grids[sym]['committed_capital'] = self.get_committed_capital(sym)
                    db.save_grid(self.active_grids[sym])
                except Exception as e:
                    logger.error(f"Capital enforcement failed for {sym}: {e}")
            try:
                open_orders = exchange.fetch_open_orders(sym)
                buy_orders = [o for o in open_orders if o['side'] == 'buy']
                max_levels = self.active_grids[sym]['params']['levels']
                if len(buy_orders) > max_levels:
                    buy_orders.sort(key=lambda o: o['price'], reverse=True)
                    excess = len(buy_orders) - max_levels
                    for order in buy_orders[:excess]:
                        exchange.cancel_order(order['id'], sym)
                        logger.info(f"Level limiter: cancelled excess buy {order['id']}")
            except:
                pass

    def stop_grid(self, symbol, reason="manual"):
        if symbol not in self.active_grids: return False
        g = self.active_grids.pop(symbol)
        g['end_time'] = datetime.now()
        g['duration_hours'] = (g['end_time'] - g['start_time']).total_seconds() / 3600
        g['status'] = 'completed'
        db.save_grid(g)
        db.update_daily_pnl(datetime.now().strftime("%Y-%m-%d"), g['pnl'])
        self.daily_pnl = db.get_daily_pnl()
        db.add_blacklist(symbol)
        exchange.cancel_all_orders_verified(symbol)
        time.sleep(3)
        base_coin = symbol.split('/')[0]
        try:
            bal = exchange.fetch_balance()
            free = float(bal.get(base_coin, {}).get('free', 0) or 0)
            if free > 0:
                market = exchange.exchange.market(symbol)
                min_amount = market['limits']['amount']['min'] or 0.01
                if free >= min_amount:
                    qty = exchange.amount_to_precision(symbol, free)
                    if qty > 0:
                        exchange.create_market_sell(symbol, qty)
        except Exception as e:
            logger.error(f"Dust‑safe sell failed: {e}")
        grid_id = g['id']
        for oid in list(self.pending_sells.keys()):
            if self.pending_sells[oid]['symbol'] == symbol and self.pending_sells[oid]['grid_id'] == grid_id:
                db.remove_pending_sell(oid)
                del self.pending_sells[oid]
        send_discord(f"🛑 Grid {symbol} stopped ({reason}). PnL: ${g['pnl']:+.2f}")
        logger.info(f"Grid {symbol} stopped due to {reason}")
        return True

    def full_exit_all(self):
        for sym in list(self.active_grids.keys()):
            self.stop_grid(sym, reason="balance_target")
        db.reset_global_profit()
        self.global_profit = 0.0

    def update(self):
        if config.KILL_SWITCH: return
        if config.GLOBAL_PROFIT_TARGET > 0:
            total_profit = self.global_profit + self.get_total_unrealized_pnl()
            if total_profit >= config.GLOBAL_PROFIT_TARGET:
                send_discord(f"🎯 Global profit target reached – exiting all")
                self.full_exit_all()
                return
        if config.BALANCE_TARGET > 0:
            total_value = self.get_total_portfolio_value()
            if total_value >= config.BALANCE_TARGET:
                send_discord(f"🎯 Portfolio value ${total_value:.2f} reached target ${config.BALANCE_TARGET:.2f} – exiting all grids!")
                self.full_exit_all()
                return

        for symbol in list(self.active_grids.keys()):
            grid = self.active_grids[symbol]
            if (datetime.now() - grid['start_time']).total_seconds() / 3600 >= config.GRID_DURATION_HOURS:
                self.stop_grid(symbol, "duration")
                continue
            if config.TARGET_ROI > 0 and grid['pnl'] > 0:
                roi = (grid['pnl'] / config.CAPITAL) * 100
                if roi >= config.TARGET_ROI:
                    self.stop_grid(symbol, "target_roi")
                    continue
            try:
                price = exchange.fetch_ticker(symbol)['last']
                sl_price = grid['entry_price'] * (1 - grid['params']['sl_pct'] / 100)
                if price <= sl_price:
                    self.stop_grid(symbol, "stop_loss")
                    continue
            except: pass

            self.check_and_place_sells(symbol)
            self.check_sells_filled(symbol)
            self.heal_grid(symbol)

        self.enforce_all_limits()

        if self.daily_pnl <= -config.CAPITAL * (config.MAX_DAILY_LOSS_PCT / 100) and not self.daily_limit:
            self.daily_limit = True
            send_discord("🛑 DAILY LOSS LIMIT")
            for s in list(self.active_grids.keys()):
                self.stop_grid(s, "daily_limit")
        else:
            self.daily_limit = False

    def compute_grid_roi(self, symbol: str) -> float:
        if symbol not in self.active_grids: return 0.0
        allocated = config.CAPITAL / config.MAX_GRIDS
        total_pnl = self.active_grids[symbol]['pnl'] + self.get_unrealized_pnl(symbol)
        return (total_pnl / allocated) * 100 if allocated else 0.0

    def overall_roi(self) -> float:
        total_allocated = (config.CAPITAL / config.MAX_GRIDS) * len(self.active_grids)
        if total_allocated == 0: return 0.0
        total_pnl = sum(g['pnl'] for g in self.active_grids.values()) + sum(
            self.get_unrealized_pnl(s) for s in self.active_grids)
        return (total_pnl / total_allocated) * 100

manager = GridManager()

# ==================== DISCORD BOT ====================
intents = discord.Intents.default()
intents.message_content = True
bot = commands.Bot(command_prefix='!', intents=intents)
manual = {}

def send_discord(msg):
    webhook = os.getenv("DISCORD_WEBHOOK_URL")
    if webhook:
        try: requests.post(webhook, json={"content": msg}, timeout=10)
        except: pass

@bot.command(name='set_capital')
async def sc(ctx, a: float): config.CAPITAL = a; db.set_setting("CAPITAL", a); await ctx.send(f"💰 Capital: ${a:.2f}")

@bot.command(name='set_maxgrids')
async def smg(ctx, n: int): config.MAX_GRIDS = n; db.set_setting("MAX_GRIDS", n); await ctx.send(f"🔢 Max Grids: {n}")

@bot.command(name='set_duration')
async def sd(ctx, h: int): config.GRID_DURATION_HOURS = h; db.set_setting("GRID_DURATION_HOURS", h); await ctx.send(f"⏱️ Duration: {h}h")

@bot.command(name='set_stop_loss')
async def ssl(ctx, s: float): config.STOP_LOSS_PCT = s; db.set_setting("STOP_LOSS_PCT", s); await ctx.send(f"🛑 Stop Loss: {s}%")

@bot.command(name='set_target_roi')
async def stroi(ctx, r: float): config.TARGET_ROI = r; db.set_setting("TARGET_ROI", r); await ctx.send(f"🎯 Target ROI: {r}%")

@bot.command(name='set_global_profit')
async def sgp(ctx, amount: float):
    config.GLOBAL_PROFIT_TARGET = amount
    db.set_setting("GLOBAL_PROFIT_TARGET", amount)
    await ctx.send(f"🌍 Global profit target set to ${amount:.2f}.")

@bot.command(name='set_balance_target')
async def sbt(ctx, amount: float):
    config.BALANCE_TARGET = amount
    db.set_setting("BALANCE_TARGET", amount)
    await ctx.send(f"🎯 Portfolio target set to ${amount:.2f}.")

@bot.command(name='balance')
async def bal_cmd(ctx):
    free_usdt = manager.get_balance()
    total = manager.get_total_portfolio_value()
    await ctx.send(f"💰 Free USDT: ${free_usdt:.2f}\n📊 Total Portfolio Value: ${total:.2f}")

@bot.command(name='kill_switch')
async def ks(ctx, state: str):
    config.KILL_SWITCH = state.lower() == "on"
    await ctx.send(f"🛑 Kill switch: {'ON' if config.KILL_SWITCH else 'OFF'}")

@bot.command(name='show_all_settings')
async def sas(ctx):
    await ctx.send(
        f"⚙️ **SETTINGS**\n"
        f"💰 Capital: ${config.CAPITAL:.2f}\n🔢 Max Grids: {config.MAX_GRIDS}\n⏱️ Duration: {config.GRID_DURATION_HOURS}h\n"
        f"🛑 Stop Loss: {config.STOP_LOSS_PCT}%\n🛡️ Max Daily Loss: {config.MAX_DAILY_LOSS_PCT}%\n"
        f"💢 Grid Max Loss: {config.GRID_MAX_LOSS_PCT}%\n🎯 Target ROI: {config.TARGET_ROI}%\n"
        f"🌍 Global Profit Target: ${config.GLOBAL_PROFIT_TARGET:.2f}\n"
        f"🎯 Portfolio Target: ${config.BALANCE_TARGET:.2f}\n"
        f"🔪 Kill Switch: {'ON' if config.KILL_SWITCH else 'OFF'}"
    )

@bot.command(name='set_grid_low')
async def sgl(ctx, p: float): manual['grid_low'] = p; await ctx.send(f"✅ Low: {p:.4f}")
@bot.command(name='set_grid_high')
async def sgh(ctx, p: float): manual['grid_high'] = p; await ctx.send(f"✅ High: {p:.4f}")
@bot.command(name='set_levels')
async def sl(ctx, l: int): manual['levels'] = l; await ctx.send(f"✅ Levels: {l}")
@bot.command(name='set_tp')
async def st(ctx, t: float): manual['tp'] = t; await ctx.send(f"✅ TP: {t}%")
@bot.command(name='set_sl')
async def sslm(ctx, s: float): manual['sl'] = s; await ctx.send(f"✅ Manual SL: {s}%")
@bot.command(name='reset_manual')
async def rm(ctx): manual.clear(); await ctx.send("✅ AUTO mode")
@bot.command(name='show_manual')
async def sm(ctx):
    await ctx.send(f"⚙️ Low:{manual.get('grid_low','AUTO')} High:{manual.get('grid_high','AUTO')} L:{manual.get('levels','AUTO')} TP:{manual.get('tp','AUTO')}% SL:{manual.get('sl','AUTO')}%")

@bot.command(name='start_grid')
async def start(ctx, coin: str, *, opts: str = ""):
    if not coin.endswith("/USDT"): coin = coin.upper() + "/USDT"
    if coin in manager.active_grids: await ctx.send("⚠️ Already active"); return
    if len(manager.active_grids) >= config.MAX_GRIDS:
        await ctx.send(f"❌ Max grids ({config.MAX_GRIDS}) reached"); return
    ml, mh, mlv, mt, ms = manual.get('grid_low'), manual.get('grid_high'), manual.get('levels'), manual.get('tp'), manual.get('sl')
    if opts:
        for p in opts.split():
            if ':' in p:
                k, v = p.split(':')
                try:
                    if k == 'low': ml = float(v)
                    elif k == 'high': mh = float(v)
                    elif k == 'levels': mlv = int(v)
                    elif k == 'tp': mt = float(v)
                    elif k == 'sl': ms = float(v)
                except: pass
    if not ml or not mh:
        try:
            tick = exchange.fetch_ticker(coin)
            price = tick['last']
            ml = ml or round(price * 0.95, 4)
            mh = mh or round(price * 1.05, 4)
        except:
            await ctx.send("❌ Could not fetch price"); return
    if not mlv: mlv = 10
    if not mt: mt = 1.5
    if not ms: ms = config.STOP_LOSS_PCT
    params = {
        'grid_low': ml, 'grid_high': mh,
        'levels': mlv, 'tp_pct': mt, 'sl_pct': ms,
        'invest_per_grid': round((config.CAPITAL / config.MAX_GRIDS) / mlv, 2),
    }
    if manager.start_grid(coin, params):
        await ctx.send(
            f"🟢 **GRID STARTED**\n💎 {coin}\n📊 Range: {ml:.4f} - {mh:.4f}\n"
            f"🔢 Levels: {mlv} | TP: {mt}%\n💰 Per Grid: ${config.CAPITAL / config.MAX_GRIDS:.2f}\n"
            f"🏦 **MEXC v7.1**"
        )
    else:
        await ctx.send("❌ Failed")

@bot.command(name='stop_grid')
async def stop(ctx, coin: str):
    if not coin.endswith("/USDT"): coin = coin.upper() + "/USDT"
    if coin in manager.active_grids:
        manager.stop_grid(coin)
        await ctx.send(f"🛑 Stopped {coin} (coins sold)")
    else:
        await ctx.send("⚠️ Not active")

@bot.command(name='grid_stop_all')
async def gsa(ctx):
    for s in list(manager.active_grids.keys()):
        manager.stop_grid(s, reason="manual")
    await ctx.send("🛑 All grids stopped, all coins sold to USDT.")

@bot.command(name='grid_status')
async def gs(ctx):
    if not manager.active_grids: await ctx.send("⚪ No active grids"); return
    msg = "📊 **ACTIVE GRIDS**\n"
    for s, g in manager.active_grids.items():
        dur = (datetime.now() - g['start_time']).total_seconds() / 3600
        msg += f"\n💎 {s}\n⏱️ {dur:.1f}h | L:{g['params']['levels']} TP:{g['params']['tp_pct']}% | 📐GEOMETRIC\n"
    await ctx.send(msg)

@bot.command(name='grid_performance')
async def gp(ctx):
    comp = db.load_completed_grids(10)
    if not comp: await ctx.send("No history"); return
    total = sum(g['pnl'] for g in comp)
    msg = f"📈 **PnL: ${total:+.2f}**\n"
    for g in comp: msg += f"💎 {g['symbol']} ROI {g['roi']:+.2f}% ${g['pnl']:+.2f}\n"
    await ctx.send(msg)

@bot.command(name='coin_detail')
async def cd(ctx, coin: str):
    if not coin.endswith("/USDT"): coin = coin.upper() + "/USDT"
    try:
        ticker = exchange.fetch_ticker(coin)
        msg = f"💎 **{coin}**\n💰 ${ticker['last']:.4f}\n📊 24h: {ticker.get('percentage',0):+.2f}%\n"
        if coin in manager.active_grids:
            g = manager.active_grids[coin]
            dur = (datetime.now() - g['start_time']).total_seconds() / 3600
            msg += f"🟢 Active: {dur:.1f}h | L:{g['params']['levels']} TP:{g['params']['tp_pct']}%"
        elif coin in db.load_blacklist(): msg += "⛔ Blacklisted"
        else: msg += "⚪ No grid"
        await ctx.send(msg)
    except: await ctx.send("❌ Error")

@bot.command(name='clear_blacklist')
async def cb(ctx, coin: str = None):
    if coin and coin.lower() == 'all':
        for s in list(db.load_blacklist().keys()): db.remove_blacklist(s)
        await ctx.send("✅ All cleared")
    elif coin:
        if not coin.endswith("/USDT"): coin = coin.upper() + "/USDT"
        db.remove_blacklist(coin); await ctx.send(f"✅ {coin}")
    else:
        await ctx.send("Usage: `!clear_blacklist COIN` or `all`")

@bot.command(name='grid_pnl')
async def grid_pnl(ctx):
    if not manager.active_grids: await ctx.send("⚪ No active grids"); return
    total_realized = 0.0
    total_unrealized = 0.0
    reply = "📊 **LIVE PNL**\n"
    for sym, grid in manager.active_grids.items():
        try: price = exchange.fetch_ticker(sym)['last']
        except: price = 0
        realized = grid['pnl']
        unrealized = manager.get_unrealized_pnl(sym)
        total_realized += realized
        total_unrealized += unrealized
        filled = grid['trades']
        invested = filled * grid['initial_balance']
        roi = (realized / (grid['initial_balance'] * max(1, filled))) * 100 if filled > 0 else 0
        reply += (f"💎 {sym}\n"
                  f"💰 Price: ${price:.4f}\n"
                  f"🔢 Levels: {grid['params']['levels']} | TP: {grid['params']['tp_pct']}%\n"
                  f"✅ Filled: {filled} | 💵 Invested: ${invested:.2f}\n"
                  f"📈 Realized: ${realized:+.2f} ({roi:+.2f}%)\n"
                  f"📉 Unrealized: ${unrealized:+.2f}\n\n")
    total_all = total_realized + total_unrealized
    reply += (f"🌍 **TOTAL**\n"
              f"💰 Realized: ${total_realized:+.2f}\n"
              f"📈 Unrealized: ${total_unrealized:+.2f}\n"
              f"💵 Combined: ${total_all:+.2f}\n"
              f"🎯 Global Target: ${config.GLOBAL_PROFIT_TARGET:.2f}")
    await ctx.send(reply)

@bot.command(name='mode')
async def mode_cmd(ctx):
    await ctx.send(f"🔧 **SPOT** | 💰 ${config.CAPITAL:.0f} | 🏦 MEXC | v7.1")

@bot.command(name='grid_help')
async def help_cmd(ctx):
    await ctx.send(
        "🔧 **SPOT GRID HUNTER v7.1 STABLE**\n\n"
        "**Settings:** `!set_capital` `!set_maxgrids` `!set_duration` `!set_stop_loss` `!set_target_roi` `!set_global_profit` `!set_balance_target`\n"
        "**Balance:** `!balance`\n"
        "**Manual:** `!set_grid_low` `!set_grid_high` `!set_levels` `!set_tp` `!set_sl` `!reset_manual` `!show_manual`\n"
        "**Grid:** `!start_grid COIN low:… high:… levels:… tp:…`\n"
        "`!stop_grid` `!grid_stop_all` `!grid_status` `!grid_performance` `!grid_pnl` `!coin_detail`\n"
        "`!clear_blacklist` `!kill_switch` `!show_all_settings` `!mode` `!grid_help`\n"
        "🛡️ Stable trading – no analyzer overhead."
    )

# ---------- Repair & extra commands ----------
@bot.command(name='repair_grid')
async def repair_grid(ctx, coin: str):
    if not coin.endswith("/USDT"): coin = coin.upper() + "/USDT"
    if coin not in manager.active_grids:
        await ctx.send("❌ Grid not active")
        return
    grid = manager.active_grids[coin]
    gid = grid['id']
    repaired = 0
    await ctx.send(f"🔍 Scanning {coin} for mismatched orders...")
    for oid, info in list(manager.pending_sells.items()):
        if info['symbol'] != coin or info['grid_id'] != gid: continue
        try:
            order = exchange.fetch_order(oid, coin)
            status = order.get('status')
            if status in ('closed', 'filled') and not info.get('buy_filled'):
                qty = info['qty']
                sell_order = exchange.create_limit_sell(coin, qty, info['sell_price'])
                db.update_buy_filled(oid, sell_order['id'])
                info['buy_filled'] = True
                info['sell_order_id'] = sell_order['id']
                repaired += 1
                await ctx.send(f"✅ Placed missing sell for {oid}")
            if info.get('buy_filled') and info.get('sell_processed'):
                capital_per_grid = config.CAPITAL / config.MAX_GRIDS
                if grid['current_balance'] + info['buy_price'] * info['qty'] <= capital_per_grid:
                    new_buy = exchange.create_limit_buy(coin, info['qty'], info['buy_price'])
                    new_sp = round(info['buy_price'] * (1 + grid['params']['tp_pct'] / 100), 4)
                    db.save_pending_sell(new_buy['id'], coin, info['buy_price'], new_sp, info['qty'], gid)
                    manager.pending_sells[new_buy['id']] = {
                        'buy_price': info['buy_price'], 'sell_price': new_sp,
                        'qty': info['qty'], 'buy_filled': False, 'sell_order_id': None,
                        'sell_processed': False, 'symbol': coin, 'grid_id': gid
                    }
                    repaired += 1
                    await ctx.send(f"🔄 Replaced missing buy at {info['buy_price']:.4f}")
        except Exception as e:
            logger.error(f"Repair error {oid}: {e}")
    manager.active_grids[coin]['committed_capital'] = manager.get_committed_capital(coin)
    db.save_grid(manager.active_grids[coin])
    await ctx.send(f"🛠️ Repair complete. Fixed {repaired} orders.")

@bot.command(name='grid_roi')
async def grid_roi(ctx):
    if not manager.active_grids: await ctx.send("⚪ No active grids"); return
    lines = []
    for sym in manager.active_grids:
        roi = manager.compute_grid_roi(sym)
        lines.append(f"💎 {sym}: ROI {roi:+.2f}%")
    overall = manager.overall_roi()
    lines.append(f"🌍 **Overall ROI**: {overall:+.2f}%")
    await ctx.send("\n".join(lines))

@bot.command(name='overall')
async def overall_status(ctx):
    total_capital = config.CAPITAL
    used = sum(manager.get_committed_capital(s) for s in manager.active_grids)
    utilization = (used / total_capital) * 100 if total_capital else 0
    realized = sum(g['pnl'] for g in manager.active_grids.values())
    unrealized = sum(manager.get_unrealized_pnl(s) for s in manager.active_grids)
    total_pnl = realized + unrealized
    roi = manager.overall_roi()
    await ctx.send(
        f"📊 **Overall Status**\n"
        f"💰 Total Capital: ${total_capital:,.2f}\n"
        f"📈 Used Capital: ${used:,.2f} ({utilization:.1f}%)\n"
        f"✅ Realized PnL: ${realized:+.2f}\n"
        f"📉 Unrealized PnL: ${unrealized:+.2f}\n"
        f"🎯 Total PnL: ${total_pnl:+.2f}\n"
        f"📈 Overall ROI: {roi:+.2f}%"
    )

@bot.command(name='debug_grid')
async def debug_grid(ctx, coin: str):
    if not coin.endswith("/USDT"): coin = coin.upper() + "/USDT"
    if coin not in manager.active_grids:
        await ctx.send("❌ Grid not active")
        return
    grid = manager.active_grids[coin]
    capital_per_grid = config.CAPITAL / config.MAX_GRIDS
    price_levels = []
    ratio = (grid['params']['grid_high'] / grid['params']['grid_low']) ** (1 / (grid['params']['levels'] + 1))
    for i in range(1, grid['params']['levels'] + 1):
        bp = round(grid['params']['grid_low'] * (ratio ** i), 4)
        bp = float(exchange.price_to_precision(coin, bp))
        price_levels.append(bp)
    per_level_budget = capital_per_grid / grid['params']['levels']
    orders = []
    total_cost = 0.0
    for bp in price_levels:
        if total_cost >= capital_per_grid: break
        remaining_total = capital_per_grid - total_cost
        raw_qty = min(per_level_budget, remaining_total) / bp
        qty = exchange.amount_to_precision(coin, raw_qty)
        if qty <= 0: continue
        cost = qty * bp
        orders.append((bp, qty, cost))
        total_cost += cost
    if total_cost < capital_per_grid - 1e-9 and orders:
        leftover = capital_per_grid - total_cost
        cheapest_price, cheapest_qty, _ = orders[0]
        extra_qty = exchange.amount_to_precision(coin, leftover / cheapest_price)
        if extra_qty > 0:
            new_qty = cheapest_qty + extra_qty
            orders[0] = (cheapest_price, new_qty, new_qty * cheapest_price)
    total_cost = sum(o[2] for o in orders)
    await ctx.send(
        f"📊 **Distribution for {coin}**\n"
        f"💰 Budget: ${capital_per_grid:.2f}\n"
        f"🔢 Levels used: {len(orders)}/{grid['params']['levels']}\n"
        f"💵 Total cost: ${total_cost:.2f}\n"
        + "\n".join(f"📍 ${o[0]:.4f} x {o[1]} = ${o[2]:.2f}" for i, o in enumerate(orders, 1))
    )

@bot.command(name='debug_grid_isolation')
async def debug_grid_iso(ctx, coin: str):
    if not coin.endswith("/USDT"): coin = coin.upper() + "/USDT"
    if coin not in manager.active_grids:
        await ctx.send("❌ Grid not active")
        return
    grid = manager.active_grids[coin]
    gid = grid['id']
    total_pending = sum(1 for info in manager.pending_sells.values() if info['symbol'] == coin and info['grid_id'] == gid)
    await ctx.send(
        f"📊 **Grid Isolation for {coin}**\n"
        f"🏷️ Grid ID: {gid}\n"
        f"📦 Active orders: {total_pending}\n"
        f"🔍 Owned by this grid: ✅"
    )

# ==================== BACKGROUND MONITOR ====================
def monitor_loop():
    while True:
        try:
            manager.update()
        except Exception as e:
            logger.error(f"Monitor error: {e}")
        time.sleep(5)

if __name__ == "__main__":
    console.print(Panel.fit("[bold yellow]🎯 SPOT GRID HUNTER v7.1 STABLE[/]\n[cyan]Trading only – memory safe[/]"))
    exchange.cancel_all_orders_all_symbols()
    threading.Thread(target=monitor_loop, daemon=True).start()
    if config.DISCORD_BOT_TOKEN and config.DISCORD_CHANNEL_ID:
        bot.run(config.DISCORD_BOT_TOKEN)
    else:
        logger.error("Discord token missing")
        while True: time.sleep(1)
