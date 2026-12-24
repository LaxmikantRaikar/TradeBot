# Short-side intraday trading bot for NSE equity, built on the Kite Connect API.
#
# Strategy
#   Signal    : a closed candle whose LOW is above the EMA triggers a SHORT at that candle's
#               low, with the stop at that candle's high (minimum risk 1 point). Quantity
#               is sized so a stop-out loses about MAX_LOSS / MAX_TRADES.
#   Breakeven : Breakeven Track Candle (BTC) - see update_breakeven_track_candle().
#   Trailing  : Trailing Track Candle (TTC) on 5-minute candles - see
#               update_trailing_track_candle().
#   Exits     : stop / trailing target hit, or forced square-off at EXIT_TIME (15:00).
#   Limits    : the bot stops for the day after MAX_TRADES losing trades. (The daily
#               MAX_LOSS stop is not enabled in this file; MAX_LOSS only sizes each trade.)
#
# Every trade event is appended to trades_short.csv.
# Order-placement calls are commented out; enable them only after testing.
# Use at your own risk - the author is not responsible for any financial loss.
# in this version replaced close price with OHLC4 for EMA calculation to reduce lag and improve signal accuracy.

import pandas as pd
import threading
import time as tme
import csv
import os
import re
from datetime import datetime, timedelta, time
from kiteconnect import KiteTicker, KiteConnect


# ======================
# LOGGER / CREDENTIALS
# ======================

FILE = "trades_short.csv"


def init_log():
	if os.path.exists(FILE):
		return

 
	with open(FILE, "w", newline="") as f:
		writer = csv.writer(f)
		writer.writerow([
			"time",
			
			"side",
			"entry",
			"stop", 
			"target",
			"qty",
			"exit",
			"pnl"
		])


def log_trade(row):
	with open(FILE, "a", newline="") as f:
		writer = csv.writer(f)
		writer.writerow(row)


def load_creds():
	creds = {}

	with open("cred.inf", "r") as f:
		for line in f:
			line = line.strip()

			if "=" in line:
				k, v = line.split("=", 1)
				creds[k.strip()] = v.strip()

	return creds


# ======================
# DATA
# ======================

def get_kite():
	creds = load_creds()

	kite = KiteConnect(api_key=creds["API_KEY"])
	kite.timeout = 20
	token_path = os.path.join(os.path.dirname(__file__), "access_token.txt")

	with open(token_path, "r") as f:
		access_token = f.read().strip()

	kite.set_access_token(access_token)

	return kite


def get_token(kite):
	instruments = kite.instruments("NSE")

	for ins in instruments:
		if ins["tradingsymbol"] == SYM:
			return ins["instrument_token"]

	raise Exception("Instrument not found")


init_log()

# ======================
# CONFIG
# ======================

EMA_PERIOD = 5
MAX_TRADES = 4
MAX_LOSS = -400
SYM = "HINDUNILVR"
TIMEFRAME = "minute"   # "minute", "3minute", "5minute", "10minute", "15minute", "30minute", "60minute"

MAX_LOSS_PER_TRADE = abs(MAX_LOSS) / MAX_TRADES

# No signals before START_TIME. At EXIT_TIME every open trade is squared off,
# any pending signal is cancelled and the bot stops for the day.
START_TIME = time(9, 30)
EXIT_TIME = time(15, 0)

# NSE cash market opens at 09:15:00. Kite's intraday candle boundaries are
# anchored to this time, not to midnight.
MARKET_OPEN = time(9, 15, 0)

# Seconds to wait after a candle boundary before fetching historical_data(),
# so Kite has time to publish the closed candle.
CLOSE_PUBLISH_BUFFER = 3


def get_candle_seconds(timeframe):
	"""Kite interval string -> candle duration in seconds (intraday intervals only)."""

	if timeframe == "minute":
		return 60

	match = re.fullmatch(r"(\d+)minute", timeframe)

	if match:
		return int(match.group(1)) * 60

	raise ValueError(
		f"Unsupported TIMEFRAME for this bot: '{timeframe}'. "
		f"Use one of: minute, 3minute, 5minute, 10minute, 15minute, 30minute, 60minute."
	)


CANDLE_SECONDS = get_candle_seconds(TIMEFRAME)

# Candle size used only for the post-breakeven trailing target (TTC) logic.
TRAIL_TIMEFRAME = "5minute"
TRAIL_CANDLE_SECONDS = get_candle_seconds(TRAIL_TIMEFRAME)

# A SHORT signal must be confirmed (LTP below entry) within CONFIRM_TIMEOUT
# seconds, i.e. before its own candle ends.
BUFFER_SECONDS = 2
CONFIRM_TIMEOUT = CANDLE_SECONDS - BUFFER_SECONDS


def seconds_until_next_candle_close(now=None):
	"""Seconds to sleep until CLOSE_PUBLISH_BUFFER after the next candle boundary (anchored to MARKET_OPEN)."""

	if now is None:
		now = datetime.now()

	market_open_dt = now.replace(
		hour=MARKET_OPEN.hour,
		minute=MARKET_OPEN.minute,
		second=MARKET_OPEN.second,
		microsecond=0
	)

	seconds_since_open = (now - market_open_dt).total_seconds()

	if seconds_since_open < 0:
		seconds_since_open = 0

	remainder = seconds_since_open % CANDLE_SECONDS

	if remainder == 0:
		return CLOSE_PUBLISH_BUFFER

	return (CANDLE_SECONDS - remainder) + CLOSE_PUBLISH_BUFFER


def get_closed_candles(df, candle_seconds=None):
	"""
	Drop the still-forming candle. historical_data() returns the live candle as
	its last row, so keep only candles whose full period has elapsed.
	candle_seconds defaults to CANDLE_SECONDS.
	"""

	if df.empty:
		return df

	if candle_seconds is None:
		candle_seconds = CANDLE_SECONDS

	candle_span = timedelta(seconds=candle_seconds)

	tz = df["date"].dt.tz

	now_ts = pd.Timestamp.now(tz=tz) if tz is not None else pd.Timestamp.now()

	return df[df["date"] + candle_span <= now_ts]


# ======================
# GLOBALS
# ======================

kite = get_kite()
token = get_token(kite)

position = None            # None / "SHORT" (signal armed) / "SHORT_CONFIRMED" (trade open)

entry = None
stop = None
qty = None

live_pnl = 0
loss_trades = 0

ltp = None
signal_time = None
breakeven_reached = False

# Breakeven Track Candle (BTC): decides when the stop moves to breakeven.
alert_candle_high = None   # high of the signal candle (set at entry)
btc_high = None
btc_low = None
btc_confirmed = False
last_btc_candle_time = None

# Trailing target: after breakeven, a Trailing Track Candle (TTC) is tracked on
# TRAIL_TIMEFRAME candles with the same confirmation logic as the BTC. Once a
# TTC is confirmed and LTP then breaks below its low, trailing_target is set to
# post_ttc_high (highest high of the closed 5-min candles after the TTC candle).
# The trade exits the instant LTP rises back to trailing_target.
trailing_active = False    # True once breakeven has been reached for this trade
breakeven_time = None      # only candles closing after this are eligible for the TTC
ttc_high = None
ttc_low = None
ttc_confirmed = False
last_ttc_candle_time = None
trailing_target = None     # tightened exit level; None until a TTC triggers
ttc_candle_time = None     # start time of the candle currently held as the TTC
post_ttc_high = None       # highest high among closed 5-min candles after the TTC candle

state_lock = threading.Lock()


# ======================
# WEBSOCKET
# ======================

kws = KiteTicker(kite.api_key, kite.access_token)


def on_ticks(ws, ticks):
	global ltp

	if ticks:
		ltp = ticks[0]["last_price"]


def on_connect(ws, response):
	print("WebSocket Connected")

	ws.subscribe([token])
	ws.set_mode(ws.MODE_LTP, [token])


kws.on_ticks = on_ticks
kws.on_connect = on_connect


def start_ws():
	kws.connect(threaded=True)


# ======================
# TRADE MANAGEMENT
# ======================

def reset_trade_state():
	"""Clear BTC / TTC / trailing state. Caller must hold state_lock."""
	global breakeven_reached, btc_high, btc_low, btc_confirmed, last_btc_candle_time
	global trailing_active, breakeven_time, trailing_target
	global ttc_high, ttc_low, ttc_confirmed, last_ttc_candle_time, ttc_candle_time, post_ttc_high

	breakeven_reached = False
	btc_high = None
	btc_low = None
	btc_confirmed = False
	last_btc_candle_time = None
	trailing_active = False
	breakeven_time = None
	ttc_high = None
	ttc_low = None
	ttc_confirmed = False
	last_ttc_candle_time = None
	trailing_target = None
	ttc_candle_time = None
	post_ttc_high = None


def close_trade(exit_reason, exit_price, exit_level=None):
	"""Book the exit of the open trade, log it and reset all trade state. Caller must hold state_lock."""
	global position, signal_time, live_pnl, loss_trades

	pnl = (entry - exit_price) * qty
	live_pnl += pnl

	print(
		datetime.now(),
		exit_reason,
		"Exit:", round(exit_price, 2),
		"Exit Level:", round(exit_level, 2) if exit_level is not None else "-",
		"PnL:", round(pnl, 2),
		"Total:", round(live_pnl, 2),
		"\n====================\n"
	)

	log_trade([
		datetime.now(),
		exit_reason,
		"Exit:",
		exit_price,
		"PnL:",
		round(pnl, 2),
		"Total:",
		round(live_pnl, 2)
	])

	# order_id = kite.place_order(
	#     variety=kite.VARIETY_REGULAR,
	#     exchange=kite.EXCHANGE_NSE,
	#     tradingsymbol=SYM,
	#     transaction_type=kite.TRANSACTION_TYPE_BUY,
	#     quantity=qty,
	#     product=kite.PRODUCT_MIS, 
	#     order_type=kite.ORDER_TYPE_MARKET,
	#     market_protection=-1
	# )

	# A stop-out before breakeven counts as a losing trade.
	if not breakeven_reached and exit_reason == "STOP LOSS HIT":
		loss_trades += 1

	position = None
	signal_time = None
	reset_trade_state()


def square_off_all():
	"""
	End-of-day exit: cancel an unconfirmed signal and close any open trade at LTP.
	Safe to call repeatedly (no-op when flat).
	"""
	global position, signal_time

	with state_lock:

		if position == "SHORT":
			# Signal never confirmed, so no order was placed - just drop it.
			print(datetime.now(), "EXIT TIME: pending SHORT signal cancelled")
			position = None
			signal_time = None
			reset_trade_state()

		elif position == "SHORT_CONFIRMED":
			# Fall back to entry only if no tick has ever been received.
			exit_price = ltp if ltp is not None else entry
			close_trade(f"EXIT TIME {EXIT_TIME:%H:%M} SQUARE-OFF", exit_price)


def monitor_trade():
	"""Tick-driven trade supervisor; runs in its own thread and polls LTP every 0.1 s."""
	global position, signal_time, stop, breakeven_reached, breakeven_time
	global trailing_active, trailing_target, last_ttc_candle_time
	global ttc_high, ttc_low, ttc_confirmed, ttc_candle_time, post_ttc_high

	while True:

		if datetime.now().time() >= EXIT_TIME:
			square_off_all()
			return

		# Signal armed but price never broke above entry within the candle.
		if position == "SHORT" and signal_time is not None:
			if (datetime.now() - signal_time).total_seconds() > CONFIRM_TIMEOUT:
				with state_lock:
					position = None
					signal_time = None
					reset_trade_state()

				tme.sleep(0.1)
				continue

		if position not in ("SHORT", "SHORT_CONFIRMED") or ltp is None:
			tme.sleep(0.1)
			continue

		with state_lock:

			# --- Breakeven trigger ---
			# Once a BTC is confirmed, watch live LTP: the moment it breaks
			# below the BTC's low, move the stop to breakeven and start
			# tracking the TTC (only candles closing after this are eligible).
			if (
				position == "SHORT_CONFIRMED"
				and btc_confirmed
				and not breakeven_reached
				and btc_low is not None
				and ltp < btc_low
				and stop > entry
			):
				stop = entry
				breakeven_reached = True

				print(
					datetime.now(),
					"STOP MOVED TO BREAKEVEN (BTC low broken)",
					round(stop, 2)
				)

				trailing_active = True
				breakeven_time = datetime.now()
				ttc_high = None
				ttc_low = None
				ttc_confirmed = False
				last_ttc_candle_time = None
				trailing_target = None
				ttc_candle_time = None
				post_ttc_high = None

			# --- Trailing target trigger ---
			# Once a TTC is confirmed, the moment LTP breaks BELOW its low
			# trailing_target is set to post_ttc_high, and the TTC search
			# restarts for a further, tighter TTC.
			if (
				position == "SHORT_CONFIRMED"
				and trailing_active
				and ttc_confirmed
				and ttc_low is not None
				and ltp < ttc_low
			):
				candidate_target = post_ttc_high if post_ttc_high is not None else ttc_high

				# Only accept a target that tightens the exit (below the stop
				# and below any earlier trailing target).
				if candidate_target < stop and (
					trailing_target is None or candidate_target < trailing_target
				):
					trailing_target = candidate_target

					print(
						datetime.now(),
						"TRAILING TARGET SET (TTC low broken)",
						round(trailing_target, 2),
						"TTC_low:", round(ttc_low, 2)
					)

				ttc_high = None
				ttc_low = None
				ttc_confirmed = False
				ttc_candle_time = None
				post_ttc_high = None

			# --- Entry confirmation ---
			if position == "SHORT" and ltp < entry:

				position = "SHORT_CONFIRMED"

				print(
					"\n====================\n",
					datetime.now(),
					"SHORT CONFIRMED",
					"Entry:",
					round(ltp, 2),
					"Stop:",
					round(stop, 2),
					"Qty:",
					round(qty, 2)
				)

				log_trade([
					datetime.now(),
					"SHORT CONFIRMED",
					"Entry:",
					round(entry, 2),
					"Stop",
					round(stop, 2)
				])

				# order_id = kite.place_order(
				#     variety=kite.VARIETY_REGULAR,
				#     exchange=kite.EXCHANGE_NSE,
				#     tradingsymbol=SYM,
				#     transaction_type=kite.TRANSACTION_TYPE_SELL,
				#     quantity=qty,
				#     product=kite.PRODUCT_MIS,
				#     order_type=kite.ORDER_TYPE_MARKET,
				#     market_protection=-1
				# )

			# --- Stop / trailing target exit ---
			# Once set, trailing_target is tighter than the breakeven stop and
			# takes priority.
			effective_exit_level = trailing_target if trailing_target is not None else stop

			if ltp >= effective_exit_level and position == "SHORT_CONFIRMED":
				exit_reason = "TRAILING TARGET HIT" if trailing_target is not None else "STOP LOSS HIT"
				close_trade(exit_reason, ltp, effective_exit_level)

		tme.sleep(0.1)


# =======================
# BREAKEVEN TRACK CANDLE (BTC)
# =======================
# - After entry, the first candle whose high is below the alert candle's high
#   becomes the BTC.
# - Every later candle (NC = Next Candle) is compared to the current BTC:
#     1. NC.low < BTC.low and NC.high < BTC.high  -> NC becomes the new BTC
#     2. NC.low > BTC.low and NC.high > BTC.high  -> BTC CONFIRMED, search stops
#     3. NC.low > BTC.low and NC.high < BTC.high  -> BTC unchanged (inside bar)
#     4. NC.low < BTC.low and NC.high > BTC.high  -> NC becomes the new BTC (outside bar)
# - Once confirmed, the breakeven move itself happens  tick-by-tick in
#   monitor_trade() when LTP breaks BTC.low.
def update_breakeven_track_candle():
	global btc_high, btc_low, btc_confirmed, last_btc_candle_time

	try:

		to_date = datetime.now()
		from_date = to_date - timedelta(days=1)

		data = kite.historical_data(token, from_date, to_date, TIMEFRAME)

		if not data:
			return

		df = get_closed_candles(pd.DataFrame(data))

		if df.empty:
			return   # latest candle hasn't closed yet

		nc = df.iloc[-1]          # most recent CLOSED candle = Next Candle
		nc_time = nc["date"]
		nc_high = nc["high"]
		nc_low = nc["low"]

		with state_lock:

			if position != "SHORT_CONFIRMED":
				return

			if btc_confirmed:
				return  # search already stopped for this trade

			if last_btc_candle_time == nc_time:
				return  # candle already processed

			last_btc_candle_time = nc_time

			# No BTC yet: first candle with high < alert high becomes the BTC
			if btc_high is None:

				if alert_candle_high is not None and nc_high < alert_candle_high:
					btc_high = nc_high
					btc_low = nc_low

				return

			if nc_low < btc_low and nc_high < btc_high:
				# condition 1: new BTC
				btc_high = nc_high
				btc_low = nc_low

			elif nc_low > btc_low and nc_high > btc_high:
				# condition 2: BTC confirmed, stop searching
				btc_confirmed = True

				print(
					datetime.now(),
					"BTC CONFIRMED",
					"BTC_high", round(btc_high, 2),
					"BTC_low", round(btc_low, 2)
				)

			elif nc_low < btc_low and nc_high > btc_high:
				# condition 4: outside bar, new BTC
				btc_high = nc_high
				btc_low = nc_low

			# condition 3 (inside bar): BTC unchanged

	except Exception as e:
		print(datetime.now(), "BTC TRACK ERROR:", e)


# =======================
# TRAILING TARGET (Trailing Track Candle - TTC)
# =======================
# Runs only after the stop has moved to breakeven (trailing_active). Uses
# TRAIL_TIMEFRAME (5-minute) candles and the same logic as the BTC, but only
# candles that CLOSE after breakeven was reached are eligible.
#
# - The first eligible closed 5-min candle seeds the TTC.
# - Every next candle (NC) is compared to the current TTC:
#     1. NC.low < TTC.low and NC.high < TTC.high  -> NC becomes the new TTC
#     2. NC.low > TTC.low and NC.high > TTC.high  -> TTC CONFIRMED: ttc_high/ttc_low
#          freeze and the search pauses. While paused, post_ttc_high is refreshed on
#          every candle close with the HIGHEST high among the closed 5-min candles
#          after the TTC candle (the confirming candle is the first of these).
#          trailing_target is set tick-by-tick in monitor_trade() once LTP breaks
#          BELOW the TTC's low, and it is set to post_ttc_high.
#     3. NC.low > TTC.low and NC.high < TTC.high  -> TTC unchanged (inside bar)
#     4. NC.low < TTC.low and NC.high > TTC.high  -> NC becomes the new TTC (outside bar)
#
# The trade exits (in monitor_trade()) the instant LTP rises back to
# trailing_target, which only ever moves DOWN (tighter), never up.
def update_trailing_track_candle():
	global ttc_high, ttc_low, ttc_confirmed, last_ttc_candle_time, ttc_candle_time, post_ttc_high

	try:

		to_date = datetime.now()
		from_date = to_date - timedelta(days=1)

		data = kite.historical_data(token, from_date, to_date, TRAIL_TIMEFRAME)

		if not data:
			return

		df = get_closed_candles(pd.DataFrame(data), TRAIL_CANDLE_SECONDS)

		if df.empty:
			return   # latest 5-min candle hasn't closed yet

		with state_lock:

			if position != "SHORT_CONFIRMED" or not trailing_active:
				return

			if breakeven_time is None:
				return

			if ttc_confirmed:
				# Search stays paused (the LTP break is handled in
				# monitor_trade), but keep refreshing the reference high.
				if ttc_candle_time is not None:
					after = df[df["date"] > ttc_candle_time]

					if not after.empty:
						post_ttc_high = after["high"].max()

				return

			# Only candles that closed AFTER breakeven was reached are eligible.
			tz = df["date"].dt.tz
			bt_ref = pd.Timestamp(breakeven_time)

			if tz is not None and bt_ref.tzinfo is None:
				bt_ref = bt_ref.tz_localize(tz)

			eligible = df[df["date"] > bt_ref]

			if eligible.empty:
				return

			nc = eligible.iloc[-1]          # most recent CLOSED, eligible candle
			nc_time = nc["date"]
			nc_high = nc["high"]
			nc_low = nc["low"]

			if last_ttc_candle_time == nc_time:
				return  # candle already processed

			last_ttc_candle_time = nc_time

			# No TTC yet: the first eligible candle seeds it
			if ttc_high is None:
				ttc_high = nc_high
				ttc_low = nc_low
				ttc_candle_time = nc_time
				ttc_confirmed = False
				return

			if nc_low < ttc_low and nc_high < ttc_high:
				# condition 1: new TTC
				ttc_high = nc_high
				ttc_low = nc_low
				ttc_candle_time = nc_time

			elif nc_low > ttc_low and nc_high > ttc_high:
				# condition 2: TTC confirmed (ttc_high/ttc_low stay frozen)
				ttc_confirmed = True

				# highest high among the closed candles after the TTC candle
				# (inside bars, if any, plus this confirming candle)
				after = df[df["date"] > ttc_candle_time]
				post_ttc_high = after["high"].max() if not after.empty else nc_high

				print(
					datetime.now(),
					"TTC CONFIRMED",
					"TTC_high", round(ttc_high, 2),
					"TTC_low", round(ttc_low, 2),
					"POST_TTC_high", round(post_ttc_high, 2)
				)

			elif nc_low < ttc_low and nc_high > ttc_high:
				# condition 4: outside bar, new TTC
				ttc_high = nc_high
				ttc_low = nc_low
				ttc_candle_time = nc_time

			# condition 3 (inside bar): TTC unchanged

	except Exception as e:
		print(datetime.now(), "TTC TRACK ERROR:", e)


# ======================
# SIGNAL GENERATION
# ======================

def evaluate_short_signal():
	global position, entry, stop, qty, signal_time, alert_candle_high

	if position is not None:
		return

	to_date = datetime.now()
	from_date = to_date - timedelta(days=1)

	data = kite.historical_data(token, from_date, to_date, TIMEFRAME)

	if not data:
		return

	df = get_closed_candles(pd.DataFrame(data))   # never use the still-forming candle

	if len(df) < EMA_PERIOD + 2:
		return

	#df["EMA"] = df["close"].ewm(span=EMA_PERIOD, adjust=False).mean()
	df["OHLC4"] = (df["open"] + df["high"] + df["low"] + df["close"]) / 4
	df["EMA"] = df["OHLC4"].ewm(span=EMA_PERIOD, adjust=False).mean()

	signal_high = df["high"].iloc[-1]
	signal_low = df["low"].iloc[-1]
	signal_ema = df["EMA"].iloc[-1]

	if signal_low > signal_ema:

		entry_price = signal_low
		stop_price = signal_high

		risk = stop_price - entry_price

		if risk <= 0:
			return

		'''if risk < 1:
			# enforce a minimum risk of 1 point
			stop_price = stop_price + (1 - risk)
			risk = stop_price - entry_price'''

		trade_qty = int(MAX_LOSS_PER_TRADE / risk)

		if trade_qty <= 0:
			return

		with state_lock:

			# Don't arm a new signal once the exit time has passed.
			if datetime.now().time() >= EXIT_TIME:
				return

			entry = entry_price
			stop = stop_price
			qty = trade_qty

			signal_time = datetime.now()

 	 			# alert candle = the signal candle that generated this trade
			alert_candle_high = signal_high
			reset_trade_state()

			position = "SHORT"
			print("SHORT SIGNAL", "entry:", entry, "stop:", stop, "qty:", qty)


# ======================
# STARTUP
# ======================

start_ws()

# Wait up to 30 s for the first tick.
start = tme.time()

while ltp is None:

	if tme.time() - start > 30:
		print("No ticks received.")
		break

	tme.sleep(1)

threading.Thread(target=monitor_trade, daemon=True).start()


# ======================
# MAIN LOOP
# ======================

while True:
	current_time = datetime.now().time()

	if current_time < START_TIME:
		tme.sleep(30)
		continue

	if current_time >= EXIT_TIME:
		square_off_all()   # safety net - monitor_trade() normally exits at EXIT_TIME already
		print(datetime.now(), f"Exit time {EXIT_TIME:%H:%M} reached - trades squared off, bot stopped")
		kws.close()
		break

	if loss_trades >= MAX_TRADES:
		print(datetime.now(), "Max Loss Trades Reached")
		break

	if position == "SHORT_CONFIRMED":
		update_breakeven_track_candle()

		if trailing_active:
			update_trailing_track_candle()

	if position is None:
		evaluate_short_signal()

	# Sleep until CLOSE_PUBLISH_BUFFER seconds after the next candle boundary
	# (anchored to MARKET_OPEN) so we only ever read closed candles.
	tme.sleep(seconds_until_next_candle_close())