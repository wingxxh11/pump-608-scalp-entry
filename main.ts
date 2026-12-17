// Pump.fun 6-hour paper-trading sprint bot.
//
// The shape of a new pump.fun coin is hostile to early buyers: the launch
// bundle buys first and sells into whoever follows, so this bot refuses to
// look at a coin until that opening wave has had time to pass. What it
// wants after the wait is a coin with real SOL depth in the curve (so our
// own exit is a ripple, not the whole market), lifetime buy flow clearly
// ahead of sell flow, and a price already well off its launch level but
// short of a vertical chase. Each coin gets at most one position, sized as
// a small fraction of its real reserve and never above the harness cap.
//
// Exits are mechanical and decided before entry: a hard stop, a fixed
// take-profit, a trailing exit once a trade has run far enough to protect,
// and a patience timer that leaves trades which never follow through.
//
// The guardrail needs round trips on at least 20 distinct coins inside six
// hours, so late in the window the flow filter relaxes in steps when the
// distinct-coin pace projects short. Depth is never relaxed: a thin curve
// is where paper profits go to die.
//
// Everything is a pure function of the event stream: no clock, no random
// source, no network. Paper money only; nothing here can place a real trade.

import { readFileSync } from 'node:fs';
import { runBot } from './vendor/makefun-bot.ts';
import type { OrderInput } from './vendor/makefun-bot.ts';

// Trial knobs sit in params.json so local replays can sweep them; the
// committed file is the shipped configuration measured on the dev window.
// A missing or unreadable file falls back to the defaults written here.
let params: Record<string, unknown> = {};
try {
  params = JSON.parse(readFileSync(new URL('./params.json', import.meta.url), 'utf8'));
} catch {
  params = {};
}
const knob = (name: string, fallback: number): number => {
  const value = Number(params[name]);
  return params[name] !== undefined && Number.isFinite(value) ? value : fallback;
};

const MODE = typeof params.MODE === 'string' ? params.MODE : 'momentum';
const MIN_AGE_SLOTS = knob('MIN_AGE', 100);
const MIN_REAL_SOL = knob('MIN_REAL', 16);
const MIN_BUY_SHARE = knob('MIN_SHARE', 0.7);
const MOM_LO = knob('MOM_LO', 1.5);
const MOM_HI = knob('MOM_HI', 6.0);
// Stake sits at the harness cap (1% of real reserve): the prize race pays
// only the top ten with net PnL above zero, so for the same trade set a
// larger stake scales a winning window up and a losing window is already
// ineligible either way. Measured on the dev replay 2026-12-17, moving
// 0.0095 -> 0.01 kept the identical 67 round trips and lifted net PnL
// +1.2131 -> +1.2768 SOL with fee-doubled PnL and leave-one-out floors
// rising too; 0.011 graded identical, so the cap binds and this is a
// plateau, not a tuned spike.
const STAKE_FRAC = knob('STAKE_FRAC', 0.01);
// Exit levels are plateau centres from the dev replay, not the single
// best cell: stops from 0.80 to 0.86 all cleared +1.20 SOL with the
// top-3 coins removed still positive, so 0.84 ships; take-profit 1.18
// beat both 1.14 and 1.30 on profit, fee-doubling and drawdown at once.
const STOP_RATIO = knob('STOP', 0.84);
const TAKE_RATIO = knob('TAKE', 1.18);
const TRAIL_ARM = knob('TRAIL_ARM', 1.15);
const TRAIL_DROP = knob('TRAIL_DROP', 0.75);
const CONFIRM_SLOTS = knob('CONFIRM', 450);
const CONFIRM_RATIO = knob('CONFIRM_RATIO', 1.05);
const MAX_OPEN = knob('MAX_OPEN', 5);
const DIP_PEAK = knob('DIP_PEAK', 2.2);
const DIP_LO = knob('DIP_LO', 0.5);
const DIP_HI = knob('DIP_HI', 0.78);
const FLOW_SHARE = knob('FLOW_SHARE', 0.55);
const FLOW_WINDOW = knob('FLOW_WINDOW', 24);
const PACE_START = knob('PACE_START', 26000);
const PACE_SHARE = knob('PACE_SHARE', 0.62);
const WINDOW_SLOTS = 54000; // six hours at roughly 0.4s per slot
const SLIPPAGE_BPS = 10000;

interface CoinWatch {
  launchPrice: number;
  peakPrice: number;
  buySol: number;
  sellSol: number;
  recent: boolean[]; // last trades, true = buy
  bought: boolean;
  entrySlot: number;
  peakRatio: number;
  selling: boolean;
}

const watch = new Map<string, CoinWatch>();
const tradedCoins = new Set<string>();
let firstSlot = -1;

function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken === 0n) return 0;
  return Number(virtualQuote) / Number(virtualToken);
}

function buyShareOf(coin: CoinWatch): number {
  const total = coin.buySol + coin.sellSol;
  return total > 0 ? coin.buySol / total : 0;
}

function recentShareOf(coin: CoinWatch): number {
  if (coin.recent.length === 0) return 0;
  let buys = 0;
  for (const isBuy of coin.recent) if (isBuy) buys += 1;
  return buys / coin.recent.length;
}

// The flow bar drops in steps late in the window, but only when the
// distinct-coin pace would otherwise miss the 20-coin guardrail.
function shareBar(elapsed: number): number {
  if (elapsed < PACE_START) return MIN_BUY_SHARE;
  // One measured step down, not a slide: each extra relaxation tier tried
  // on the dev replay flooded the book with late low-flow coins whose
  // losses ate the carriers. The step exists only as guardrail insurance
  // for a quieter final window.
  const projected = (tradedCoins.size * WINDOW_SLOTS) / Math.max(elapsed, 1);
  if (projected >= 30) return MIN_BUY_SHARE;
  return Math.min(MIN_BUY_SHARE, PACE_SHARE);
}

function entrySignal(coin: CoinWatch, price: number, elapsed: number): boolean {
  const momentum = coin.launchPrice > 0 ? price / coin.launchPrice : 0;
  if (MODE === 'dip') {
    const peakMultiple = coin.launchPrice > 0 ? coin.peakPrice / coin.launchPrice : 0;
    const pullback = coin.peakPrice > 0 ? price / coin.peakPrice : 0;
    return peakMultiple >= DIP_PEAK && pullback >= DIP_LO && pullback <= DIP_HI;
  }
  if (momentum < MOM_LO || momentum > MOM_HI) return false;
  if (buyShareOf(coin) < shareBar(elapsed)) return false;
  if (MODE === 'flow' && recentShareOf(coin) < FLOW_SHARE) return false;
  return true;
}

await runBot({
  onBatch(state, batch) {
    if (firstSlot < 0) firstSlot = batch.slot;
    const elapsed = batch.slot - firstSlot;
    const orders: OrderInput[] = [];

    // Fold this batch into the per-coin watch table first, so entry and
    // exit decisions below all read the same freshest picture.
    for (const event of batch.events) {
      if (event.event === 'CreateEvent') {
        if (!watch.has(event.mint)) {
          const launch = priceOf(
            BigInt(event.virtual_quote_reserves),
            BigInt(event.virtual_token_reserves),
          );
          watch.set(event.mint, {
            launchPrice: launch,
            peakPrice: launch,
            buySol: 0,
            sellSol: 0,
            recent: [],
            bought: false,
            entrySlot: -1,
            peakRatio: 1,
            selling: false,
          });
        }
      } else if (event.event === 'TradeEvent') {
        const coin = watch.get(event.mint);
        if (!coin) continue;
        const sol = Number(BigInt(event.quote_amount)) / 1e9;
        if (event.is_buy) coin.buySol += sol;
        else coin.sellSol += sol;
        coin.recent.push(event.is_buy);
        if (coin.recent.length > FLOW_WINDOW) coin.recent.shift();
        const price = priceOf(
          BigInt(event.virtual_quote_reserves),
          BigInt(event.virtual_token_reserves),
        );
        if (price > coin.peakPrice) coin.peakPrice = price;
      }
    }

    // Exits before entries: freeing a slot this batch lets a fresh signal
    // use it, and a stop should never wait behind a new buy.
    for (const [mint, holding] of state.positions) {
      const coin = watch.get(mint);
      const curve = state.curves.get(mint);
      if (!coin || !curve || curve.complete || coin.selling) continue;
      if (coin.entrySlot < 0) coin.entrySlot = batch.slot;
      const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      const value = Number(holding.token_amount) * price;
      const ratio = holding.cost_lamports > 0n ? value / Number(holding.cost_lamports) : 1;
      if (ratio > coin.peakRatio) coin.peakRatio = ratio;
      const heldSlots = batch.slot - coin.entrySlot;
      const stopHit = ratio <= STOP_RATIO;
      const takeHit = ratio >= TAKE_RATIO;
      const trailHit = coin.peakRatio >= TRAIL_ARM && ratio <= coin.peakRatio * TRAIL_DROP;
      const staleHit = heldSlots >= CONFIRM_SLOTS && ratio < CONFIRM_RATIO;
      if (stopHit || takeHit || trailHit || staleHit) {
        orders.push({
          side: 'sell',
          mint,
          token_amount: holding.token_amount,
          max_slippage_bps: SLIPPAGE_BPS,
        });
        coin.selling = true;
      }
    }

    // Entries: one position per coin, ever, sized off real reserve depth.
    let slots = Math.min(MAX_OPEN, state.hello.caps.max_open_positions)
      - state.committedPositionCount();
    let free = state.freeCashLamports();
    const txFee = state.txFeeLamports();
    for (const event of batch.events) {
      if (orders.length >= state.hello.caps.max_orders_per_batch) break;
      if (slots <= 0) break;
      if (event.event !== 'TradeEvent') continue;
      const coin = watch.get(event.mint);
      const curve = state.curves.get(event.mint);
      if (!coin || !curve || curve.complete || coin.bought) continue;
      if (state.positions.has(event.mint)) continue;
      const created = curve.created_slot;
      if (created === null || batch.slot - created < MIN_AGE_SLOTS) continue;
      const realSol = Number(curve.real_quote_reserves) / 1e9;
      if (realSol < MIN_REAL_SOL) continue;
      const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      if (!entrySignal(coin, price, elapsed)) continue;
      const cap = state.maxBuyLamports(event.mint);
      const wanted = BigInt(Math.floor(realSol * STAKE_FRAC * 1e9));
      const amount = wanted < cap ? wanted : cap;
      if (amount < 10_000_000n) continue; // guardrail round-trip floor 0.01 SOL
      if (free < amount + txFee) continue;
      orders.push({
        side: 'buy',
        mint: event.mint,
        quote_lamports: amount,
        max_slippage_bps: SLIPPAGE_BPS,
      });
      coin.bought = true;
      tradedCoins.add(event.mint);
      free -= amount + txFee;
      slots -= 1;
    }
    return orders;
  },
});
