// Pure-pressure launch bot for the pump.fun 6-hour paper sprint.
//
// Idea, in one clause: only buy a young coin while its tape is one-sided --
// at least ten distinct buyers, at least 6 SOL of net inflow in the last
// 60 slots, and not a single sell in that window -- then leave mechanically
// at +20%, -6%, or after 800 slots, whichever comes first.
// Most pump.fun coins decay, and most apparent "momentum" is already the
// top; the one tape shape that kept paying in the dev window was a launch
// with broad, sell-free buying still in progress. The filter is therefore
// deliberately rare and strict, position size is a small fraction of each
// curve's real reserve, and a tiny pace rule guarantees the 20-coin
// round-trip guardrail in a quiet final window without letting the
// qualifier trades dominate the result.
//
// Deterministic: no clock, no environment, no Math.random. Every decision
// is a function of the hello/batch stream alone (hello, batch, orders, slot).

import { runBot } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const LAMPORTS = 1_000_000_000;

// ---- pure-pressure entry filter -------------------------------------------
const TAPE_SLOTS = 60; // rolling window for the one-sided tape test
const MIN_DISTINCT_BUYERS = 10; // breadth: many wallets, not one whale
const MIN_NET_INFLOW_SOL = 6; // net SOL bought inside the window
const MAX_SELL_TRADES = 0; // sell-free tape only
const MAX_TRADES_AT_ENTRY = 30; // young coin, launch still forming
const MIN_TRADES_AT_ENTRY = 5;
const MIN_REAL_SOL = 5; // curve has real depth; our capped order matters
const MAX_REAL_SOL = 85;

// ---- sizing ---------------------------------------------------------------
// At most 0.85% of the curve's real reserve per order (harness cap: 1% of
// real reserve per reply), never more than 0.35 SOL, so five open positions
// still leave most of the 10 SOL in cash.
const SIZE_BPS_OF_RESERVE = 85;
const MAX_POSITION_SOL = 0.35;
const MIN_POSITION_SOL = 0.03;
const BUY_SLIPPAGE_BPS = 300; // reject fills that already ran away from us
const SELL_SLIPPAGE_BPS = 1500;

// ---- exits ----------------------------------------------------------------
const TAKE_PROFIT = 0.2; // +20% mark vs all-in entry cost
const STOP_LOSS = -0.06; // -6%: one-sided tape broke, leave
const TIME_STOP_SLOTS = 800; // ~5 minutes at ~0.4s/slot
const STALE_SLOTS = 700; // no trades at all: leave
const COOLDOWN_SLOTS = 900; // no re-entry into the same mint right after exit

// ---- qualification pace ---------------------------------------------------
// Guardrail: round trips of >= 0.01 SOL on at least 20 coins. The strict
// filter alone may be too rare in a quiet 6-hour final, so late in the
// window, if distinct coins traded is still short, take tiny liquidity
// round trips (0.03 SOL) on active curves alongside the main strategy.
const PACE_FORCE_SLOT = 40_000; // elapsed slots since the first batch
const PACE_TARGET_COINS = 20;
const FORCED_SIZE_SOL = 0.03;
const FORCED_HOLD_SLOTS = 150;

interface TapePoint {
  slot: number;
  buySol: number;
  sellSol: number;
  buyer: string | null;
}

interface MintView {
  firstSlot: number;
  lastTradeSlot: number;
  trades: number;
  tape: TapePoint[];
}

interface HeldView {
  entrySlot: number;
  forced: boolean;
}

const views = new Map<string, MintView>();
const held = new Map<string, HeldView>();
const cooldownUntil = new Map<string, number>();
const boughtMints = new Set<string>();
const roundTripped = new Set<string>();
let firstSlot = -1;

function viewFor(mint: string, slot: number): MintView {
  let v = views.get(mint);
  if (!v) {
    v = { firstSlot: slot, lastTradeSlot: slot, trades: 0, tape: [] };
    views.set(mint, v);
  }
  return v;
}

function ingest(batch: Batch): Set<string> {
  const touched = new Set<string>();
  for (const e of batch.events) {
    if (e.event === 'CreateEvent') {
      viewFor(e.mint, e.slot);
    } else if (e.event === 'TradeEvent') {
      const v = viewFor(e.mint, e.slot);
      const sol = Number(BigInt(e.quote_amount)) / LAMPORTS;
      v.trades += 1;
      v.lastTradeSlot = e.slot;
      v.tape.push({
        slot: e.slot,
        buySol: e.is_buy ? sol : 0,
        sellSol: e.is_buy ? 0 : sol,
        buyer: e.is_buy ? e.user : null,
      });
      const cutoff = e.slot - TAPE_SLOTS * 2;
      while (v.tape.length > 0 && v.tape[0].slot < cutoff) v.tape.shift();
      touched.add(e.mint);
    }
  }
  for (const f of batch.fills) {
    if (f.status === 'filled' && f.side === 'buy') boughtMints.add(f.mint);
    if (f.status === 'filled' && f.side === 'sell' && boughtMints.has(f.mint)) {
      roundTripped.add(f.mint);
    }
  }
  return touched;
}

interface TapeStats {
  netInflowSol: number;
  distinctBuyers: number;
  sellTrades: number;
  volumeSol: number;
}

function tapeStats(v: MintView, slot: number): TapeStats {
  let buySol = 0;
  let sellSol = 0;
  let sellTrades = 0;
  const buyers = new Set<string>();
  for (const p of v.tape) {
    if (p.slot < slot - TAPE_SLOTS) continue;
    buySol += p.buySol;
    sellSol += p.sellSol;
    if (p.sellSol > 0) sellTrades += 1;
    if (p.buyer) buyers.add(p.buyer);
  }
  return {
    netInflowSol: buySol - sellSol,
    distinctBuyers: buyers.size,
    sellTrades,
    volumeSol: buySol + sellSol,
  };
}

function hasPending(state: BotState, mint: string): boolean {
  for (const p of state.pending.values()) if (p.order.mint === mint) return true;
  return false;
}

function checkExits(state: BotState, orders: OrderInput[]): void {
  for (const [mint, pos] of state.positions) {
    const curve = state.curves.get(mint);
    if (!curve || curve.complete || hasPending(state, mint)) continue;
    const h = held.get(mint) ?? { entrySlot: state.slot, forced: false };
    held.set(mint, h);
    if (curve.virtual_token_reserves <= 0n || pos.token_amount <= 0n) continue;
    const mark = Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
    const entryPrice = Number(pos.cost_lamports) / Number(pos.token_amount);
    if (mark <= 0 || entryPrice <= 0) continue;
    const pnl = mark / entryPrice - 1;
    const age = state.slot - h.entrySlot;
    const v = views.get(mint);
    const stale = v !== undefined && state.slot - v.lastTradeSlot >= STALE_SLOTS;
    if (
      pnl >= TAKE_PROFIT ||
      pnl <= STOP_LOSS ||
      age >= TIME_STOP_SLOTS ||
      stale ||
      (h.forced && age >= FORCED_HOLD_SLOTS)
    ) {
      orders.push({
        side: 'sell',
        mint,
        token_amount: pos.token_amount,
        max_slippage_bps: SELL_SLIPPAGE_BPS,
      });
      cooldownUntil.set(mint, state.slot + COOLDOWN_SLOTS);
      held.delete(mint);
    }
  }
}

interface Candidate {
  mint: string;
  score: number;
  sizeSol: number;
  forced: boolean;
}

function findCandidates(state: BotState, touched: Set<string>): Candidate[] {
  const elapsed = firstSlot < 0 ? 0 : state.slot - firstSlot;
  const distinct = new Set([...roundTripped, ...boughtMints]).size;
  const paceShort = elapsed >= PACE_FORCE_SLOT && distinct < PACE_TARGET_COINS;
  const forcedOpen = [...held.values()].some((h) => h.forced);

  const out: Candidate[] = [];
  for (const mint of touched) {
    if (state.positions.has(mint) || hasPending(state, mint)) continue;
    if ((cooldownUntil.get(mint) ?? -1) > state.slot) continue;
    const curve = state.curves.get(mint);
    const v = views.get(mint);
    if (!curve || !v || curve.complete) continue;
    const realSol = Number(curve.real_quote_reserves) / LAMPORTS;
    const stats = tapeStats(v, state.slot);

    const purePressure =
      v.trades >= MIN_TRADES_AT_ENTRY &&
      v.trades <= MAX_TRADES_AT_ENTRY &&
      realSol >= MIN_REAL_SOL &&
      realSol <= MAX_REAL_SOL &&
      stats.distinctBuyers >= MIN_DISTINCT_BUYERS &&
      stats.netInflowSol >= MIN_NET_INFLOW_SOL &&
      stats.sellTrades <= MAX_SELL_TRADES;
    if (purePressure) {
      const sizeSol = Math.min(MAX_POSITION_SOL, (realSol * SIZE_BPS_OF_RESERVE) / 10_000);
      if (sizeSol >= MIN_POSITION_SOL) {
        // Rank by breadth-weighted inflow: the most one-sided tape first.
        const score = stats.netInflowSol * Math.min(stats.distinctBuyers, 25);
        out.push({ mint, score, sizeSol, forced: false });
      }
      continue;
    }

    // Pace qualifier: one tiny liquidity round trip at a time, only on a
    // curve with real depth and a live tape, only on a coin not yet traded.
    if (
      paceShort &&
      !forcedOpen &&
      !boughtMints.has(mint) &&
      realSol >= 12 &&
      v.trades >= 20 &&
      stats.volumeSol >= 1
    ) {
      out.push({ mint, score: -1, sizeSol: FORCED_SIZE_SOL, forced: true });
    }
  }
  out.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
  return out;
}

await runBot({
  onHello(state) {
    console.error(
      `hello: capital=${state.hello.capital.lamports} caps=${JSON.stringify(state.hello.caps)}`,
    );
  },
  onBatch(state, batch) {
    if (firstSlot < 0) firstSlot = batch.slot;
    const touched = ingest(batch);
    const orders: OrderInput[] = [];

    checkExits(state, orders);

    const slotsFree = state.hello.caps.max_open_positions - state.committedPositionCount();
    if (slotsFree > 0) {
      let budget = Number(state.freeCashLamports()) / LAMPORTS - 0.5;
      let buys = 0;
      for (const c of findCandidates(state, touched)) {
        if (buys >= slotsFree) break;
        if (orders.length >= state.hello.caps.max_orders_per_batch) break;
        if (c.sizeSol > budget) continue;
        const lamports = BigInt(Math.floor(c.sizeSol * LAMPORTS));
        if (lamports <= 0n || lamports > state.maxBuyLamports(c.mint)) continue;
        orders.push({
          side: 'buy',
          mint: c.mint,
          quote_lamports: lamports,
          max_slippage_bps: BUY_SLIPPAGE_BPS,
        });
        held.set(c.mint, { entrySlot: state.slot, forced: c.forced });
        budget -= c.sizeSol;
        buys += 1;
      }
    }
    return orders;
  },
  onDone(state, done) {
    console.error(
      `done: reason=${done.reason} cash=${state.cash} roundTripped=${roundTripped.size} bought=${boughtMints.size}`,
    );
  },
});
