// Guarded momentum sniper — original strategy for pumpfun-replay/v2.
//
// Idea: snipe fresh pump.fun curves only after real buy momentum shows up in the
// event stream (net buy volume positive, price rising off the create print), size
// small (0.02–0.05 SOL), and exit the whole position fast on take-profit,
// stop-loss, trailing stop, or time stop so every trade is a clean round trip.
// Drawdown guardrails halve stakes past -30% and halt new entries past -45%.
// A pacing rule relaxes the momentum filter late in the window until 20 round
// trips (the minimum bar) are banked. Everything is decided from state/batch
// only, with bigint cross-multiplication for every price comparison, so two
// executions produce byte-identical action logs.

import {
  type Bot,
  type BotState,
  type Batch,
  type OrderInput,
  type Pubkey,
} from './vendor/makefun-bot.ts';

// ---- parameters -----------------------------------------------------------
const BASE_STAKE = 30_000_000n; // 0.03 SOL
const MIN_STAKE = 10_000_000n; // 0.01 SOL — minimum round-trip size
const WEAK_STAKE = 20_000_000n; // 0.02 SOL
const STRONG_STAKE = 50_000_000n; // 0.05 SOL
const SLIPPAGE_BPS = 800; // moderate, never wide open
const MAX_AGE_SLOTS = 300; // strict entry window after create
const MAX_AGE_SLOTS_LATE = 1200; // relaxed window when pacing needs round trips
const TIME_STOP_SLOTS = 600; // exit a position held longer than this
const TP_NUM = 140n; // take profit at +40% (value*100 >= cost*140)
const SL_NUM = 75n; // stop loss at -25% (value*100 <= cost*75)
const TRAIL_ARM_NUM = 120n; // trailing arms at +20% peak gain
const TRAIL_DROP_NUM = 85n; // exit at -15% from peak price
const DD_HALVE_BPS = 3000n; // drawdown >30%: halve stakes
const DD_HALT_BPS = 4500n; // drawdown >45%: no new entries
const TARGET_ROUND_TRIPS = 20; // minimum bar
const STRONG_NET_BUY = 500_000_000n; // 0.5 SOL net buy volume = strong signal
const WEAK_NET_BUY = 100_000_000n; // 0.1 SOL net buy volume = weak signal floor
const LATE_SLOT_SPAN = 18_000; // slots elapsed before pacing relaxes (6h ≈ 54k slots)
const LATE_BATCHES = 2_500; // fallback pacing trigger by batch count

interface MintStats {
  createdSlot: number | null;
  firstSeenSlot: number;
  buyVol: bigint;
  sellVol: bigint;
  trades: number;
  buys: number;
  sells: number;
  createVq: bigint;
  createVt: bigint;
  lastVq: bigint;
  lastVt: bigint;
  recent: { vq: bigint; vt: bigint }[]; // last up to 5 post-trade prices
}

interface PosTrack {
  entrySlot: number;
  peakVq: bigint;
  peakVt: bigint;
}

export function createStrategy(): Bot {
  const stats = new Map<Pubkey, MintStats>();
  const posTrack = new Map<Pubkey, PosTrack>();
  const boughtBig = new Set<Pubkey>(); // mints bought with >= MIN_STAKE (filled)
  const roundTripped = new Set<Pubkey>();
  let peakEquity = 0n;
  let firstSlot = -1;
  let batchesSeen = 0;

  // Price of a curve as a fraction vq/vt; compare a/b vs c/d via cross-multiply.
  function priceGt(avq: bigint, avt: bigint, bvq: bigint, bvt: bigint): boolean {
    return avq * bvt > bvq * avt;
  }

  function equityOf(state: BotState): bigint {
    let eq = state.cash;
    for (const [mint, h] of state.positions) {
      const c = state.curves.get(mint);
      if (c !== undefined && c.virtual_token_reserves > 0n) {
        eq += (h.token_amount * c.virtual_quote_reserves) / c.virtual_token_reserves;
      } else {
        eq += h.cost_lamports;
      }
    }
    return eq;
  }

  function drawdownBps(eq: bigint): bigint {
    if (peakEquity <= 0n || eq >= peakEquity) return 0n;
    return ((peakEquity - eq) * 10_000n) / peakEquity;
  }

  function pendingSell(state: BotState, mint: Pubkey): boolean {
    for (const p of state.pending.values()) {
      if (p.order.side === 'sell' && p.order.mint === mint) return true;
    }
    return false;
  }

  function pendingBuy(state: BotState, mint: Pubkey): boolean {
    for (const p of state.pending.values()) {
      if (p.order.side === 'buy' && p.order.mint === mint) return true;
    }
    return false;
  }

  return {
    onBatch(state: BotState, batch: Batch): OrderInput[] {
      const { caps } = state.hello;
      const txFee = state.txFeeLamports();
      const slot = batch.slot;
      if (firstSlot < 0) firstSlot = slot;
      batchesSeen += 1;

      // --- fold events into per-mint stats (batch order, deterministic) ---
      for (const e of batch.events) {
        if (e.event === 'CreateEvent') {
          if (!stats.has(e.mint)) {
            stats.set(e.mint, {
              createdSlot: e.slot,
              firstSeenSlot: e.slot,
              buyVol: 0n,
              sellVol: 0n,
              trades: 0,
              buys: 0,
              sells: 0,
              createVq: BigInt(e.virtual_quote_reserves),
              createVt: BigInt(e.virtual_token_reserves),
              lastVq: BigInt(e.virtual_quote_reserves),
              lastVt: BigInt(e.virtual_token_reserves),
              recent: [],
            });
          }
        } else if (e.event === 'TradeEvent') {
          let s = stats.get(e.mint);
          if (s === undefined) {
            s = {
              createdSlot: null,
              firstSeenSlot: e.slot,
              buyVol: 0n,
              sellVol: 0n,
              trades: 0,
              buys: 0,
              sells: 0,
              createVq: BigInt(e.virtual_quote_reserves),
              createVt: BigInt(e.virtual_token_reserves),
              lastVq: BigInt(e.virtual_quote_reserves),
              lastVt: BigInt(e.virtual_token_reserves),
              recent: [],
            };
            stats.set(e.mint, s);
          }
          const vol = BigInt(e.quote_amount);
          if (e.is_buy) {
            s.buyVol += vol;
            s.buys += 1;
          } else {
            s.sellVol += vol;
            s.sells += 1;
          }
          s.trades += 1;
          s.lastVq = BigInt(e.virtual_quote_reserves);
          s.lastVt = BigInt(e.virtual_token_reserves);
          s.recent.push({ vq: s.lastVq, vt: s.lastVt });
          if (s.recent.length > 5) s.recent.shift();
        }
      }

      // --- fold fills: round-trip bookkeeping ---
      for (const f of batch.fills) {
        if (f.status !== 'filled') continue;
        if (f.side === 'buy' && BigInt(f.quote_lamports) >= MIN_STAKE) {
          boughtBig.add(f.mint);
        }
        if (f.side === 'sell' && boughtBig.has(f.mint) && !f.client_id.startsWith('_')) {
          roundTripped.add(f.mint);
        }
      }

      // --- equity / drawdown guardrail state ---
      const eq = equityOf(state);
      if (eq > peakEquity) peakEquity = eq;
      const dd = drawdownBps(eq);
      const haltNew = dd > DD_HALT_BPS;
      const halve = dd > DD_HALVE_BPS;

      // --- track position entry slots and peak prices ---
      for (const [mint] of state.positions) {
        const c = state.curves.get(mint);
        const t = posTrack.get(mint);
        if (t === undefined) {
          posTrack.set(mint, {
            entrySlot: slot,
            peakVq: c?.virtual_quote_reserves ?? 0n,
            peakVt: c?.virtual_token_reserves ?? 1n,
          });
        } else if (
          c !== undefined &&
          c.virtual_token_reserves > 0n &&
          priceGt(c.virtual_quote_reserves, c.virtual_token_reserves, t.peakVq, t.peakVt)
        ) {
          t.peakVq = c.virtual_quote_reserves;
          t.peakVt = c.virtual_token_reserves;
        }
      }
      for (const mint of [...posTrack.keys()]) {
        if (!state.positions.has(mint)) posTrack.delete(mint);
      }

      const orders: OrderInput[] = [];
      const orderCap = caps.max_orders_per_batch;

      // --- exits first: sell the whole position on TP / SL / trailing / time stop ---
      for (const [mint, h] of state.positions) {
        if (orders.length >= orderCap) break;
        const c = state.curves.get(mint);
        if (c === undefined || c.complete) continue; // harness closes completes
        if (c.virtual_token_reserves <= 0n) continue;
        if (pendingSell(state, mint)) continue;
        const t = posTrack.get(mint);
        const vq = c.virtual_quote_reserves;
        const vt = c.virtual_token_reserves;
        // value*100 vs cost*K, all bigint: tokens*vq*100 ? cost*vt*K
        const lhs = h.token_amount * vq * 100n;
        const costVt = h.cost_lamports * vt;
        let exit = false;
        if (lhs >= costVt * TP_NUM) exit = true; // take profit +40%
        if (lhs <= costVt * SL_NUM) exit = true; // stop loss -25%
        if (!exit && t !== undefined && t.peakVt > 0n) {
          // trailing: peak gain >= +20% over entry, now -15% from peak price
          const peakGainOk = t.peakVq * h.token_amount * 100n >= h.cost_lamports * t.peakVt * TRAIL_ARM_NUM;
          const dropped = vq * t.peakVt * 100n <= t.peakVq * vt * TRAIL_DROP_NUM;
          if (peakGainOk && dropped) exit = true;
        }
        if (!exit && t !== undefined && slot - t.entrySlot > TIME_STOP_SLOTS) exit = true;
        if (exit) {
          orders.push({ side: 'sell', mint, token_amount: h.token_amount, max_slippage_bps: SLIPPAGE_BPS });
        }
      }

      // --- entries: guarded momentum sniper ---
      const elapsed = slot - firstSlot;
      const needRoundTrips =
        roundTripped.size < TARGET_ROUND_TRIPS && (elapsed > LATE_SLOT_SPAN || batchesSeen > LATE_BATCHES);
      const maxAge = needRoundTrips ? MAX_AGE_SLOTS_LATE : MAX_AGE_SLOTS;

      if (!haltNew) {
        let free = state.freeCashLamports();
        let openSlots = caps.max_open_positions - state.committedPositionCount();
        const boughtThisBatch = new Set<Pubkey>();

        // Candidate order follows first-seen order of stats (deterministic).
        for (const [mint, s] of stats) {
          if (orders.length >= orderCap || openSlots <= 0) break;
          if (state.positions.has(mint) || boughtThisBatch.has(mint)) continue;
          if (pendingBuy(state, mint)) continue;
          const c = state.curves.get(mint);
          if (c === undefined || c.complete) continue;
          if (c.virtual_token_reserves <= 0n) continue;

          const ageRef = s.createdSlot ?? s.firstSeenSlot;
          if (slot - ageRef > maxAge) continue;

          const netBuy = s.buyVol - s.sellVol;
          const priceUpVsCreate =
            s.createVt > 0n && priceGt(s.lastVq, s.lastVt, s.createVq, s.createVt);
          const priceUpRecent =
            s.recent.length >= 3 &&
            priceGt(s.lastVq, s.lastVt, s.recent[0].vq, s.recent[0].vt);

          let momentumOk: boolean;
          if (needRoundTrips) {
            // Relaxed: any buy pressure and price not collapsed vs create (-20%).
            const notCollapsed =
              s.createVt === 0n || s.lastVq * s.createVt * 100n >= s.createVq * s.lastVt * 80n;
            momentumOk = s.buys >= 1 && s.trades >= 2 && netBuy >= 0n && notCollapsed;
          } else {
            momentumOk = netBuy > 0n && s.buys >= 2 && s.trades >= 3 && (priceUpVsCreate || priceUpRecent);
          }
          if (!momentumOk) continue;

          // Stake by signal strength, then drawdown haircut.
          let stake = BASE_STAKE;
          if (netBuy >= STRONG_NET_BUY && priceUpVsCreate && priceUpRecent) stake = STRONG_STAKE;
          else if (netBuy < WEAK_NET_BUY) stake = WEAK_STAKE;
          if (halve) stake = stake / 2n;
          if (stake < MIN_STAKE) stake = MIN_STAKE;

          const cap = state.maxBuyLamports(mint);
          if (cap < MIN_STAKE) continue;
          if (stake > cap) stake = cap;
          if (stake < MIN_STAKE) continue;
          if (free < stake + txFee * 2n) continue; // stake + tx fee + buffer

          orders.push({ side: 'buy', mint, quote_lamports: stake, max_slippage_bps: SLIPPAGE_BPS });
          boughtThisBatch.add(mint);
          free -= stake + txFee;
          openSlots -= 1;
        }
      }

      return orders;
    },
  };
}
