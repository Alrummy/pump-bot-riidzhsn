// Conservative momentum for the pump.fun bonding-curve replay.
// Decisions are driven only by the ordered batch stream. There is no clock, randomness, or I/O.
// Each curve keeps a bounded rolling tape; entries require an aged curve, broad and accelerating
// net inflow, and a price near its recent high. Positions start small, add only into strength,
// and exit on a cost stop, an armed trailing stop, or a slot-based time limit.

import type { Batch, Bot, BotState, OrderInput, Pubkey } from './vendor/agentfun-bot.ts';

export interface Params {
  windowSlots: number;
  minAgeSlots: number;
  minNetInflowSol: number;
  minBuyTrades: number;
  minDistinctBuyers: number;
  minPriceRise: number;
  maxPriceRise: number;
  minPriceNearHigh: number;
  minNewHalfInflowMultiple: number;
  minNewHalfNetSol: number;
  minReserveSol: number;
  maxReserveSol: number;
  initialBuySol: number;
  addBuySol: number;
  maxStakePerCurveSol: number;
  maxExposureSol: number;
  maxMainPositions: number;
  minBuySol: number;
  buySlippageBps: number;
  stopLossFraction: number;
  trailingStopFraction: number;
  trailArmFraction: number;
  maxHoldSlots: number;
  cooldownSlots: number;
  maxEntriesPerCurve: number;
  probeSol: number;
  probeMinReserveSol: number;
  targetRoundTripCoins: number;
  paceSeconds: number;
  maxConcurrentProbes: number;
  maxProbeAttempts: number;
}

export const DEFAULT_PARAMS: Params = {
  windowSlots: 40,
  minAgeSlots: 900,
  minNetInflowSol: 2.5,
  minBuyTrades: 8,
  minDistinctBuyers: 8,
  minPriceRise: 0.10,
  maxPriceRise: 0.65,
  minPriceNearHigh: 0.985,
  minNewHalfInflowMultiple: 1.5,
  minNewHalfNetSol: 0.35,
  minReserveSol: 3,
  maxReserveSol: 55,
  initialBuySol: 0.04,
  addBuySol: 0.025,
  maxStakePerCurveSol: 0.12,
  maxExposureSol: 0.45,
  maxMainPositions: 2,
  minBuySol: 0.012,
  buySlippageBps: 2000,
  stopLossFraction: 0.12,
  trailingStopFraction: 0.18,
  trailArmFraction: 0.05,
  maxHoldSlots: 1200,
  cooldownSlots: 180,
  maxEntriesPerCurve: 1,
  probeSol: 0.02,
  probeMinReserveSol: 5,
  targetRoundTripCoins: 20,
  paceSeconds: 21600,
  maxConcurrentProbes: 1,
  maxProbeAttempts: 32,
};

const LAMPORTS = 1_000_000_000;
const CURVE_FEE = 0.0125;

type Trade = { slot: number; buy: boolean; sol: number; user: string; price: number };
type Tape = { createdSlot: number | null; trades: Trade[]; entries: number; lastExitSlot: number };
type PositionTrack = {
  openedSlot: number;
  peakValueSol: number;
  investedSol: number;
  lastBuyPrice: number;
  exiting: boolean;
  filled: boolean;
};

export function createStrategy(params: Params = DEFAULT_PARAMS): Bot {
  const p = params;
  const tapes = new Map<Pubkey, Tape>();
  const positions = new Map<Pubkey, PositionTrack>();
  // false means a probe buy is pending/just sent; true means its sell has been sent.
  const probes = new Map<Pubkey, boolean>();
  const attemptedProbes = new Set<Pubkey>();
  const boughtMints = new Set<Pubkey>();
  const roundTripMints = new Set<Pubkey>();
  let firstBlockTime: number | null = null;
  let latestBlockTime: number | null = null;

  const tapeFor = (mint: Pubkey): Tape => {
    let tape = tapes.get(mint);
    if (tape === undefined) {
      tape = { createdSlot: null, trades: [], entries: 0, lastExitSlot: -1_000_000_000 };
      tapes.set(mint, tape);
    }
    return tape;
  };

  const flow = (tape: Tape, now: number, width: number): number => {
    let net = 0;
    for (let i = tape.trades.length - 1; i >= 0; i--) {
      const trade = tape.trades[i]!;
      if (trade.slot <= now - width) break;
      net += trade.buy ? trade.sol : -trade.sol;
    }
    return net;
  };

  const meetsEntry = (tape: Tape, now: number, reserveSol: number): boolean => {
    if (tape.createdSlot === null || now - tape.createdSlot < p.minAgeSlots) return false;
    if (reserveSol < p.minReserveSol || reserveSol > p.maxReserveSol) return false;
    const from = now - p.windowSlots;
    const midpoint = now - p.windowSlots / 2;
    let buySol = 0;
    let sellSol = 0;
    let buys = 0;
    let oldNet = 0;
    let newNet = 0;
    let startPrice = 0;
    let highPrice = 0;
    let lastPrice = 0;
    const buyers = new Set<string>();
    for (const trade of tape.trades) {
      if (trade.slot <= from) {
        startPrice = trade.price;
        continue;
      }
      if (startPrice === 0) startPrice = trade.price;
      const signed = trade.buy ? trade.sol : -trade.sol;
      if (trade.slot <= midpoint) oldNet += signed;
      else newNet += signed;
      if (trade.buy) {
        buys++;
        buySol += trade.sol;
        buyers.add(trade.user);
      } else sellSol += trade.sol;
      if (trade.price > highPrice) highPrice = trade.price;
      lastPrice = trade.price;
    }
    if (buys < p.minBuyTrades || buyers.size < p.minDistinctBuyers) return false;
    if (buySol - sellSol < p.minNetInflowSol || startPrice <= 0 || highPrice <= 0) return false;
    const rise = lastPrice / startPrice - 1;
    if (rise < p.minPriceRise || rise > p.maxPriceRise) return false;
    if (lastPrice < highPrice * p.minPriceNearHigh) return false;
    if (newNet < p.minNewHalfNetSol || newNet <= 0) return false;
    // Explicitly require the newer half to meet or exceed older-half flow; when the older half
    // was net negative, the positive newer-half floor still prevents a weak/ambiguous signal.
    if (newNet < oldNet * p.minNewHalfInflowMultiple) return false;
    return true;
  };

  const pendingMints = (state: BotState): Set<Pubkey> => {
    const result = new Set<Pubkey>();
    for (const order of state.pending.values()) result.add(order.order.mint);
    return result;
  };

  return {
    onBatch(state: BotState, batch: Batch): OrderInput[] {
      const now = batch.slot;
      const traded = new Set<Pubkey>();

      for (const fill of batch.fills) {
        if (fill.client_id.startsWith('_') || fill.status !== 'filled') continue;
        if (fill.side === 'buy') boughtMints.add(fill.mint);
        else if (boughtMints.has(fill.mint)) roundTripMints.add(fill.mint);
      }

      for (const event of batch.events) {
        if (event.block_time !== null) {
          if (firstBlockTime === null) firstBlockTime = event.block_time;
          if (latestBlockTime === null || event.block_time > latestBlockTime) latestBlockTime = event.block_time;
        }
        if (event.event === 'CreateEvent') {
          tapeFor(event.mint).createdSlot = event.slot;
        } else if (event.event === 'TradeEvent') {
          const tape = tapeFor(event.mint);
          const tokenReserves = Number(event.virtual_token_reserves);
          const quoteReserves = Number(event.virtual_quote_reserves);
          tape.trades.push({
            slot: event.slot,
            buy: event.is_buy,
            sol: Number(event.sol_amount) / LAMPORTS,
            user: event.user,
            price: tokenReserves > 0 ? quoteReserves / tokenReserves : 0,
          });
          traded.add(event.mint);
        }
      }

      const keepSlots = Math.max(p.windowSlots, 20) + 4;
      for (const mint of traded) {
        const tape = tapes.get(mint)!;
        let cut = 0;
        while (cut < tape.trades.length && tape.trades[cut]!.slot <= now - keepSlots) cut++;
        if (cut > 0) tape.trades.splice(0, cut);
      }

      const marks = new Map(batch.marks.map((mark) => [mark.mint, mark] as const));
      const pending = pendingMints(state);
      const orders: OrderInput[] = [];
      const orderCap = state.hello.caps.max_orders_per_batch;
      const txSol = Number(state.txFeeLamports()) / LAMPORTS;

      // Remove closed positions after their fills settle; remember cooldown only for a filled trade.
      for (const [mint, track] of positions) {
        if (state.positions.has(mint)) {
          track.filled = true;
          continue;
        }
        if (pending.has(mint)) continue;
        positions.delete(mint);
        if (track.filled) tapeFor(mint).lastExitSlot = now;
        else tapeFor(mint).entries = Math.max(0, tapeFor(mint).entries - 1);
      }

      // Exits get first access to the batch's order budget.
      for (const [mint, track] of positions) {
        const holding = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (holding === undefined || curve === undefined || curve.complete) continue;
        const mark = marks.get(mint);
        const vq = mark ? Number(mark.virtual_quote_reserves) : Number(curve.virtual_quote_reserves);
        const vt = mark ? Number(mark.virtual_token_reserves) : Number(curve.virtual_token_reserves);
        const tokens = Number(holding.token_amount);
        const value = vt + tokens > 0 ? (tokens * vq) / (vt + tokens) / LAMPORTS * (1 - CURVE_FEE) - txSol : 0;
        const cost = Number(holding.cost_lamports) / LAMPORTS;
        if (value > track.peakValueSol) track.peakValueSol = value;
        const stop = value <= cost * (1 - p.stopLossFraction);
        const trail = track.peakValueSol >= cost * (1 + p.trailArmFraction) &&
          value <= track.peakValueSol * (1 - p.trailingStopFraction);
        const timed = now - track.openedSlot >= p.maxHoldSlots;
        if (!track.exiting && (stop || trail || timed)) track.exiting = true;
        if (track.exiting && !pending.has(mint) && orders.length < orderCap) {
          orders.push({ side: 'sell', mint, token_amount: holding.token_amount, max_slippage_bps: 10_000 });
          pending.add(mint);
        }
      }

      // A probe is sold whole on the first available batch after its buy has landed.
      for (const [mint] of probes) {
        const holding = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (holding === undefined) {
          if (!pending.has(mint)) probes.delete(mint);
          continue;
        }
        if (curve === undefined || curve.complete || pending.has(mint) || orders.length >= orderCap) continue;
        orders.push({ side: 'sell', mint, token_amount: holding.token_amount, max_slippage_bps: 10_000 });
        pending.add(mint);
        probes.set(mint, true);
      }

      let freeSol = Number(state.freeCashLamports()) / LAMPORTS;
      let exposureSol = 0;
      for (const [mint, track] of positions) {
        exposureSol += Math.max(track.investedSol, Number(state.positions.get(mint)?.cost_lamports ?? 0n) / LAMPORTS);
      }
      for (const [mint] of probes) {
        const holding = state.positions.get(mint);
        if (holding !== undefined) exposureSol += Number(holding.cost_lamports) / LAMPORTS;
        else {
          for (const po of state.pending.values()) {
            if (po.order.mint === mint && po.order.side === 'buy') exposureSol += Number(po.order.quote_lamports) / LAMPORTS;
          }
        }
      }
      let openSlots = state.hello.caps.max_open_positions - state.committedPositionCount();
      let mainOpen = positions.size;

      // Evaluate in event insertion order; first entries are small, adds require an intact signal.
      for (const mint of traded) {
        if (orders.length >= orderCap || pending.has(mint) || probes.has(mint)) continue;
        const curve = state.curves.get(mint);
        const tape = tapes.get(mint);
        if (curve === undefined || curve.complete || tape === undefined) continue;
        const price = Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
        const reserveSol = Number(curve.real_quote_reserves) / LAMPORTS;
        const track = positions.get(mint);
        let desired: number;
        if (track === undefined) {
          if (openSlots <= 0 || mainOpen >= p.maxMainPositions) continue;
          if (tape.entries >= p.maxEntriesPerCurve || now - tape.lastExitSlot < p.cooldownSlots) continue;
          if (!meetsEntry(tape, now, reserveSol)) continue;
          desired = p.initialBuySol;
        } else {
          const holding = state.positions.get(mint);
          if (holding === undefined || !track.filled || track.exiting) continue;
          if (track.investedSol >= p.maxStakePerCurveSol - p.minBuySol) continue;
          if (price < track.lastBuyPrice || flow(tape, now, p.windowSlots) <= 0) continue;
          if (Number(holding.cost_lamports) / LAMPORTS > track.investedSol + 0.01) continue;
          desired = Math.min(p.addBuySol, p.maxStakePerCurveSol - track.investedSol);
        }
        const reserveCap = Number(state.maxBuyLamports(mint)) / LAMPORTS;
        const amount = Math.min(desired, reserveCap, p.maxExposureSol - exposureSol, freeSol - txSol);
        if (amount < p.minBuySol) continue;
        orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * LAMPORTS)), max_slippage_bps: p.buySlippageBps });
        pending.add(mint);
        freeSol -= amount + txSol;
        exposureSol += amount;
        if (track === undefined) {
          positions.set(mint, { openedSlot: now, peakValueSol: 0, investedSol: amount, lastBuyPrice: price, exiting: false, filled: false });
          tape.entries++;
          openSlots--;
          mainOpen++;
        } else {
          track.investedSol += amount;
          track.lastBuyPrice = price;
        }
      }

      // Count completed bot round trips first; probes are only a fallback for the 20-coin minimum.
      if (p.maxConcurrentProbes > probes.size && openSlots > 0 && firstBlockTime !== null && latestBlockTime !== null) {
        const elapsed = Math.max(0, latestBlockTime - firstBlockTime);
        const pacedTarget = Math.ceil(p.targetRoundTripCoins * Math.min(1, elapsed / p.paceSeconds));
        if (roundTripMints.size < pacedTarget && attemptedProbes.size < p.maxProbeAttempts) {
          for (const mint of traded) {
            if (orders.length >= orderCap || probes.size >= p.maxConcurrentProbes) break;
            if (pending.has(mint) || positions.has(mint) || probes.has(mint) || attemptedProbes.has(mint)) continue;
            if (roundTripMints.has(mint) || state.positions.has(mint)) continue;
            const curve = state.curves.get(mint);
            if (curve === undefined || curve.complete) continue;
            const reserveSol = Number(curve.real_quote_reserves) / LAMPORTS;
            if (reserveSol < p.probeMinReserveSol) continue;
            const amount = Math.min(p.probeSol, Number(state.maxBuyLamports(mint)) / LAMPORTS, p.maxExposureSol - exposureSol, freeSol - txSol);
            if (amount < Math.max(p.minBuySol, 0.01)) continue;
            orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * LAMPORTS)), max_slippage_bps: p.buySlippageBps });
            probes.set(mint, false);
            attemptedProbes.add(mint);
            pending.add(mint);
            freeSol -= amount + txSol;
            exposureSol += amount;
            openSlots--;
          }
        }
      }
      return orders;
    },
  };
}
