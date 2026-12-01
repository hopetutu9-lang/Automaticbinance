import { all, first, insertId, run } from "./database";
import { syncAccount, readSettings, writeSettings } from "./account";
import { config } from "./env";
import { futuresRequest, getSavedCredentials, publicFuturesRequest } from "./exchange";
import { randomUUID } from "node:crypto";
import type { BotSettings, SignalRecord } from "./types";
import { HttpError } from "./types";

interface SymbolFilter {
  filterType: string;
  stepSize?: string;
  minQty?: string;
  maxQty?: string;
  tickSize?: string;
  minPrice?: string;
  maxPrice?: string;
  minNotional?: string;
  notional?: string;
}

interface ExchangeInfo {
  symbols: Array<{ symbol: string; filters: SymbolFilter[] }>;
}

interface ExchangeOrder {
  orderId: number;
  status: string;
  executedQty?: string;
  avgPrice?: string;
  origQty?: string;
  price?: string;
  updateTime?: number;
  symbol?: string;
  stopPrice?: string;
  positionSide?: string;
  closePosition?: boolean | string;
  reduceOnly?: boolean | string;
}

function decimalPlaces(value: string): number {
  const normalized = value.replace(/0+$/, "");
  return normalized.includes(".") ? normalized.length - normalized.indexOf(".") - 1 : 0;
}

export function formatStep(value: number, step: string): string {
  const precision = decimalPlaces(step);
  const increment = Number(step);
  if (!Number.isFinite(value) || !Number.isFinite(increment) || increment <= 0) {
    throw new HttpError(400, "Binance returned an invalid quantity or price increment.");
  }
  const floored = Math.floor(value / increment + 1e-10) * increment;
  const factor = 10 ** precision;
  const normalized = Math.floor(floored * factor + 1e-8) / factor;
  return normalized.toFixed(precision);
}

async function exchangeFilters(symbol: string, marketOrder = false) {
  const settings = readSettings();
  const info = await publicFuturesRequest<ExchangeInfo>(
    settings.environment,
    "/fapi/v1/exchangeInfo",
  );
  const entry = info.symbols.find((item) => item.symbol === symbol);
  if (!entry) throw new HttpError(400, `Binance does not list ${symbol} for USDT-M futures.`);
  const lot = entry.filters.find((filter) => filter.filterType === "LOT_SIZE");
  const marketLot = entry.filters.find((filter) => filter.filterType === "MARKET_LOT_SIZE");
  const selectedLot = marketOrder && Number(marketLot?.stepSize) > 0 ? marketLot : lot;
  const price = entry.filters.find((filter) => filter.filterType === "PRICE_FILTER");
  const notional = entry.filters.find(
    (filter) => filter.filterType === "MIN_NOTIONAL" || filter.filterType === "NOTIONAL",
  );
  if (!selectedLot?.stepSize || !price?.tickSize) {
    throw new HttpError(502, `Binance did not return quantity and price precision for ${symbol}.`);
  }
  return {
    stepSize: selectedLot.stepSize,
    minQty: Number(selectedLot.minQty ?? 0),
    maxQty: Number(selectedLot.maxQty ?? Number.POSITIVE_INFINITY),
    tickSize: price.tickSize,
    minPrice: Number(price.minPrice ?? 0),
    maxPrice: Number(price.maxPrice ?? Number.POSITIVE_INFINITY),
    minNotional: Number(notional?.minNotional ?? notional?.notional ?? 5),
  };
}

function formatPrice(value: number, tick: string): string {
  const precision = decimalPlaces(tick);
  const increment = Number(tick);
  if (!Number.isFinite(value) || !Number.isFinite(increment) || increment <= 0) {
    throw new HttpError(400, "Binance returned an invalid price increment.");
  }
  const factor = 10 ** precision;
  const rounded = Math.round(value / increment) * increment;
  return (Math.round(rounded * factor) / factor).toFixed(precision);
}

function tradingGate(settings: BotSettings): void {
  if (settings.botStatus !== "running") {
    throw new HttpError(409, "Bot is not running. Start the bot before placing an automatic entry.");
  }
  if (!settings.autoTrading) {
    throw new HttpError(409, "Automatic trading is disabled.");
  }
  if (
    settings.environment === "real" &&
    (!config.enableLiveTrading || !settings.liveTradingEnabled)
  ) {
    throw new HttpError(403, "Real trading is locked. Enable the deployment gate and confirm live trading as admin.");
  }
}

async function checkRiskGuards(
  settings: BotSettings,
  symbol: string,
): Promise<{ walletBalance: number; availableMargin: number }> {
  const account = await syncAccount();
  if (!account.connected || account.walletBalance === null || account.availableMargin === null) {
    throw new HttpError(409, "Binance account is not connected.");
  }
  if (account.environment !== settings.environment) {
    throw new HttpError(409, "Saved Binance credentials do not match the selected environment.");
  }
  if (account.positions.length >= settings.maxPositions) {
    throw new HttpError(409, "Maximum open position limit reached.");
  }
  if (account.positions.some((position) => position.symbol === symbol)) {
    throw new HttpError(409, `An open position already exists for ${symbol}.`);
  }
  const day = new Date().toISOString().slice(0, 10);
  const daily = all<{ pnl: number }>(
    "SELECT pnl FROM trade_history WHERE status = 'closed' AND substr(closed_at,1,10) = ?",
    [day],
  ).reduce((sum, trade) => sum + Number(trade.pnl), 0);
  if (daily <= -(account.walletBalance * settings.dailyLossLimitPct) / 100) {
    const next = { ...settings, botStatus: "paused" as const, autoTrading: false };
    writeSettings(next);
    log("warning", "Daily loss limit reached. Automatic entries were paused.");
    throw new HttpError(409, "Daily loss limit reached. Automatic entries are paused.");
  }
  if (account.availableMargin <= 0) {
    throw new HttpError(409, "Binance reports no available margin.");
  }
  return {
    walletBalance: account.walletBalance,
    availableMargin: account.availableMargin,
  };
}

function log(
  level: "info" | "warning" | "error" | "trade",
  message: string,
): void {
  const clean = message
    .replace(/(?:api[_ -]?key|secret|signature|token)[=: ]+[^\s,;]+/gi, "[redacted]")
    .slice(0, 300);
  run("INSERT INTO logs(level,message,created_at) VALUES (?,?,?)", [
    level,
    clean,
    new Date().toISOString(),
  ]);
}

function saveOrder(symbol: string, order: ExchangeOrder, side: string, type: string): void {
  run(
    `INSERT INTO orders(symbol,exchange_order_id,side,type,status,quantity,price,payload_json,updated_at)
     VALUES (?,?,?,?,?,?,?,?,?)`,
    [
      symbol,
      String(order.orderId),
      side,
      type,
      order.status,
      Number(order.executedQty ?? order.origQty ?? 0),
      Number(order.avgPrice ?? order.price ?? 0),
      JSON.stringify(order),
      new Date().toISOString(),
    ],
  );
}

interface ProtectionRecordInput {
  symbol: string;
  direction: "LONG" | "SHORT";
  entryOrderId: number | string;
  entryPrice: number;
  stopLoss: number;
  takeProfits: number[];
  stopOrderId?: number | string | null;
  tpOrderIds?: Array<number | string | null>;
  protectedQuantity: number;
}

function saveProtectionRecord(input: ProtectionRecordInput): void {
  const now = new Date().toISOString();
  const ids = input.tpOrderIds ?? [];
  run(
    `INSERT INTO trade_protection
      (symbol,direction,entry_order_id,entry_price,stop_loss,tp1_price,tp2_price,tp3_price,
       stop_order_id,tp1_order_id,tp2_order_id,tp3_order_id,protected_quantity,updated_at)
      VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
      ON CONFLICT(entry_order_id) DO UPDATE SET
       entry_price=excluded.entry_price,stop_loss=excluded.stop_loss,
       tp1_price=excluded.tp1_price,tp2_price=excluded.tp2_price,tp3_price=excluded.tp3_price,
       stop_order_id=COALESCE(excluded.stop_order_id,trade_protection.stop_order_id),
       tp1_order_id=COALESCE(excluded.tp1_order_id,trade_protection.tp1_order_id),
       tp2_order_id=COALESCE(excluded.tp2_order_id,trade_protection.tp2_order_id),
       tp3_order_id=COALESCE(excluded.tp3_order_id,trade_protection.tp3_order_id),
       protected_quantity=MAX(excluded.protected_quantity,trade_protection.protected_quantity),
       updated_at=excluded.updated_at`,
    [
      input.symbol,
      input.direction,
      String(input.entryOrderId),
      input.entryPrice,
      input.stopLoss,
      input.takeProfits[0] ?? null,
      input.takeProfits[1] ?? null,
      input.takeProfits[2] ?? null,
      input.stopOrderId == null ? null : String(input.stopOrderId),
      ids[0] == null ? null : String(ids[0]),
      ids[1] == null ? null : String(ids[1]),
      ids[2] == null ? null : String(ids[2]),
      input.protectedQuantity,
      now,
    ],
  );
}

export async function executeSignal(signal: SignalRecord): Promise<void> {
  const settings = readSettings();
  tradingGate(settings);
  const credentials = getSavedCredentials();
  if (!credentials) throw new HttpError(409, "Connect Binance API credentials before automatic trading.");
  const account = await checkRiskGuards(settings, signal.symbol);
  const distance = Math.abs(signal.entry - signal.stopLoss);
  if (!Number.isFinite(distance) || distance <= 0 || signal.status !== "accepted") {
    throw new HttpError(400, "Signal is not valid for execution.");
  }

  const filters = await exchangeFilters(signal.symbol, true);
  const riskAmount = (account.walletBalance * settings.riskPerTradePct) / 100;
  const riskQuantity = riskAmount / distance;
  const maxNotionalQuantity =
    (account.availableMargin * settings.leverage * 0.9) / signal.entry;
  const quantity = Number(
    formatStep(Math.min(riskQuantity, maxNotionalQuantity), filters.stepSize),
  );
  if (quantity < filters.minQty || quantity > filters.maxQty || quantity * signal.entry < filters.minNotional) {
    throw new HttpError(409, `Calculated size for ${signal.symbol} is below Binance's minimum quantity or notional.`);
  }

  try {
    await futuresRequest(credentials, "POST", "/fapi/v1/leverage", {
      symbol: signal.symbol,
      leverage: settings.leverage,
    });
    try {
      await futuresRequest(credentials, "POST", "/fapi/v1/marginType", {
        symbol: signal.symbol,
        marginType: settings.marginMode,
      });
    } catch (error) {
      if (!(error instanceof HttpError) || !/no need to change margin type/i.test(error.message)) {
        throw error;
      }
    }

    const dualMode = await futuresRequest<{ dualSidePosition: boolean }>(
      credentials,
      "GET",
      "/fapi/v1/positionSide/dual",
    );
    const side = signal.direction === "LONG" ? "BUY" : "SELL";
    const exitSide = signal.direction === "LONG" ? "SELL" : "BUY";
    const entryOrder = await futuresRequest<ExchangeOrder>(
      credentials,
      "POST",
      "/fapi/v1/order",
      {
        symbol: signal.symbol,
        side,
        type: "MARKET",
        quantity: formatStep(quantity, filters.stepSize),
        ...(dualMode.dualSidePosition ? { positionSide: signal.direction } : {}),
        newOrderRespType: "RESULT",
        newClientOrderId: `smc_${signal.id}_${Date.now()}`.slice(0, 36),
      },
    );
    saveOrder(signal.symbol, entryOrder, side, "MARKET");
    if (!Number.isSafeInteger(Number(entryOrder.orderId)) || Number(entryOrder.orderId) <= 0) {
      throw new HttpError(502, "Binance did not confirm the automatic entry with an order ID.");
    }
    const filledQuantity = Number(entryOrder.executedQty ?? 0);
    const averagePrice = Number(entryOrder.avgPrice ?? signal.entry);
    if (!Number.isFinite(filledQuantity) || filledQuantity <= 0) {
      throw new HttpError(502, "Binance accepted the order but reported no executed quantity.");
    }

    run(
      `INSERT INTO trade_history(symbol,direction,status,entry,exit,quantity,leverage,pnl,exchange_order_id,created_at)
       VALUES (?,?, 'open', ?, NULL, ?, ?, 0, ?, ?)`,
      [
        signal.symbol,
        signal.direction,
        averagePrice,
        filledQuantity,
        settings.leverage,
        String(entryOrder.orderId),
        new Date().toISOString(),
      ],
    );
    run("UPDATE signals SET status = 'open' WHERE id = ?", [signal.id]);

    let stopOrder: ExchangeOrder;
    try {
      stopOrder = await futuresRequest<ExchangeOrder>(
        credentials,
        "POST",
        "/fapi/v1/order",
        {
          symbol: signal.symbol,
          side: exitSide,
          type: "STOP_MARKET",
          stopPrice: formatPrice(signal.stopLoss, filters.tickSize),
          closePosition: true,
          ...(dualMode.dualSidePosition ? { positionSide: signal.direction } : {}),
          workingType: "MARK_PRICE",
          newClientOrderId: `smc_sl_${signal.id}_${Date.now()}`.slice(0, 36),
        },
      );
    } catch (error) {
      throw new HttpError(
        502,
        `Protective stop could not be placed: ${publicError(error)}`,
      );
    }
    saveOrder(signal.symbol, stopOrder, exitSide, "STOP_MARKET");
    if (!Number.isFinite(Number(stopOrder.orderId)) || Number(stopOrder.orderId) <= 0) {
      throw new HttpError(502, "Protective stop order was not confirmed by Binance.");
    }
    const openAfterStop = await futuresRequest<ExchangeOrder[]>(
      credentials,
      "GET",
      "/fapi/v1/openOrders",
      { symbol: signal.symbol },
    ).catch((error) => {
      throw new HttpError(
        502,
        `Protective stop could not be verified: ${publicError(error)}`,
      );
    });
    if (!openAfterStop.some((order) => Number(order.orderId) === Number(stopOrder.orderId))) {
      throw new HttpError(502, "Protective stop could not be verified on Binance.");
    }

    const partialOne = Number(formatStep(filledQuantity / 3, filters.stepSize));
    const partialTwo = Number(formatStep(filledQuantity / 3, filters.stepSize));
    const partialThree = Number(
      (filledQuantity - partialOne - partialTwo).toFixed(decimalPlaces(filters.stepSize)),
    );
    const partials = [partialOne, partialTwo, partialThree];
    let takeProfitPlaced = false;
    const tpOrderIds: Array<number | string | null> = [null, null, null];
    for (let index = 0; index < 3; index += 1) {
      const part = partials[index]!;
      if (part < filters.minQty) continue;
      const target = signal.takeProfits[index];
      if (!target || !Number.isFinite(target)) continue;
      try {
        const tp = await futuresRequest<ExchangeOrder>(
          credentials,
          "POST",
          "/fapi/v1/order",
          {
            symbol: signal.symbol,
            side: exitSide,
            type: "TAKE_PROFIT_MARKET",
            stopPrice: formatPrice(target, filters.tickSize),
            quantity: formatStep(part, filters.stepSize),
            ...(dualMode.dualSidePosition
              ? { positionSide: signal.direction }
              : { reduceOnly: true }),
            workingType: "MARK_PRICE",
            newClientOrderId: `smc_tp${index + 1}_${signal.id}_${Date.now()}`.slice(0, 36),
          },
        );
        saveOrder(signal.symbol, tp, exitSide, `TAKE_PROFIT_${index + 1}`);
        tpOrderIds[index] = tp.orderId;
        takeProfitPlaced = true;
      } catch (error) {
        log("warning", `Position opened for ${signal.symbol}; TP${index + 1} was rejected. Protective SL remains active.`);
      }
    }
    if (!takeProfitPlaced) {
      log("warning", `Position opened for ${signal.symbol}; Binance minimum quantity prevented TP1–TP3 placement. Protective SL remains active.`);
    }
    saveProtectionRecord({
      symbol: signal.symbol,
      direction: signal.direction,
      entryOrderId: entryOrder.orderId,
      entryPrice: averagePrice,
      stopLoss: signal.stopLoss,
      takeProfits: signal.takeProfits,
      stopOrderId: stopOrder.orderId,
      tpOrderIds,
      protectedQuantity: filledQuantity,
    });
    log("trade", `Opened ${signal.direction} ${signal.symbol}; Binance confirmed the protective stop.`);
  } catch (error) {
    const latest = readSettings();
    if (error instanceof HttpError && /protective stop|no executed quantity/i.test(error.message)) {
      const next = { ...latest, botStatus: "emergency" as const, autoTrading: false };
      log("error", `Emergency halt for ${signal.symbol}: protective order confirmation failed. Review the open exchange position immediately.`);
      writeSettings(next);
    } else {
      // A rejected entry is recorded and retried on a later cycle; it does not disable automation.
      log("error", `Automatic entry for ${signal.symbol} failed: ${publicError(error)}`);
    }
    throw error;
  }
}

export interface ManualOrderInput {
  symbol: string;
  direction: "LONG" | "SHORT";
  orderType: "MARKET" | "LIMIT";
  sizeMode: "quantity" | "risk";
  quantity?: number;
  riskPercent?: number;
  limitPrice?: number;
  leverage: number;
  marginMode: "ISOLATED" | "CROSSED";
  stopLoss: number;
  takeProfits: number[];
}

export async function submitManualOrder(input: ManualOrderInput): Promise<{
  success: boolean;
  submitted: boolean;
  executed: boolean;
  orderId: number;
  status: string;
  executedQuantity: number;
  message: string;
}> {
  const settings = readSettings();
  if (settings.environment === "real" &&
      (!config.enableLiveTrading || !settings.liveTradingEnabled)) {
    throw new HttpError(403, "Real trading is locked by the deployment or account safety setting.");
  }
  const credentials = getSavedCredentials();
  if (!credentials) throw new HttpError(409, "Connect your Binance credentials before placing a manual order.");
  if (credentials.environment !== settings.environment) {
    throw new HttpError(409, "The Binance API connection does not match your selected environment.");
  }

  const account = await syncAccount();
  if (!account.connected || account.availableMargin === null || account.walletBalance === null) {
    throw new HttpError(409, "Binance did not return an available balance.");
  }
  if (account.positions.some((position) => position.symbol === input.symbol)) {
    throw new HttpError(409, `A position already exists for ${input.symbol}; reconcile or close it before adding another.`);
  }
  const expectedSide = input.direction === "LONG" ? "BUY" : "SELL";
  const pendingOrders = await futuresRequest<ExchangeOrder[]>(
    credentials,
    "GET",
    "/fapi/v1/openOrders",
    { symbol: input.symbol },
  );
  if (pendingOrders.some((order) =>
    order.type === "LIMIT" &&
    order.side === expectedSide &&
    (order.status === "NEW" || order.status === "PARTIALLY_FILLED") &&
    order.reduceOnly !== true &&
    order.reduceOnly !== "true",
  )) {
    throw new HttpError(409, `A pending ${input.direction} entry order already exists for ${input.symbol}.`);
  }
  const filters = await exchangeFilters(input.symbol, input.orderType === "MARKET");
  const ticker = await publicFuturesRequest<{ price: string }>(
    settings.environment,
    `/fapi/v1/ticker/price?symbol=${encodeURIComponent(input.symbol)}`,
  );
  const referencePrice = input.orderType === "LIMIT" ? Number(input.limitPrice) : Number(ticker.price);
  if (!Number.isFinite(referencePrice) || referencePrice <= 0) {
    throw new HttpError(502, `Binance returned an invalid reference price for ${input.symbol}.`);
  }
  if (referencePrice < filters.minPrice || referencePrice > filters.maxPrice) {
    throw new HttpError(400, `Price is outside Binance's PRICE_FILTER range for ${input.symbol}.`);
  }
  const stopLoss = Number(formatPrice(input.stopLoss, filters.tickSize));
  if (stopLoss < filters.minPrice || stopLoss > filters.maxPrice) {
    throw new HttpError(400, `Stop Loss is outside Binance's PRICE_FILTER range for ${input.symbol}.`);
  }
  if ((input.direction === "LONG" && stopLoss >= referencePrice) ||
      (input.direction === "SHORT" && stopLoss <= referencePrice)) {
    throw new HttpError(400, "Stop Loss must be below the entry price for LONG and above it for SHORT.");
  }
  const targets = input.takeProfits.map((target) => Number(formatPrice(target, filters.tickSize)));
  if (targets.some((target) => target < filters.minPrice || target > filters.maxPrice)) {
    throw new HttpError(400, `A Take Profit is outside Binance's PRICE_FILTER range for ${input.symbol}.`);
  }
  if (targets.some((target) =>
    input.direction === "LONG" ? target <= referencePrice : target >= referencePrice,
  )) {
    throw new HttpError(400, "Take Profit levels must be beyond the entry in the trade direction.");
  }

  const riskDistance = Math.abs(referencePrice - stopLoss);
  const rawQuantity = input.sizeMode === "risk"
    ? (account.walletBalance * Number(input.riskPercent) / 100) / riskDistance
    : Number(input.quantity);
  const quantity = Number(formatStep(rawQuantity, filters.stepSize));
  if (!Number.isFinite(quantity) || quantity < filters.minQty || quantity > filters.maxQty) {
    throw new HttpError(400, `Quantity does not meet Binance's LOT_SIZE / MARKET_LOT_SIZE filters for ${input.symbol}.`);
  }
  const notional = quantity * referencePrice;
  if (notional < filters.minNotional) {
    throw new HttpError(400, `Order notional ${notional.toFixed(4)} USDT is below Binance's ${filters.minNotional} USDT minimum.`);
  }
  const requiredMargin = notional / input.leverage;
  if (requiredMargin > account.availableMargin * 0.98) {
    throw new HttpError(409, "The order exceeds available margin after the safety reserve.");
  }

  await futuresRequest(credentials, "POST", "/fapi/v1/leverage", {
    symbol: input.symbol,
    leverage: input.leverage,
  });
  try {
    await futuresRequest(credentials, "POST", "/fapi/v1/marginType", {
      symbol: input.symbol,
      marginType: input.marginMode,
    });
  } catch (error) {
    if (!(error instanceof HttpError) || !/no need to change margin type/i.test(error.message)) {
      throw error;
    }
  }
  const dualMode = await futuresRequest<{ dualSidePosition: boolean }>(
    credentials,
    "GET",
    "/fapi/v1/positionSide/dual",
  );
  const side = input.direction === "LONG" ? "BUY" : "SELL";
  const clientId = `manual_${randomUUID().replaceAll("-", "").slice(0, 25)}`;
  const orderParams: Record<string, string | number | boolean> = {
    symbol: input.symbol,
    side,
    type: input.orderType,
    quantity: formatStep(quantity, filters.stepSize),
    newClientOrderId: clientId,
    ...(dualMode.dualSidePosition ? { positionSide: input.direction } : {}),
    ...(input.orderType === "LIMIT"
      ? { price: formatPrice(referencePrice, filters.tickSize), timeInForce: "GTC" }
      : { newOrderRespType: "RESULT" }),
  };
  const order = await futuresRequest<ExchangeOrder>(
    credentials,
    "POST",
    "/fapi/v1/order",
    orderParams,
  );
  const orderId = Number(order.orderId);
  if (!Number.isSafeInteger(orderId) || orderId <= 0) {
    throw new HttpError(502, "Binance did not confirm the manual order with an order ID.");
  }
  saveOrder(input.symbol, order, side, `MANUAL_${input.orderType}`);
  const filled = Number(order.executedQty ?? 0);
  const averagePrice = Number(order.avgPrice ?? referencePrice);
  let stopOrderId: number | string | null = null;
  const tpOrderIds: Array<number | string | null> = [null, null, null];
  if (filled > 0 && Number.isFinite(averagePrice) && averagePrice > 0) {
    run(
      `INSERT INTO trade_history(symbol,direction,status,entry,exit,quantity,leverage,pnl,exchange_order_id,created_at)
       VALUES (?,?,'open',?,NULL,?,?,0,?,?)`,
      [
        input.symbol,
        input.direction,
        averagePrice,
        filled,
        input.leverage,
        String(orderId),
        new Date().toISOString(),
      ],
    );
    const exitSide = input.direction === "LONG" ? "SELL" : "BUY";
    try {
      const stop = await futuresRequest<ExchangeOrder>(
        credentials,
        "POST",
        "/fapi/v1/order",
        {
          symbol: input.symbol,
          side: exitSide,
          type: "STOP_MARKET",
          stopPrice: formatPrice(stopLoss, filters.tickSize),
          closePosition: true,
          workingType: "MARK_PRICE",
          ...(dualMode.dualSidePosition ? { positionSide: input.direction } : {}),
          newClientOrderId: `manual_sl_${orderId}`.slice(0, 36),
        },
      );
      if (!Number.isSafeInteger(Number(stop.orderId)) || Number(stop.orderId) <= 0) {
        throw new HttpError(502, "Binance did not confirm the protective Stop Loss.");
      }
      saveOrder(input.symbol, stop, exitSide, "STOP_MARKET");
      stopOrderId = stop.orderId;
    } catch (error) {
      await closeExchangePosition(input.symbol, input.direction).catch(() => undefined);
      writeSettings({ ...readSettings(), botStatus: "emergency", autoTrading: false });
      log("error", `Manual ${input.symbol} entry had no confirmed protective stop; emergency close was attempted.`);
      throw new HttpError(502, `Protective Stop Loss failed; an emergency close was attempted: ${publicError(error)}`);
    }
    const partial = Number(formatStep(filled / Math.max(targets.length, 1), filters.stepSize));
    for (let index = 0; index < targets.length; index += 1) {
      const targetQty = index === targets.length - 1
        ? Number(formatStep(filled - partial * index, filters.stepSize))
        : partial;
      if (targetQty < filters.minQty) continue;
      try {
        const targetOrder = await futuresRequest<ExchangeOrder>(
          credentials,
          "POST",
          "/fapi/v1/order",
          {
            symbol: input.symbol,
            side: exitSide,
            type: "TAKE_PROFIT_MARKET",
            stopPrice: formatPrice(targets[index]!, filters.tickSize),
            quantity: formatStep(targetQty, filters.stepSize),
            ...(dualMode.dualSidePosition ? { positionSide: input.direction } : { reduceOnly: true }),
            workingType: "MARK_PRICE",
            newClientOrderId: `manual_tp${index + 1}_${orderId}`.slice(0, 36),
          },
        );
        saveOrder(input.symbol, targetOrder, exitSide, `TAKE_PROFIT_${index + 1}`);
        tpOrderIds[index] = targetOrder.orderId;
      } catch (error) {
        log("warning", `Manual position ${input.symbol} is protected by its Stop Loss; TP${index + 1} was not accepted by Binance.`);
      }
    }
  }
  saveProtectionRecord({
    symbol: input.symbol,
    direction: input.direction,
    entryOrderId: orderId,
    entryPrice: averagePrice,
    stopLoss,
    takeProfits: targets,
    stopOrderId,
    tpOrderIds,
    protectedQuantity: filled,
  });
  const executed = filled > 0;
  return {
    success: executed,
    submitted: true,
    executed,
    orderId,
    status: order.status,
    executedQuantity: filled,
    message: executed
      ? `Binance confirmed ${filled} ${input.symbol} contracts executed. Protective Stop Loss was confirmed.`
      : `Binance confirmed order ${orderId} as ${order.status}; no execution is reported yet.`,
  };
}

function publicError(error: unknown): string {
  return error instanceof HttpError
    ? error.message
    : "Exchange operation failed. Review Binance status and the server logs.";
}

export async function closeExchangePosition(
  symbol: string,
  direction?: "LONG" | "SHORT",
): Promise<{
  success: boolean;
  message: string;
  orderId: number | null;
}> {
  const credentials = getSavedCredentials();
  if (!credentials) throw new HttpError(409, "Binance API is not connected.");
  const account = await syncAccount();
  const positions = account.positions.filter(
    (item) => item.symbol === symbol && (!direction || item.direction === direction),
  );
  if (!positions.length) throw new HttpError(409, `No open position exists for ${symbol}.`);
  const filters = await exchangeFilters(symbol, true);
  const mode = await futuresRequest<{ dualSidePosition: boolean }>(
    credentials,
    "GET",
    "/fapi/v1/positionSide/dual",
  );
  let finalOrderId: number | null = null;
  for (const position of positions) {
    const side = position.direction === "LONG" ? "SELL" : "BUY";
    const result = await futuresRequest<ExchangeOrder>(
      credentials,
      "POST",
      "/fapi/v1/order",
      {
        symbol,
        side,
        type: "MARKET",
        quantity: formatStep(position.quantity, filters.stepSize),
        ...(mode.dualSidePosition
          ? { positionSide: position.direction }
          : { reduceOnly: true }),
        newOrderRespType: "RESULT",
        newClientOrderId: `close_${randomUUID().replaceAll("-", "").slice(0, 25)}`,
      },
    );
    const executedQuantity = Number(result.executedQty ?? 0);
    if (!Number.isSafeInteger(Number(result.orderId)) || Number(result.orderId) <= 0 || executedQuantity <= 0) {
      throw new HttpError(502, `Binance has not confirmed an executed close for ${symbol} ${position.direction}.`);
    }
    finalOrderId = Number(result.orderId);
    saveOrder(symbol, result, side, "MARKET_CLOSE");
    const price = Number(result.avgPrice ?? position.markPrice);
    const pnl = position.direction === "LONG"
      ? (price - position.entryPrice) * executedQuantity
      : (position.entryPrice - price) * executedQuantity;
    if (executedQuantity >= position.quantity - Number(filters.stepSize)) {
      const trade = first<{ id: number }>(
        "SELECT id FROM trade_history WHERE symbol = ? AND direction = ? AND status = 'open' ORDER BY id DESC LIMIT 1",
        [symbol, position.direction],
      );
      if (trade) {
        run(
          "UPDATE trade_history SET status = 'closed', exit = ?, pnl = ?, closed_at = ? WHERE id = ?",
          [price, pnl, new Date().toISOString(), trade.id],
        );
      }
    }
  }
  await futuresRequest(credentials, "DELETE", "/fapi/v1/allOpenOrders", { symbol }).catch(() => {
    log("warning", `Close order for ${symbol} was confirmed; one or more obsolete orders still need reconciliation.`);
  });
  run("UPDATE signals SET status = 'closed' WHERE symbol = ? AND status = 'open'", [symbol]);
  await syncAccount();
  log("trade", `Binance confirmed a close execution for ${symbol}.`);
  return {
    success: true,
    message: `Binance confirmed the close execution for ${symbol}.`,
    orderId: finalOrderId,
  };
}

export async function modifyPositionProtection(
  symbol: string,
  direction: "LONG" | "SHORT",
  stopLoss: number,
  takeProfits: number[],
): Promise<{ success: boolean; message: string }> {
  const credentials = getSavedCredentials();
  if (!credentials) throw new HttpError(409, "Binance API is not connected.");
  const account = await syncAccount();
  const position = account.positions.find(
    (item) => item.symbol === symbol && item.direction === direction,
  );
  if (!position) throw new HttpError(409, `No ${direction} position exists for ${symbol}.`);
  const filters = await exchangeFilters(symbol);
  const normalizedStop = Number(formatPrice(stopLoss, filters.tickSize));
  if (direction === "LONG" ? normalizedStop >= position.markPrice : normalizedStop <= position.markPrice) {
    throw new HttpError(400, "Stop Loss must remain on the protective side of the current mark price.");
  }
  const dualMode = await futuresRequest<{ dualSidePosition: boolean }>(
    credentials,
    "GET",
    "/fapi/v1/positionSide/dual",
  );
  const exitSide = direction === "LONG" ? "SELL" : "BUY";
  const open = await futuresRequest<ExchangeOrder[]>(
    credentials,
    "GET",
    "/fapi/v1/openOrders",
    { symbol },
  );
  const matching = open.filter((order) =>
    !dualMode.dualSidePosition || order.positionSide === direction,
  );
  const oldStops = matching.filter((order) =>
    order.type === "STOP_MARKET" && Number(order.stopPrice) > 0,
  );
  const oldStopPrices = oldStops.map((order) => Number(order.stopPrice));
  if (oldStopPrices.length && (
    direction === "LONG"
      ? normalizedStop < Math.max(...oldStopPrices)
      : normalizedStop > Math.min(...oldStopPrices)
  )) {
    throw new HttpError(400, "The requested Stop Loss would increase risk; it may only stay the same or move toward profit.");
  }
  const targets = takeProfits.map((target) => Number(formatPrice(target, filters.tickSize)));
  if (targets.some((target) => direction === "LONG" ? target <= position.markPrice : target >= position.markPrice)) {
    throw new HttpError(400, "Take Profit levels must be beyond the current price in the trade direction.");
  }
  if (targets.some((target, index) => index > 0 && (
    direction === "LONG" ? target <= targets[index - 1]! : target >= targets[index - 1]!
  ))) {
    throw new HttpError(400, "Take Profit levels must be ordered from nearest to farthest.");
  }
  const newStop = await futuresRequest<ExchangeOrder>(
    credentials,
    "POST",
    "/fapi/v1/order",
    {
      symbol,
      side: exitSide,
      type: "STOP_MARKET",
      stopPrice: formatPrice(normalizedStop, filters.tickSize),
      closePosition: true,
      workingType: "MARK_PRICE",
      ...(dualMode.dualSidePosition ? { positionSide: direction } : {}),
      newClientOrderId: `protect_sl_${randomUUID().replaceAll("-", "").slice(0, 24)}`,
    },
  );
  if (!Number.isSafeInteger(Number(newStop.orderId)) || Number(newStop.orderId) <= 0) {
    throw new HttpError(502, "Binance did not confirm the replacement Stop Loss.");
  }
  const verify = await futuresRequest<ExchangeOrder[]>(
    credentials,
    "GET",
    "/fapi/v1/openOrders",
    { symbol },
  );
  if (!verify.some((order) => Number(order.orderId) === Number(newStop.orderId))) {
    throw new HttpError(502, "The replacement Stop Loss could not be verified as active.");
  }
  saveOrder(symbol, newStop, exitSide, "STOP_MARKET");
  for (const oldStop of oldStops) {
    if (Number(oldStop.orderId) === Number(newStop.orderId)) continue;
    await futuresRequest(credentials, "DELETE", "/fapi/v1/order", {
      symbol,
      orderId: oldStop.orderId,
    });
  }

  const oldTargets = matching.filter((order) =>
    order.type === "TAKE_PROFIT_MARKET",
  );
  for (const oldTarget of oldTargets) {
    await futuresRequest(credentials, "DELETE", "/fapi/v1/order", {
      symbol,
      orderId: oldTarget.orderId,
    });
  }
  const part = Number(formatStep(position.quantity / Math.max(targets.length, 1), filters.stepSize));
  for (let index = 0; index < targets.length; index += 1) {
    const quantity = index === targets.length - 1
      ? Number(formatStep(position.quantity - part * index, filters.stepSize))
      : part;
    if (quantity < filters.minQty) continue;
    const target = await futuresRequest<ExchangeOrder>(
      credentials,
      "POST",
      "/fapi/v1/order",
      {
        symbol,
        side: exitSide,
        type: "TAKE_PROFIT_MARKET",
        stopPrice: formatPrice(targets[index]!, filters.tickSize),
        quantity: formatStep(quantity, filters.stepSize),
        ...(dualMode.dualSidePosition ? { positionSide: direction } : { reduceOnly: true }),
        workingType: "MARK_PRICE",
        newClientOrderId: `protect_tp${index + 1}_${randomUUID().replaceAll("-", "").slice(0, 22)}`,
      },
    );
    saveOrder(symbol, target, exitSide, `TAKE_PROFIT_${index + 1}`);
  }
  return { success: true, message: `Binance confirmed the replacement Stop Loss for ${symbol}; obsolete orders were reconciled.` };
}

export async function maintainTradeProtection(): Promise<void> {
  const credentials = getSavedCredentials();
  if (!credentials) return;
  const records = all<Record<string, unknown>>(
    "SELECT * FROM trade_protection ORDER BY updated_at ASC LIMIT 100",
  );
  const account = await syncAccount();
  const settings = readSettings();
  for (const raw of records) {
    const record = {
      id: Number(raw.id),
      symbol: String(raw.symbol),
      direction: String(raw.direction) as "LONG" | "SHORT",
      entryOrderId: String(raw.entry_order_id),
      entryPrice: Number(raw.entry_price),
      stopLoss: Number(raw.stop_loss),
      tpPrices: [
        raw.tp1_price === null ? null : Number(raw.tp1_price),
        raw.tp2_price === null ? null : Number(raw.tp2_price),
        raw.tp3_price === null ? null : Number(raw.tp3_price),
      ],
      stopOrderId: raw.stop_order_id == null ? null : String(raw.stop_order_id),
      tpOrderIds: [
        raw.tp1_order_id == null ? null : String(raw.tp1_order_id),
        raw.tp2_order_id == null ? null : String(raw.tp2_order_id),
        raw.tp3_order_id == null ? null : String(raw.tp3_order_id),
      ],
      tpDone: [Boolean(raw.tp1_done), Boolean(raw.tp2_done), Boolean(raw.tp3_done)],
      protectedQuantity: Number(raw.protected_quantity),
    };
    try {
      const position = account.positions.find(
        (item) => item.symbol === record.symbol && item.direction === record.direction,
      );
      const entryOrder = await futuresRequest<ExchangeOrder & { status: string }>(
        credentials,
        "GET",
        "/fapi/v1/order",
        { symbol: record.symbol, orderId: record.entryOrderId },
      );
      const executedQuantity = Number(entryOrder.executedQty ?? 0);
      if (!position) {
        const open = await futuresRequest<ExchangeOrder[]>(
          credentials,
          "GET",
          "/fapi/v1/openOrders",
          { symbol: record.symbol },
        ).catch(() => []);
        const oldIds = [record.stopOrderId, ...record.tpOrderIds].filter(Boolean);
        for (const id of oldIds) {
          if (!open.some((order) => String(order.orderId) === id)) continue;
          await futuresRequest(credentials, "DELETE", "/fapi/v1/order", {
            symbol: record.symbol,
            orderId: id!,
          }).catch(() => undefined);
        }
        continue;
      }
      if (executedQuantity > 0) {
        const savedTrade = first<{ id: number }>(
          "SELECT id FROM trade_history WHERE exchange_order_id = ? AND status = 'open' ORDER BY id DESC LIMIT 1",
          [record.entryOrderId],
        );
        if (!savedTrade) {
          run(
            `INSERT INTO trade_history(symbol,direction,status,entry,exit,quantity,leverage,pnl,exchange_order_id,created_at)
             VALUES (?,?,'open',?,NULL,?,?,0,?,?)`,
            [
              record.symbol,
              record.direction,
              Number(entryOrder.avgPrice ?? record.entryPrice),
              executedQuantity,
              position.leverage,
              record.entryOrderId,
              new Date().toISOString(),
            ],
          );
        } else {
          run("UPDATE trade_history SET quantity = ? WHERE id = ?", [
            position.quantity,
            savedTrade.id,
          ]);
        }
      }

      const filters = await exchangeFilters(record.symbol, true);
      const dualMode = await futuresRequest<{ dualSidePosition: boolean }>(
        credentials,
        "GET",
        "/fapi/v1/positionSide/dual",
      );
      const exitSide = record.direction === "LONG" ? "SELL" : "BUY";
      let active = await futuresRequest<ExchangeOrder[]>(
        credentials,
        "GET",
        "/fapi/v1/openOrders",
        { symbol: record.symbol },
      );
      const belongsToPosition = (order: ExchangeOrder) =>
        !dualMode.dualSidePosition || order.positionSide === record.direction;
      let currentStopId = record.stopOrderId;
      const stopStillOpen = currentStopId && active.some(
        (order) => String(order.orderId) === currentStopId && belongsToPosition(order),
      );
      if (!stopStillOpen) {
        const stopAlreadyTriggered =
          record.direction === "LONG"
            ? record.stopLoss >= position.markPrice
            : record.stopLoss <= position.markPrice;
        if (stopAlreadyTriggered) {
          await closeExchangePosition(record.symbol, record.direction);
          log("error", `Protection recovery closed ${record.direction} ${record.symbol}; the saved Stop Loss was already crossed.`);
          continue;
        }
        const stop = await futuresRequest<ExchangeOrder>(
          credentials,
          "POST",
          "/fapi/v1/order",
          {
            symbol: record.symbol,
            side: exitSide,
            type: "STOP_MARKET",
            stopPrice: formatPrice(record.stopLoss, filters.tickSize),
            closePosition: true,
            workingType: "MARK_PRICE",
            ...(dualMode.dualSidePosition ? { positionSide: record.direction } : {}),
            newClientOrderId: `recover_sl_${record.entryOrderId}`.slice(0, 36),
          },
        );
        if (!Number.isSafeInteger(Number(stop.orderId)) || Number(stop.orderId) <= 0) {
          throw new HttpError(502, "Binance did not confirm recovered Stop Loss protection.");
        }
        active = await futuresRequest<ExchangeOrder[]>(
          credentials,
          "GET",
          "/fapi/v1/openOrders",
          { symbol: record.symbol },
        );
        if (!active.some((order) => Number(order.orderId) === Number(stop.orderId))) {
          throw new HttpError(502, "Recovered Stop Loss was not present in Binance open orders.");
        }
        if (currentStopId) {
          await futuresRequest(credentials, "DELETE", "/fapi/v1/order", {
            symbol: record.symbol,
            orderId: currentStopId,
          }).catch(() => undefined);
        }
        saveOrder(record.symbol, stop, exitSide, "STOP_MARKET");
        currentStopId = String(stop.orderId);
        run(
          "UPDATE trade_protection SET stop_order_id = ?, updated_at = ? WHERE id = ?",
          [currentStopId, new Date().toISOString(), record.id],
        );
      }

      const targetOrderStates: Array<string | null> = [];
      for (let index = 0; index < 3; index += 1) {
        const orderId = record.tpOrderIds[index];
        if (!orderId) {
          targetOrderStates[index] = null;
          continue;
        }
        const state = await futuresRequest<ExchangeOrder & { status: string }>(
          credentials,
          "GET",
          "/fapi/v1/order",
          { symbol: record.symbol, orderId },
        ).catch(() => null);
        targetOrderStates[index] = state?.status ?? null;
        if (state?.status === "FILLED" && !record.tpDone[index]) {
          record.tpDone[index] = true;
          run(
            `UPDATE trade_protection SET tp${index + 1}_done = 1, updated_at = ? WHERE id = ?`,
            [new Date().toISOString(), record.id],
          );
        }
      }

      if (record.tpPrices[2] !== null && targetOrderStates[2] === "FILLED") {
        await closeExchangePosition(record.symbol, record.direction).catch(() => undefined);
        await futuresRequest(credentials, "DELETE", "/fapi/v1/allOpenOrders", {
          symbol: record.symbol,
        }).catch(() => undefined);
        log("trade", `TP3 execution detected for ${record.direction} ${record.symbol}; remaining position was closed and obsolete orders canceled.`);
        continue;
      }

      const breakEvenTarget = record.tpDone[1]
        ? record.tpPrices[0]
        : record.tpDone[0]
          ? record.entryPrice
          : null;
      if (breakEvenTarget !== null) {
        const improvesStop = record.direction === "LONG"
          ? breakEvenTarget > record.stopLoss
          : breakEvenTarget < record.stopLoss;
        if (improvesStop) {
          const previousStopId = currentStopId;
          currentStopId = await moveStopLoss(
            credentials,
            record,
            position,
            breakEvenTarget,
            currentStopId,
            filters.tickSize,
            dualMode.dualSidePosition,
          );
          if (currentStopId && currentStopId !== previousStopId) {
            record.stopLoss = breakEvenTarget;
          }
        }
      }

      const trailArmed = settings.trailingStopEnabled &&
        (settings.trailingActivation === "TP1" ? record.tpDone[0] : record.tpDone[1]);
      if (trailArmed) {
        const distance = settings.trailingStopDistancePct / 100;
        const trailingStop = record.direction === "LONG"
          ? position.markPrice * (1 - distance)
          : position.markPrice * (1 + distance);
        const improves = record.direction === "LONG"
          ? trailingStop > record.stopLoss
          : trailingStop < record.stopLoss;
        if (improves) {
          const previousStopId = currentStopId;
          currentStopId = await moveStopLoss(
            credentials,
            record,
            position,
            trailingStop,
            currentStopId,
            filters.tickSize,
            dualMode.dualSidePosition,
          );
          if (currentStopId && currentStopId !== previousStopId) {
            record.stopLoss = trailingStop;
          }
        }
      }

      const needsTargetRefresh = executedQuantity > record.protectedQuantity + Number(filters.stepSize);
      if (needsTargetRefresh) {
        for (let index = 0; index < 3; index += 1) {
          const id = record.tpOrderIds[index];
          if (!id || record.tpDone[index]) continue;
          await futuresRequest(credentials, "DELETE", "/fapi/v1/order", {
            symbol: record.symbol,
            orderId: id,
          }).catch(() => undefined);
          record.tpOrderIds[index] = null;
        }
      }
      const activeTargets = record.tpPrices
        .map((price, index) => ({ price, index }))
        .filter((item) => item.price !== null && !record.tpDone[item.index]);
      const baseQuantity = Math.max(position.quantity, executedQuantity);
      for (let activeIndex = 0; activeIndex < activeTargets.length; activeIndex += 1) {
        const { price, index } = activeTargets[activeIndex]!;
        if (record.tpOrderIds[index]) continue;
        const isLast = activeIndex === activeTargets.length - 1;
        const quantity = isLast
          ? Number(formatStep(baseQuantity - Number(formatStep(baseQuantity / activeTargets.length, filters.stepSize)) * (activeTargets.length - 1), filters.stepSize))
          : Number(formatStep(baseQuantity / activeTargets.length, filters.stepSize));
        if (quantity < filters.minQty) continue;
        const targetOrder = await futuresRequest<ExchangeOrder>(
          credentials,
          "POST",
          "/fapi/v1/order",
          {
            symbol: record.symbol,
            side: exitSide,
            type: "TAKE_PROFIT_MARKET",
            stopPrice: formatPrice(price!, filters.tickSize),
            quantity: formatStep(quantity, filters.stepSize),
            ...(dualMode.dualSidePosition
              ? { positionSide: record.direction }
              : { reduceOnly: true }),
            workingType: "MARK_PRICE",
            newClientOrderId: `recover_tp${index + 1}_${record.entryOrderId}_${Math.floor(executedQuantity * 1000)}`.slice(0, 36),
          },
        );
        if (!Number.isSafeInteger(Number(targetOrder.orderId)) || Number(targetOrder.orderId) <= 0) {
          throw new HttpError(502, `Binance did not confirm recovered TP${index + 1}.`);
        }
        saveOrder(record.symbol, targetOrder, exitSide, `TAKE_PROFIT_${index + 1}`);
        record.tpOrderIds[index] = String(targetOrder.orderId);
      }
      run(
        `UPDATE trade_protection SET stop_loss = ?, stop_order_id = ?, tp1_order_id = ?, tp2_order_id = ?, tp3_order_id = ?, protected_quantity = ?, updated_at = ? WHERE id = ?`,
        [
          record.stopLoss,
          currentStopId,
          record.tpOrderIds[0],
          record.tpOrderIds[1],
          record.tpOrderIds[2],
          Math.max(record.protectedQuantity, executedQuantity),
          new Date().toISOString(),
          record.id,
        ],
      );
    } catch (error) {
      log("error", `Trade protection reconciliation failed for ${record.symbol}: ${publicError(error)}`);
      const current = account.positions.find(
        (item) => item.symbol === record.symbol && item.direction === record.direction,
      );
      if (current) {
        const activeOrders = await futuresRequest<ExchangeOrder[]>(
          credentials,
          "GET",
          "/fapi/v1/openOrders",
          { symbol: record.symbol },
        ).catch(() => []);
        const hasActiveProtection = activeOrders.some((order) =>
          order.type === "STOP_MARKET" &&
          (order.closePosition === true || order.closePosition === "true") &&
          (order.side === (record.direction === "LONG" ? "SELL" : "BUY")) &&
          (order.positionSide === undefined || order.positionSide === record.direction),
        );
        if (hasActiveProtection) continue;
        await closeExchangePosition(record.symbol, record.direction).catch(() => undefined);
        log("error", `Emergency close attempted for ${record.symbol} because protection could not be recovered.`);
      }
    }
  }

  const knownPositions = new Set(
    records.map((record) => `${String(record.symbol)}:${String(record.direction)}`),
  );
  for (const position of account.positions) {
    if (knownPositions.has(`${position.symbol}:${position.direction}`)) continue;
    try {
      const [orders, dualMode] = await Promise.all([
        futuresRequest<ExchangeOrder[]>(
          credentials,
          "GET",
          "/fapi/v1/openOrders",
          { symbol: position.symbol },
        ),
        futuresRequest<{ dualSidePosition: boolean }>(
          credentials,
          "GET",
          "/fapi/v1/positionSide/dual",
        ),
      ]);
      const stop = orders.find((order) =>
        order.type === "STOP_MARKET" &&
        (order.closePosition === true || order.closePosition === "true") &&
        order.side === (position.direction === "LONG" ? "SELL" : "BUY") &&
        (!dualMode.dualSidePosition || order.positionSide === position.direction) &&
        Number(order.stopPrice) > 0,
      );
      if (stop) {
        saveProtectionRecord({
          symbol: position.symbol,
          direction: position.direction,
          entryOrderId: `reconciled_${position.symbol}_${position.direction}_${Date.now()}`,
          entryPrice: position.entryPrice,
          stopLoss: Number(stop.stopPrice),
          takeProfits: [],
          stopOrderId: stop.orderId,
          protectedQuantity: position.quantity,
        });
        log("warning", `An existing protective Stop Loss was linked to the untracked ${position.direction} ${position.symbol} position.`);
      } else {
        await closeExchangePosition(position.symbol, position.direction);
        log("error", `Unprotected ${position.direction} ${position.symbol} position was emergency-closed because no active protective Stop Loss could be recovered.`);
      }
    } catch (error) {
      log("error", `Could not verify protection for untracked ${position.symbol}; emergency close attempted: ${publicError(error)}`);
      await closeExchangePosition(position.symbol, position.direction).catch(() => undefined);
    }
  }
}

async function moveStopLoss(
  credentials: NonNullable<ReturnType<typeof getSavedCredentials>>,
  record: { symbol: string; direction: "LONG" | "SHORT"; entryOrderId: string },
  position: Awaited<ReturnType<typeof syncAccount>>["positions"][number],
  requestedStop: number,
  oldStopId: string | null,
  tickSize: string,
  hedgeMode: boolean,
): Promise<string> {
  const stop = Number(formatPrice(requestedStop, tickSize));
  if (record.direction === "LONG" ? stop >= position.markPrice : stop <= position.markPrice) {
    return oldStopId ?? "";
  }
  const result = await futuresRequest<ExchangeOrder>(
    credentials,
    "POST",
    "/fapi/v1/order",
    {
      symbol: record.symbol,
      side: record.direction === "LONG" ? "SELL" : "BUY",
      type: "STOP_MARKET",
      stopPrice: formatPrice(stop, tickSize),
      closePosition: true,
      workingType: "MARK_PRICE",
      ...(hedgeMode ? { positionSide: record.direction } : {}),
      newClientOrderId: `move_sl_${record.entryOrderId}_${Math.floor(stop / Number(tickSize))}`.slice(0, 36),
    },
  );
  if (!Number.isSafeInteger(Number(result.orderId)) || Number(result.orderId) <= 0) {
    throw new HttpError(502, "Binance did not confirm a protective Stop Loss modification.");
  }
  const open = await futuresRequest<ExchangeOrder[]>(
    credentials,
    "GET",
    "/fapi/v1/openOrders",
    { symbol: record.symbol },
  );
  if (!open.some((order) => Number(order.orderId) === Number(result.orderId))) {
    throw new HttpError(502, "The replacement Stop Loss was not found among active Binance orders.");
  }
  if (oldStopId) {
    await futuresRequest(credentials, "DELETE", "/fapi/v1/order", {
      symbol: record.symbol,
      orderId: oldStopId,
    }).catch(() => undefined);
  }
  saveOrder(
    record.symbol,
    result,
    record.direction === "LONG" ? "SELL" : "BUY",
    "STOP_MARKET",
  );
  return String(result.orderId);
}

export async function listExchangeOrders() {
  const credentials = getSavedCredentials();
  if (!credentials) return [];
  const orders = await futuresRequest<Array<{
    symbol: string;
    orderId: number;
    side: string;
    type: string;
    status: string;
    origQty: string;
    price: string;
    updateTime: number;
  }>>(credentials, "GET", "/fapi/v1/openOrders");
  return orders.map((order) => ({
    symbol: order.symbol,
    orderId: order.orderId,
    side: order.side,
    type: order.type,
    status: order.status,
    quantity: Number(order.origQty),
    price: Number(order.price),
    updateTime: order.updateTime,
  }));
}

export async function setExchangeLeverage(symbol: string, leverage: number) {
  const credentials = getSavedCredentials();
  if (!credentials) throw new HttpError(409, "Connect Binance API before changing leverage.");
  const result = await futuresRequest<{ leverage: number }>(
    credentials,
    "POST",
    "/fapi/v1/leverage",
    { symbol, leverage },
  );
  return { success: true, message: `${symbol} leverage set to ${result.leverage}x.`, orderId: null };
}

export async function setExchangeMarginMode(
  symbol: string,
  marginMode: "ISOLATED" | "CROSSED",
) {
  const credentials = getSavedCredentials();
  if (!credentials) throw new HttpError(409, "Connect Binance API before changing margin mode.");
  try {
    await futuresRequest(credentials, "POST", "/fapi/v1/marginType", {
      symbol,
      marginType: marginMode,
    });
  } catch (error) {
    if (!(error instanceof HttpError) || !/no need to change margin type/i.test(error.message)) {
      throw error;
    }
  }
  return { success: true, message: `${symbol} margin mode set to ${marginMode}.`, orderId: null };
}

export async function validateCredentials(
  apiKey: string,
  apiSecret: string,
  environment: "testnet" | "real",
): Promise<void> {
  const account = await futuresRequest<{ canTrade: boolean }>(
    { apiKey, apiSecret, environment },
    "GET",
    "/fapi/v2/account",
  );
  if (account.canTrade === false) {
    throw new HttpError(403, "The Binance API key does not have USDT-M futures trading enabled.");
  }
}

export function persistCredentials(
  apiKeyCiphertext: string,
  apiSecretCiphertext: string,
  environment: "testnet" | "real",
): void {
  const now = new Date().toISOString();
  run(
    `INSERT INTO encrypted_api_credentials
      (id,api_key_ciphertext,api_secret_ciphertext,environment,validated_at,updated_at)
      VALUES (1,?,?,?,?,?)
      ON CONFLICT(id) DO UPDATE SET
        api_key_ciphertext=excluded.api_key_ciphertext,
        api_secret_ciphertext=excluded.api_secret_ciphertext,
        environment=excluded.environment,
        validated_at=excluded.validated_at,
        updated_at=excluded.updated_at`,
    [apiKeyCiphertext, apiSecretCiphertext, environment, now, now],
  );
  const settings = readSettings();
  writeSettings({ ...settings, environment });
  log("info", `Binance ${environment} credentials were validated and encrypted.`);
}

export function disconnectCredentials(): void {
  run("DELETE FROM encrypted_api_credentials WHERE id = 1");
  const settings = readSettings();
  writeSettings({ ...settings, autoTrading: false });
  log("warning", "Binance API credentials were disconnected. Automatic trading is disabled.");
}

export function createTradeRecordFromRejected(
  symbol: string,
  direction: "LONG" | "SHORT",
  entry: number,
  quantity: number,
  reason: string,
): void {
  run(
    `INSERT INTO trade_history(symbol,direction,status,entry,exit,quantity,leverage,pnl,created_at)
     VALUES (?,?,'rejected',?,NULL,?,?,0,?)`,
    [symbol, direction, entry, quantity, readSettings().leverage, new Date().toISOString()],
  );
  const id = insertId();
  log("warning", `Rejected trade ${id} (${symbol}): ${reason}`);
}
