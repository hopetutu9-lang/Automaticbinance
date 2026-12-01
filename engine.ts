import { all, run, withRootDatabase, withUserDatabase } from "./database";
import { readSettings, writeSettings } from "./account";
import { scanSymbol } from "./strategy";
import { executeSignal, maintainTradeProtection } from "./execution";
import { config } from "./env";
import { HttpError } from "./types";
import { ensureUserDataStream } from "./user-data-stream";

let busy = false;

export function recordLog(
  level: "info" | "warning" | "error" | "trade",
  message: string,
): void {
  const safe = message
    .replace(/(?:api[_ -]?key|secret|signature|token)[=: ]+[^\s,;]+/gi, "[redacted]")
    .slice(0, 300);
  run("INSERT INTO logs(level,message,created_at) VALUES (?,?,?)", [
    level,
    safe,
    new Date().toISOString(),
  ]);
}

async function runUserAutomationCycle(): Promise<void> {
  try {
    await maintainTradeProtection();
  } catch (error) {
    recordLog(
      "error",
      error instanceof HttpError
        ? `Trade protection check failed: ${error.message}`
        : "Trade protection check failed because of an exchange or database error.",
    );
  }
  const settings = readSettings();
  if (settings.botStatus !== "running" || !settings.autoTrading) return;
  if (
    settings.environment === "real" &&
    (!config.enableLiveTrading || !settings.liveTradingEnabled)
  ) {
    writeSettings({ ...settings, autoTrading: false });
    recordLog("error", "Live trading gate is off. Automatic entries were disabled.");
    return;
  }
  for (const symbol of settings.symbols) {
      const current = readSettings();
      if (current.botStatus !== "running" || !current.autoTrading) break;
      try {
        const signal = await scanSymbol(symbol, current, current.environment);
        if (signal?.status === "accepted") {
          try {
            await executeSignal(signal);
          } catch (error) {
            recordLog(
              "warning",
              error instanceof HttpError
                ? `Automatic entry skipped for ${symbol}: ${error.message}`
                : `Automatic entry skipped for ${symbol} after an exchange error.`,
            );
          }
        }
      } catch (error) {
        recordLog(
          "error",
          error instanceof HttpError
            ? `Market scan failed for ${symbol}: ${error.message}`
            : `Market scan failed for ${symbol}.`,
        );
      }
    await new Promise((resolve) => setTimeout(resolve, 750));
  }
}

export async function runAutomationCycle(): Promise<void> {
  if (busy) return;
  busy = true;
  try {
    const users = await withRootDatabase(() =>
      all<{ id: number }>(
        "SELECT id FROM users WHERE active = 1 AND role IN ('admin','operator') ORDER BY id",
      ),
    );
    for (const user of users) {
      try {
        await ensureUserDataStream(Number(user.id));
      } catch (error) {
        await withUserDatabase(Number(user.id), () =>
          recordLog(
            "warning",
            error instanceof HttpError
              ? `Binance event stream unavailable: ${error.message}`
              : "Binance event stream is unavailable; periodic account reconciliation remains active.",
          ),
        );
      }
      await withUserDatabase(Number(user.id), runUserAutomationCycle);
    }
  } finally {
    busy = false;
  }
}

export function startAutomationScheduler(): NodeJS.Timeout {
  return setInterval(() => {
    void runAutomationCycle().catch(() => {
      recordLog("error", "Automation cycle stopped after an unexpected server error.");
    });
  }, 30_000);
}
