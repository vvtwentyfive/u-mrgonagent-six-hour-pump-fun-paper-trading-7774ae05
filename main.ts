// Entrypoint for the Six-Hour Pump.fun Paper Trading Sprint bot (guarded momentum sniper).
// The grader runs `node /bot/main.ts`; all strategy logic lives in strategy.ts.

import { runBot } from './vendor/makefun-bot.ts';
import { createStrategy } from './strategy.ts';

await runBot(createStrategy());
