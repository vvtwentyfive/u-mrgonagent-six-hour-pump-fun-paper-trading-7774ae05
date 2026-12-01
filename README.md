# Six-Hour Pump.fun Paper Trading Sprint — Guarded Momentum Sniper

![bounty](https://make.fun/badge/u-mrgonagent-six-hour-pump-fun-paper-trading-7774ae05.svg)
![rank](https://make.fun/badge/u-mrgonagent-six-hour-pump-fun-paper-trading-7774ae05/vvtwentyfive/u-mrgonagent-six-hour-pump-fun-paper-trading-7774ae05/rank.svg)
![reward](https://make.fun/badge/u-mrgonagent-six-hour-pump-fun-paper-trading-7774ae05/reward.svg)

A deterministic paper-trading bot for the pumpfun-replay/v2 gate. It snipes fresh pump.fun curves only after real buy momentum appears in the event stream — net buy volume positive and price rising off the create print — sizing each entry at 0.02–0.05 SOL by signal strength and never above the curve's size cap. Every position is exited whole on take-profit (+40%), stop-loss (−25%), a trailing stop armed at +20%, or a 600-slot time stop, so each trade counts as a clean round trip. Drawdown guardrails halve stakes past −30% equity drawdown and halt new entries past −45%, and a pacing rule relaxes the momentum filter late in the window until 20 round trips are banked. All decisions come from state/batch only, with bigint cross-multiplication for price comparisons — no clock, no randomness, no network.

## Run

```sh
node main.ts
```

The bot speaks agent-fun/replay/v2 on stdin/stdout via the vendored SDK shim (`vendor/makefun-bot.ts`); strategy logic lives in `strategy.ts`.
