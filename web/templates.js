// Starting points for the builder: one per kind of rule a trader writes most.
const macd = (output) => ({ indicator: { name: 'macd', interval: '15min', fast_period: 12, slow_period: 26, signal_period: 9, output } });

export const TEMPLATES = [
  {
    label: 'Price crosses a level',
    name: 'EUR/USD breaks 1.085',
    symbols: ['EUR/USD'],
    condition: { all: [{ left: { price: {} }, op: 'crosses_above', right: { value: 1.085 } }] },
  },
  {
    label: 'RSI oversold (5min)',
    name: 'BTC/USD oversold',
    symbols: ['BTC/USD'],
    condition: { all: [{ left: { indicator: { name: 'rsi', interval: '5min', time_period: 14 } }, op: 'lt', right: { value: 30 } }] },
  },
  {
    label: 'MACD crosses signal (15min)',
    name: 'BTC/USD MACD bullish cross',
    symbols: ['BTC/USD'],
    condition: { all: [{ left: macd('macd'), op: 'crosses_above', right: macd('macd_signal') }] },
  },
  {
    label: 'Price crosses SMA 20 (daily)',
    name: 'AAPL above its 20-day average',
    symbols: ['AAPL'],
    condition: { all: [{ left: { price: {} }, op: 'crosses_above', right: { indicator: { name: 'sma', interval: '1day', time_period: 20 } } }] },
  },
  {
    label: 'Earnings beat, RSI < 45',
    name: 'Earnings beat on a pullback',
    symbols: ['AAPL', 'MSFT'],
    condition: {
      all: [
        { left: { field: 'earnings.earnings.0.surprise_prc' }, op: 'gt', right: { value: 0 } },
        { left: { indicator: { name: 'rsi', interval: '1day', time_period: 14 } }, op: 'lt', right: { value: 45 } },
      ],
    },
  },
  {
    label: 'Fresh news on a symbol',
    name: 'AAPL press release',
    symbols: ['AAPL'],
    condition: { all: [{ left: { news: {} }, op: 'gt', right: { value: 0 } }] },
  },
];
