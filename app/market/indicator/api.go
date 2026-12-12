package indicator

import (
	"fmt"
	"slices"
	"strings"
)

// apiNames are the indicators the Twelve Data API serves: the keys of its
// GET /technical_indicators response on 12.12.2026. A new API indicator is one name here.
var apiNames = strings.Fields(`
	acos ad add adosc adx adxr apo aroon aroonosc asin atan atr avg avgprice bbands beta bop cci
	ceil cmo coppock correl cos cosh crsi dema div dpo dx ema exp floor heikinashicandles hlc3
	ht_dcperiod ht_dcphase ht_phasor ht_sine ht_trendline ht_trendmode ichimoku kama keltner kst
	linearreg linearregangle linearregintercept linearregslope ln log10 ma macd macd_slope macdext
	mama mavp max maxindex mcginley_dynamic medprice mfi midpoint midprice min minindex minmax
	minmaxindex minus_di minus_dm mom mult natr obv percent_b pivot_points_hl plus_di plus_dm ppo
	roc rocp rocr rocr100 rsi rvol sar sarext sin sinh sma sqrt stddev stoch stochf stochrsi sub
	sum supertrend supertrend_heikinashicandles t3ma tan tanh tema trange trima tsf typprice ultosc
	var vwap wclprice willr wma
`)

// CheckDaily reports whether a 1day rule can read the indicator: the API serves
// the name and, of its lines, output is one that exists. The error says what to fix.
func CheckDaily(name, output string) error {
	if !slices.Contains(apiNames, name) {
		return fmt.Errorf("the API has no indicator %q: use a name of its /technical_indicators list, for example rsi, sma, ema, macd, bbands, adx, stoch, atr", name)
	}

	return CheckOutput(name, output)
}
