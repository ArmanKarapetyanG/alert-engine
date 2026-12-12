package app

import (
	"fmt"
	"log/slog"

	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"

	alertcontroller "github.com/ArmanKarapetyanG/alert-engine/app/alert/controller"
	alertrepository "github.com/ArmanKarapetyanG/alert-engine/app/alert/repository"
	alertservice "github.com/ArmanKarapetyanG/alert-engine/app/alert/service"
	dailycontroller "github.com/ArmanKarapetyanG/alert-engine/app/daily/controller"
	dailyservice "github.com/ArmanKarapetyanG/alert-engine/app/daily/service"
	dailyworker "github.com/ArmanKarapetyanG/alert-engine/app/daily/worker"
	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	marketcontroller "github.com/ArmanKarapetyanG/alert-engine/app/market/controller"
	marketservice "github.com/ArmanKarapetyanG/alert-engine/app/market/service"
	marketworker "github.com/ArmanKarapetyanG/alert-engine/app/market/worker"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	rulecontroller "github.com/ArmanKarapetyanG/alert-engine/app/rule/controller"
	rulerepository "github.com/ArmanKarapetyanG/alert-engine/app/rule/repository"
	ruleservice "github.com/ArmanKarapetyanG/alert-engine/app/rule/service"
	streamcontroller "github.com/ArmanKarapetyanG/alert-engine/app/stream/controller"
	streamrepository "github.com/ArmanKarapetyanG/alert-engine/app/stream/repository"
	streamservice "github.com/ArmanKarapetyanG/alert-engine/app/stream/service"
	streamworker "github.com/ArmanKarapetyanG/alert-engine/app/stream/worker"
	"github.com/ArmanKarapetyanG/alert-engine/internal/config"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/event"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/lifecycle"
)

// feedQueue bounds the ticks waiting between the feed and the stream event
// loop; at the bound the feed reader blocks.
const feedQueue = 16384

// wireDomains builds the domains of app/ and connects them by events: the rules
// service publishes rule changes, the stream and the daily event loops
// subscribe, the feed follows the stream loop's live symbols, and the daily
// loop hands its steps to the stream loop, the one owner of rule state. All
// market data comes from the one Twelve Data REST client. The returned workers
// start after postgres and before http, so the first request already sees every rule.
func wireDomains(cfg *config.AppConfig, logger *slog.Logger, pool *pgxpool.Pool, engine *gin.Engine) ([]lifecycle.Component, error) {
	key, err := cfg.TwelveData.Key()
	if err != nil {
		return nil, fmt.Errorf("read the Twelve Data key: %w", err)
	}

	rules := rulerepository.New(pool, logger.With("component", "rules"))
	created, deleted := &event.Topic[rule.Created]{}, &event.Topic[rule.Deleted]{}
	ruleService := ruleservice.New(rules, created, deleted)
	rulecontroller.New(ruleService, logger.With("component", "rules")).Register(engine)

	alertcontroller.New(alertservice.New(alertrepository.New(pool)), logger.With("component", "alerts")).Register(engine)

	marketData := marketservice.New(marketservice.Config{
		BaseURL:          cfg.TwelveData.RESTURL,
		APIKey:           key,
		CreditsPerMinute: cfg.TwelveData.CreditsPerMinute,
	}, logger.With("component", "twelvedata"))

	// Without a key nothing can be fetched: series warm up from ticks alone and daily rules wait.
	var history streamworker.History
	if key != "" {
		history = marketData.Background()
	}
	ticks := make(chan market.Tick, feedQueue)
	loop := streamworker.New(streamservice.New(), streamrepository.New(pool), rules, history, ticks, logger.With("component", "stream"))
	created.Subscribe(loop.RuleCreated)
	deleted.Subscribe(loop.RuleDeleted)
	streamcontroller.New(loop, logger.With("component", "stream")).Register(engine)
	components := []lifecycle.Component{{Name: "stream", Start: loop.Start, Run: loop.Run}}

	dailycontroller.New(dailyservice.New(marketData, ruleService), logger.With("component", "daily")).Register(engine)
	if key == "" {
		logger.Warn("daily rules are not evaluated: the Twelve Data key is not set")
	} else {
		// Subscribed after the stream loop: the engine watches a rule before its first daily step arrives.
		daily := dailyworker.New(marketData.Background(), rules, loop.SubmitDaily, logger.With("component", "daily"))
		created.Subscribe(daily.RuleCreated)
		deleted.Subscribe(daily.RuleDeleted)
		components = append(components, lifecycle.Component{Name: "daily", Start: daily.Start, Run: daily.Run})
	}

	if cfg.TwelveData.WSURL == "" {
		logger.Warn("the feed is off: twelveData.wsURL is empty")
		marketcontroller.New(nil).Register(engine)

		return components, nil
	}
	feed := marketworker.New(marketworker.Config{URL: cfg.TwelveData.WSURL, APIKey: key},
		loop.Symbols, loop.SymbolsChanged(), ticks, logger.With("component", "feed"))
	marketcontroller.New(feed.Status).Register(engine)

	return append(components, lifecycle.Component{Name: "feed", Run: feed.Run}), nil
}
