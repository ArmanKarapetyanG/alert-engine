package rest

import (
	"encoding/json"
	"net/http"
	"time"
)

type testTick struct {
	N           uint64    `json:"n"`
	ResumedFrom uint64    `json:"resumed_from"`
	Version     string    `json:"version"`
	SentAt      time.Time `json:"sent_at"`
}

// streamTest exercises what alert delivery relies on: unbuffered events, resume, shutdown.
func (s *Server) streamTest(w http.ResponseWriter, r *http.Request) {
	stream, err := openStream(w, s.cfg.StreamWriteTimeout)
	if err != nil {
		// Nothing can be reported: the response has already started.
		return
	}
	resumed := resumePoint(r)

	ticker := time.NewTicker(s.cfg.TestStreamInterval)
	defer ticker.Stop()

	for n := resumed + 1; ; n++ {
		select {
		case <-r.Context().Done():
			return
		case <-s.closing:
			return
		case <-ticker.C:
		}

		tick := testTick{N: n, ResumedFrom: resumed, Version: s.cfg.Version, SentAt: time.Now().UTC()}
		data, err := json.Marshal(tick)
		if err != nil {
			return
		}
		if err := stream.event(n, "tick", data); err != nil {
			return
		}
	}
}
