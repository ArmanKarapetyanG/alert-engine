package condition

import "encoding/json"

// news is the number of fresh news items of the symbol at this step: 1 at the
// step of a news item, missing at every other step. {"news": {}} gt 0 fires
// once per item.
type news struct{}

func parseNews(raw json.RawMessage, path string) (operand, error) {
	obj, err := object(raw, path)
	if err != nil || len(obj) != 0 {
		return nil, pathError(path, "must be an empty object: {\"news\": {}}")
	}
	return news{}, nil
}

func (news) value(v Values) (float64, bool) { return v.News() }
func (news) label() string                  { return "news" }
func (news) need(n *Needs)                  { n.News = true }
