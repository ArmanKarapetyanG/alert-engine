package condition

import "encoding/json"

type price struct{}

func parsePrice(raw json.RawMessage, path string) (operand, error) {
	obj, err := object(raw, path)
	if err != nil || len(obj) != 0 {
		return nil, pathError(path, "must be an empty object: {\"price\": {}}")
	}
	return price{}, nil
}

func (price) value(v Values) (float64, bool) { return v.Price() }
func (price) label() string                  { return "price" }
func (price) need(n *Needs)                  { n.Price = true }
