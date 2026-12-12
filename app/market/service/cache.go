package service

import (
	"container/list"
	"time"
)

// maxEntries bounds the response cache; at the bound the least recently used entry is dropped.
const maxEntries = 20000

type entry struct {
	key     string
	value   any
	err     error
	expires time.Time
}

// lru is a bounded cache of parsed responses. The client's mutex guards it.
type lru struct {
	order *list.List // front = most recently used; elements hold *entry
	items map[string]*list.Element
}

func newLRU() *lru {
	return &lru{order: list.New(), items: make(map[string]*list.Element)}
}

func (c *lru) get(key string, now time.Time) (*entry, bool) {
	el, ok := c.items[key]
	if !ok {
		return nil, false
	}
	e := el.Value.(*entry)
	if !now.Before(e.expires) {
		c.order.Remove(el)
		delete(c.items, key)
		return nil, false
	}
	c.order.MoveToFront(el)
	return e, true
}

func (c *lru) put(e *entry) {
	if el, ok := c.items[e.key]; ok {
		el.Value = e
		c.order.MoveToFront(el)
		return
	}

	c.items[e.key] = c.order.PushFront(e)
	if c.order.Len() > maxEntries {
		oldest := c.order.Back()
		c.order.Remove(oldest)
		delete(c.items, oldest.Value.(*entry).key)
	}
}
