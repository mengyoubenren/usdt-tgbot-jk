package main

import (
	"slices"
	"sync"
	"time"
)

const endpointCooldown = 30 * time.Second

// Pool 轮询 + 故障转移：每次 Next 取下一个节点，失败节点冷却一段时间后再参与轮询
type Pool struct {
	mu       sync.Mutex
	items    []string
	idx      int
	cooldown map[string]time.Time
}

func NewPool(items []string) *Pool {
	p := &Pool{cooldown: map[string]time.Time{}}
	p.Set(items)
	return p
}

// Set 热更新节点列表，返回是否发生变化
func (p *Pool) Set(items []string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if slices.Equal(p.items, items) {
		return false
	}
	p.items = slices.Clone(items)
	p.idx = 0
	p.cooldown = map[string]time.Time{}
	return true
}

func (p *Pool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.items)
}

// Next 轮询取下一个可用项；全部冷却时仍按顺序返回，保证不会停摆。列表为空返回 ""
func (p *Pool) Next() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(p.items)
	if n == 0 {
		return ""
	}
	now := time.Now()
	for i := 0; i < n; i++ {
		it := p.items[(p.idx+i)%n]
		if now.After(p.cooldown[it]) {
			p.idx = (p.idx + i + 1) % n
			return it
		}
	}
	it := p.items[p.idx%n]
	p.idx = (p.idx + 1) % n
	return it
}

func (p *Pool) Fail(item string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.items) > 1 {
		p.cooldown[item] = time.Now().Add(endpointCooldown)
	}
}

func (p *Pool) Ok(item string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.cooldown, item)
}
