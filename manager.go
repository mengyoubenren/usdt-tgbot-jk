package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

// Manager 管理各网络扫描器，配置热更新时按差异启动/停止/更新
type Manager struct {
	root    context.Context
	mu      sync.Mutex
	runners map[string]*runnerItem
}

type runnerItem struct {
	r      Runner
	cancel context.CancelFunc
}

var allNetworks = []string{"polygon", "bsc", "ethereum", "arbitrum", "tron", "ton"}

func NewManager(ctx context.Context) *Manager {
	return &Manager{root: ctx, runners: map[string]*runnerItem{}}
}

func (m *Manager) Apply(c *Config) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, network := range allNetworks {
		item, running := m.runners[network]
		on := c.NetworkEnabled(network)
		switch {
		case running && !on:
			item.cancel()
			delete(m.runners, network)
			Log.Infof("[%s] 已关闭监控", network)
		case running && on:
			item.r.UpdateEndpoints(c.Endpoints(network), c.TronAPIKeys)
		case !running && on:
			r := m.newRunner(network, c)
			ctx, cancel := context.WithCancel(m.root)
			m.runners[network] = &runnerItem{r: r, cancel: cancel}
			go r.Run(ctx)
		}
	}
}

func (m *Manager) newRunner(network string, c *Config) Runner {
	if network == "ton" {
		return NewTonScanner(c.Endpoints(network))
	}
	if network == "tron" {
		return NewTronScanner(c.Endpoints(network), c.TronAPIKeys)
	}
	for _, ch := range evmChains {
		if ch.Network == network {
			return NewEvmScanner(ch, c.Endpoints(network))
		}
	}
	panic("unknown network " + network)
}

func (m *Manager) Count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.runners)
}

func (m *Manager) Status() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var sb strings.Builder
	for _, network := range allNetworks {
		if it, ok := m.runners[network]; ok {
			sb.WriteString(fmt.Sprintf("  %s 高度 %d 成功率 %s\n", network, it.r.LastBlock(), it.r.SuccessRate()))
		}
	}
	return sb.String()
}
