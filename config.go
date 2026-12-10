package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/btcsuite/btcd/btcutil/base58"
	"github.com/shopspring/decimal"
	"gopkg.in/yaml.v3"
)

// StringList 兼容 YAML 列表或逗号分隔字符串
type StringList []string

func (s *StringList) UnmarshalYAML(n *yaml.Node) error {
	raw := make([]string, 0)
	switch n.Kind {
	case yaml.ScalarNode:
		raw = append(raw, n.Value)
	case yaml.SequenceNode:
		for _, c := range n.Content {
			raw = append(raw, c.Value)
		}
	default:
		return fmt.Errorf("第 %d 行: 需要字符串或列表", n.Line)
	}
	out := make([]string, 0)
	for _, r := range raw {
		for _, v := range strings.Split(r, ",") {
			if v = strings.TrimSpace(v); v != "" {
				out = append(out, v)
			}
		}
	}
	*s = out
	return nil
}

type Config struct {
	TgBotToken string `yaml:"tg_bot_token"`
	TgChatID   string `yaml:"tg_chat_id"`
	TgTopicID  int    `yaml:"tg_topic_id"`

	Evmdz  StringList `yaml:"evmdz"`
	Trondz StringList `yaml:"trondz"`
	Tondz  StringList `yaml:"tondz"`

	Polygon  string `yaml:"polygon"`
	Bsc      string `yaml:"bsc"`
	Eth      string `yaml:"eth"`
	Arbitrum string `yaml:"arbitrum"`
	Tron     string `yaml:"tron"`
	Ton      string `yaml:"ton"`

	PolygonRPC  StringList `yaml:"polygon_rpc"`
	BscRPC      StringList `yaml:"bsc_rpc"`
	EthRPC      StringList `yaml:"eth_rpc"`
	ArbitrumRPC StringList `yaml:"arbitrum_rpc"`
	TronRPC     StringList `yaml:"tron_rpc"`
	TronAPIKeys StringList `yaml:"tron_api_keys"`
	TonRPC      StringList `yaml:"ton_rpc"`

	FraudFilter     string     `yaml:"fraud_filter"`
	TronscanAPIKeys StringList `yaml:"tronscan_api_keys"`

	MinAmount map[string]string `yaml:"min_amount"` // 币种或交易类别 -> 最低通知金额

	ScanInterval int    `yaml:"scan_interval"`
	BlockMaxDiff int64  `yaml:"block_max_diff"`
	DBPath       string `yaml:"db_path"`
	LogDir       string `yaml:"log_dir"`

	chatID    int64
	evmAddrs  map[string]bool // 小写
	tronAddrs map[string]bool // base58
	tonAddrs  map[string]bool // raw 格式 0:hex
	minAmount map[string]decimal.Decimal
}

var cfgPtr atomic.Pointer[Config]

// Cfg 返回当前生效的配置快照（热更新后自动切换）
func Cfg() *Config { return cfgPtr.Load() }

func LoadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取配置文件失败: %w", err)
	}

	c := &Config{}
	if err := yaml.Unmarshal(raw, c); err != nil {
		return nil, fmt.Errorf("解析配置文件失败: %w", err)
	}

	if c.TgBotToken == "" || c.TgChatID == "" {
		return nil, fmt.Errorf("tg_bot_token / tg_chat_id 未配置")
	}
	if c.chatID, err = strconv.ParseInt(strings.TrimSpace(c.TgChatID), 10, 64); err != nil {
		return nil, fmt.Errorf("tg_chat_id 格式错误: %w", err)
	}

	c.evmAddrs = make(map[string]bool)
	for _, a := range c.Evmdz {
		a = strings.ToLower(a)
		if len(a) != 42 || !strings.HasPrefix(a, "0x") {
			return nil, fmt.Errorf("EVM 监控地址格式错误: %s", a)
		}
		c.evmAddrs[a] = true
	}
	c.tronAddrs = make(map[string]bool)
	for _, a := range c.Trondz {
		if !validTronAddress(a) {
			return nil, fmt.Errorf("TRON 监控地址格式错误: %s", a)
		}
		c.tronAddrs[a] = true
	}
	c.tonAddrs = make(map[string]bool)
	for _, a := range c.Tondz {
		raw, err := tonRaw(a)
		if err != nil {
			return nil, fmt.Errorf("TON 监控地址格式错误: %s", a)
		}
		c.tonAddrs[raw] = true
	}
	if len(c.evmAddrs) == 0 && len(c.tronAddrs) == 0 && len(c.tonAddrs) == 0 {
		return nil, fmt.Errorf("evmdz / trondz / tondz 未配置任何被监控地址")
	}

	c.minAmount = make(map[string]decimal.Decimal)
	for k, v := range c.MinAmount {
		d, err := decimal.NewFromString(strings.TrimSpace(v))
		if err != nil || d.IsNegative() {
			return nil, fmt.Errorf("min_amount.%s 数值格式错误: %s", k, v)
		}
		c.minAmount[strings.ToLower(strings.TrimSpace(k))] = d
	}

	if c.ScanInterval <= 0 {
		c.ScanInterval = 5
	}
	if c.BlockMaxDiff <= 0 {
		c.BlockMaxDiff = 1000
	}
	if c.DBPath == "" {
		c.DBPath = "evmjk.db"
	}
	if c.LogDir == "" {
		c.LogDir = "logs"
	}

	return c, nil
}

// NetworkEnabled 网络开关：默认 yes；没有对应地址时不启动
func (c *Config) NetworkEnabled(network string) bool {
	var v string
	switch network {
	case "polygon":
		v = c.Polygon
	case "bsc":
		v = c.Bsc
	case "ethereum":
		v = c.Eth
	case "arbitrum":
		v = c.Arbitrum
	case "tron":
		if len(c.tronAddrs) == 0 {
			return false
		}
		return enabled(c.Tron)
	case "ton":
		return len(c.tonAddrs) > 0 && enabled(c.Ton)
	}
	return len(c.evmAddrs) > 0 && enabled(v)
}

// Endpoints 返回网络的节点列表，未配置使用内置默认
func (c *Config) Endpoints(network string) []string {
	var v StringList
	switch network {
	case "polygon":
		v = c.PolygonRPC
	case "bsc":
		v = c.BscRPC
	case "ethereum":
		v = c.EthRPC
	case "arbitrum":
		v = c.ArbitrumRPC
	case "tron":
		v = c.TronRPC
	case "ton":
		v = c.TonRPC
	}
	if len(v) > 0 {
		return v
	}
	return defaultEndpoints[network]
}

// WatchConfig 轮询配置文件变化，变更且校验通过后切换配置并回调
func WatchConfig(path string, onChange func(old, cur *Config)) {
	stat := func() (time.Time, int64) {
		fi, err := os.Stat(path)
		if err != nil {
			return time.Time{}, 0
		}
		return fi.ModTime(), fi.Size()
	}
	lastMod, lastSize := stat()
	for range time.Tick(2 * time.Second) {
		mod, size := stat()
		if mod.Equal(lastMod) && size == lastSize {
			continue
		}
		lastMod, lastSize = mod, size
		time.Sleep(300 * time.Millisecond) // 等待编辑器写完

		c, err := LoadConfig(path)
		if err != nil {
			Log.Errorf("配置文件热更新失败，继续使用旧配置: %v", err)
			continue
		}
		old := Cfg()
		if old.DBPath != c.DBPath || old.LogDir != c.LogDir {
			Log.Warn("db_path / log_dir 修改需重启程序后生效")
		}
		cfgPtr.Store(c)
		Log.Info("配置文件已热更新")
		onChange(old, c)
	}
}

// BelowMinAmount 金额低于配置的最低通知金额时返回 true 及阈值；
// 优先匹配完整交易类别(如 usdt.trc20)，其次匹配币种(如 trx / usdt / gram)
func (c *Config) BelowMinAmount(tradeType string, amount decimal.Decimal) (bool, decimal.Decimal) {
	tt := strings.ToLower(tradeType)
	min, ok := c.minAmount[tt]
	if !ok {
		min, ok = c.minAmount[tradeCoin(tt)]
	}
	if !ok {
		return false, decimal.Zero
	}
	return amount.LessThan(min), min
}

// tradeCoin 从交易类别提取币种：代币为 "usdt.trc20" 前缀，原生币为 "tron.trx" 后缀
func tradeCoin(tt string) string {
	parts := strings.SplitN(tt, ".", 2)
	if len(parts) != 2 {
		return tt
	}
	if parts[0] == "usdt" || parts[0] == "usdc" {
		return parts[0]
	}
	return parts[1]
}

// FraudFilterEnabled 欺诈地址过滤开关，默认开启
func (c *Config) FraudFilterEnabled() bool { return enabled(c.FraudFilter) }

func enabled(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "no", "false", "0", "off", "n":
		return false
	}
	return true
}

func validTronAddress(a string) bool {
	b := base58.Decode(a)
	if len(b) != 25 || b[0] != 0x41 {
		return false
	}
	h := sha256.Sum256(b[:21])
	h = sha256.Sum256(h[:])
	return string(h[:4]) == string(b[21:])
}

func tronAddress(b21 []byte) string {
	h := sha256.Sum256(b21)
	h = sha256.Sum256(h[:])
	return base58.Encode(append(append([]byte{}, b21...), h[:4]...))
}
