package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/gjson"
	"gorm.io/gorm/clause"
)

// 欺诈地址识别：交易对手地址被区块浏览器/安全机构标记时，不发送通知（交易仍入库并记录原因）
// - TRON：Tronscan 官方安全接口 /api/security/account/data（需 Tronscan API Key，支持多个轮询）
// - EVM ：Etherscan 系浏览器页面有 Cloudflare 防护、标签 API 为付费接口，改用 GoPlus 地址安全接口
//         （数据来源含浏览器标签及 SlowMist 等安全机构）；未配置 Tronscan Key 时 TRON 也走 GoPlus

const (
	labelTTLClean   = 24 * time.Hour
	labelTTLFlagged = 30 * 24 * time.Hour
)

// AddressLabel 地址风险标记缓存
type AddressLabel struct {
	Network   string `gorm:"primaryKey"`
	Address   string `gorm:"primaryKey"`
	Flagged   bool
	Reason    string
	Source    string
	CheckedAt time.Time
}

var goplusChainID = map[string]string{
	"ethereum": "1",
	"bsc":      "56",
	"polygon":  "137",
	"arbitrum": "42161",
	"tron":     "tron",
}

// GoPlus 中视为欺诈的风险项
var goplusFraudFields = map[string]string{
	"phishing_activities":                   "钓鱼",
	"stealing_attack":                       "盗币攻击",
	"blacklist_doubt":                       "黑名单",
	"cybercrime":                            "网络犯罪",
	"money_laundering":                      "洗钱",
	"financial_crime":                       "金融犯罪",
	"fake_kyc":                              "虚假KYC",
	"blackmail_activities":                  "勒索",
	"darkweb_transactions":                  "暗网交易",
	"honeypot_related_address":              "蜜罐",
	"sanctioned":                            "制裁",
	"malicious_mining_activities":           "恶意挖矿",
	"fake_token":                            "假币",
	"number_of_malicious_contracts_created": "创建恶意合约",
}

// Tronscan 安全接口中视为欺诈的字段
var tronscanFraudFields = map[string]string{
	"is_black_list":         "黑名单",
	"has_fraud_transaction": "欺诈交易",
	"fraud_token_creator":   "假币创建者",
	"send_ad_by_memo":       "备注广告",
}

type FraudChecker struct {
	client *http.Client
	mu     sync.Mutex
	keys   *Pool
}

var fraud = &FraudChecker{client: &http.Client{Timeout: 15 * time.Second}, keys: NewPool(nil)}

// Check 返回地址是否被标记为欺诈及原因；结果缓存于数据库
func (f *FraudChecker) Check(ctx context.Context, network, addr string) (bool, string, error) {
	var lb AddressLabel
	if DB.Where("network = ? AND address = ?", network, addr).First(&lb).Error == nil {
		ttl := labelTTLClean
		if lb.Flagged {
			ttl = labelTTLFlagged
		}
		if time.Since(lb.CheckedAt) < ttl {
			return lb.Flagged, lb.Reason, nil
		}
	}

	var flagged bool
	var reason, source string
	var err error
	c := Cfg()
	f.keys.Set(c.TronscanAPIKeys)
	if network == "tron" && len(c.TronscanAPIKeys) > 0 {
		source = "tronscan"
		flagged, reason, err = f.tronscan(ctx, addr)
	} else {
		source = "goplus"
		flagged, reason, err = f.goplus(ctx, network, addr)
	}
	if err != nil {
		return false, "", err
	}

	DB.Clauses(clause.OnConflict{UpdateAll: true}).Create(&AddressLabel{
		Network: network, Address: addr, Flagged: flagged, Reason: reason, Source: source, CheckedAt: time.Now(),
	})
	Log.Debugf("[%s] 地址风险检测 %s flagged=%v %s (%s)", network, addr, flagged, reason, source)
	return flagged, reason, nil
}

func (f *FraudChecker) get(ctx context.Context, url string, header map[string]string) (gjson.Result, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return gjson.Result{}, err
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := f.client.Do(req)
	if err != nil {
		return gjson.Result{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return gjson.Result{}, err
	}
	Log.Tracef("风险检测响应 %s (%d): %s", url, resp.StatusCode, truncate(string(body), 1000))
	if resp.StatusCode != http.StatusOK {
		return gjson.Result{}, fmt.Errorf("http status %d: %s", resp.StatusCode, truncate(string(body), 200))
	}
	return gjson.ParseBytes(body), nil
}

func (f *FraudChecker) goplus(ctx context.Context, network, addr string) (bool, string, error) {
	chainID, ok := goplusChainID[network]
	if !ok {
		return false, "", nil
	}
	res, err := f.get(ctx, fmt.Sprintf("https://api.gopluslabs.io/api/v1/address_security/%s?chain_id=%s", addr, chainID), nil)
	if err != nil {
		return false, "", err
	}
	if res.Get("code").Int() != 1 {
		return false, "", fmt.Errorf("goplus: %s", res.Get("message").String())
	}
	reasons := make([]string, 0)
	res.Get("result").ForEach(func(k, v gjson.Result) bool {
		if name, ok := goplusFraudFields[k.String()]; ok && v.String() != "" && v.String() != "0" {
			reasons = append(reasons, name)
		}
		return true
	})
	if src := res.Get("result.data_source").String(); src != "" && len(reasons) > 0 {
		reasons = append(reasons, "来源:"+src)
	}
	return len(reasons) > 0, strings.Join(reasons, ","), nil
}

func (f *FraudChecker) tronscan(ctx context.Context, addr string) (bool, string, error) {
	key := f.keys.Next()
	res, err := f.get(ctx, "https://apilist.tronscanapi.com/api/security/account/data?address="+addr,
		map[string]string{"TRON-PRO-API-KEY": key})
	if err != nil {
		f.keys.Fail(key)
		return false, "", fmt.Errorf("tronscan key=%s: %w", maskKey(key), err)
	}
	f.keys.Ok(key)
	reasons := make([]string, 0)
	for field, name := range tronscanFraudFields {
		if res.Get(field).Bool() {
			reasons = append(reasons, name)
		}
	}
	return len(reasons) > 0, strings.Join(reasons, ","), nil
}

// counterparty 交易对手地址（非被监控一方）
func counterparty(t Transfer) string {
	if t.Direction == "收入" {
		return t.FromAddress
	}
	return t.RecvAddress
}
