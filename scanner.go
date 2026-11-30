package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"github.com/smallnest/chanx"
	"github.com/tidwall/gjson"
)

// 扫块逻辑参照 bepusdt app/task/evm.go：
// eth_blockNumber 获取最新高度 -> 按 blockParseMaxNum 分段入队 -> 工作池批量 eth_getBlockByNumber 解析原生币
// + eth_getLogs 解析 ERC20 Transfer 事件 -> 失败重新入队
// 多节点：每个区块段轮询选取一个节点，同一段内所有请求使用同一节点保证数据一致；失败节点冷却并转移到下一个节点

const (
	blockParseMaxNum = 10
	blockQueueLimit  = 300
	workerNum        = 3
	evmTransferEvent = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
)

// Runner 网络扫描器统一接口
type Runner interface {
	Run(ctx context.Context)
	Network() string
	LastBlock() int64
	SuccessRate() string
	UpdateEndpoints(endpoints, keys []string)
}

// scanBase 扫描器公共状态
type scanBase struct {
	network string
	mu      sync.Mutex
	last    int64
	ok      int64
	fail    int64
}

func (s *scanBase) Network() string { return s.network }

func (s *scanBase) LastBlock() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last
}

func (s *scanBase) SuccessRate() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := s.ok + s.fail
	if total == 0 {
		return "100.00%"
	}
	return fmt.Sprintf("%.2f%%", float64(s.ok)*100/float64(total))
}

func (s *scanBase) record(ok bool) {
	s.mu.Lock()
	if ok {
		s.ok++
	} else {
		s.fail++
	}
	s.mu.Unlock()
}

// advance 计算需要入队的区块范围 (from, now]，并持久化进度
func (s *scanBase) advance(now int64) (int64, bool) {
	s.mu.Lock()
	last := s.last
	if now-last > Cfg().BlockMaxDiff {
		Log.Debugf("[%s] 高度差 %d 超过 %d，从最新区块开始扫描", s.network, now-last, Cfg().BlockMaxDiff)
		last = now - 1
	}
	if now <= last {
		s.mu.Unlock()
		return 0, false
	}
	s.last = now
	s.mu.Unlock()
	SetProgress(s.network, now)
	return last, true
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

type evmBlock struct{ From, To int64 }

type EvmScanner struct {
	scanBase
	chain  *Chain
	pool   *Pool
	client *http.Client
	queue  *chanx.UnboundedChan[evmBlock]
}

func NewEvmScanner(c *Chain, endpoints []string) *EvmScanner {
	return &EvmScanner{
		scanBase: scanBase{network: c.Network},
		chain:    c,
		pool:     NewPool(endpoints),
		client:   &http.Client{Timeout: 15 * time.Second},
	}
}

func (s *EvmScanner) UpdateEndpoints(endpoints, _ []string) {
	if s.pool.Set(endpoints) {
		Log.Infof("[%s] 节点列表已更新: %v", s.network, endpoints)
	}
}

func (s *EvmScanner) Run(ctx context.Context) {
	s.queue = chanx.NewUnboundedChan[evmBlock](ctx, 30)
	s.last = GetProgress(s.network)
	Log.Infof("[%s] 启动扫块，节点 %d 个，上次扫描高度：%d", s.network, s.pool.Len(), s.last)

	for i := 0; i < workerNum; i++ {
		go s.worker(ctx)
	}
	for {
		s.syncBlocksForward(ctx)
		if !sleepCtx(ctx, time.Duration(Cfg().ScanInterval)*time.Second) {
			Log.Infof("[%s] 扫块已停止", s.network)
			return
		}
	}
}

func (s *EvmScanner) rpc(ctx context.Context, endpoint, payload string) (gjson.Result, error) {
	Log.Tracef("[%s] RPC 请求 %s: %s", s.network, endpoint, payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewBufferString(payload))
	if err != nil {
		return gjson.Result{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return gjson.Result{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return gjson.Result{}, err
	}
	Log.Tracef("[%s] RPC 响应 %s (%d): %s", s.network, endpoint, resp.StatusCode, truncate(string(body), 2000))
	if resp.StatusCode != http.StatusOK {
		return gjson.Result{}, fmt.Errorf("http status %d: %s", resp.StatusCode, truncate(string(body), 200))
	}
	res := gjson.ParseBytes(body)
	if !res.IsObject() && !res.IsArray() {
		return res, fmt.Errorf("响应解析错误: %s", truncate(string(body), 200))
	}
	if res.Get("error").Exists() {
		return res, fmt.Errorf("rpc error: %s", res.Get("error").String())
	}
	return res, nil
}

func (s *EvmScanner) syncBlocksForward(ctx context.Context) {
	if n := s.queue.Len(); n >= blockQueueLimit {
		Log.Warnf("[%s] 同步阻塞，当前区块消费堆积数量：%d", s.network, n)
		return
	}

	var now int64
	for i := 0; i < max(1, s.pool.Len()); i++ { // 故障转移：依次尝试所有节点
		ep := s.pool.Next()
		reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		res, err := s.rpc(reqCtx, ep, `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`)
		cancel()
		if err != nil {
			s.pool.Fail(ep)
			Log.Warnf("[%s] eth_blockNumber 失败 %s: %v", s.network, ep, err)
			continue
		}
		s.pool.Ok(ep)
		now = hexToInt(res.Get("result").String()).Int64()
		break
	}
	if now <= 0 {
		return
	}

	last, ok := s.advance(now)
	if !ok {
		return
	}
	Log.Debugf("[%s] 最新高度 %d，入队 %d → %d", s.network, now, last+1, now)
	for from := last + 1; from <= now; from += blockParseMaxNum {
		s.queue.In <- evmBlock{From: from, To: min(from+blockParseMaxNum-1, now)}
	}
}

func (s *EvmScanner) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case b, ok := <-s.queue.Out:
			if !ok {
				return
			}
			ep := s.pool.Next()
			if err := s.scan(ctx, ep, b); err != nil {
				if ctx.Err() != nil {
					return
				}
				s.record(false)
				s.pool.Fail(ep)
				Log.Warnf("[%s] 区块 %d → %d 扫描失败(%s)，切换节点重新入队: %v", s.network, b.From, b.To, ep, err)
				sleepCtx(ctx, time.Second)
				s.queue.In <- b
				continue
			}
			s.pool.Ok(ep)
			s.record(true)
			Log.Infof("区块扫描完成(%s): %d → %d 成功率：%s", s.network, b.From, b.To, s.SuccessRate())
		}
	}
}

func (s *EvmScanner) scan(ctx context.Context, ep string, b evmBlock) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	items := make([]string, 0, b.To-b.From+1)
	for i := b.From; i <= b.To; i++ {
		items = append(items, fmt.Sprintf(`{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x%x",true],"id":%d}`, i, i))
	}
	res, err := s.rpc(ctx, ep, "["+strings.Join(items, ",")+"]")
	if err != nil {
		return errors.Join(errors.New("eth_getBlockByNumber"), err)
	}

	arr := res.Array()
	if len(arr) != len(items) {
		return fmt.Errorf("eth_getBlockByNumber 返回数量不符 %d/%d", len(arr), len(items))
	}

	addrs := Cfg().evmAddrs
	transfers := make([]*Transfer, 0)
	blockTime := make(map[int64]time.Time)
	for _, itm := range arr {
		// 节点落后时 result 为 null，返回错误让其切换节点重试，避免漏块
		if itm.Get("error").Exists() || !itm.Get("result.number").Exists() {
			return fmt.Errorf("eth_getBlockByNumber 区块数据异常: %s", truncate(itm.String(), 200))
		}
		num := hexToInt(itm.Get("result.number").String()).Int64()
		ts := time.Unix(hexToInt(itm.Get("result.timestamp").String()).Int64(), 0)
		blockTime[num] = ts
		transfers = append(transfers, s.parseNative(ctx, ep, addrs, itm.Get("result.transactions").Array(), num, ts)...)
	}

	tokenTransfers, err := s.parseEventTransfer(ctx, ep, addrs, b, blockTime)
	if err != nil {
		return err
	}
	transfers = append(transfers, tokenTransfers...)

	Log.Debugf("[%s] 区块 %d → %d 匹配到 %d 笔监控交易", s.network, b.From, b.To, len(transfers))
	for _, t := range transfers {
		saveTransfer(t, addrs[t.RecvAddress])
	}
	return nil
}

func (s *EvmScanner) parseNative(ctx context.Context, ep string, addrs map[string]bool, txs []gjson.Result, num int64, ts time.Time) []*Transfer {
	res := make([]*Transfer, 0)
	for _, tx := range txs {
		if tx.Get("input").String() != "0x" { // 非原生币交易
			continue
		}
		valStr := tx.Get("value").String()
		if valStr == "0x0" || len(valStr) < 3 {
			continue
		}
		to := strings.ToLower(tx.Get("to").String())
		from := strings.ToLower(tx.Get("from").String())
		if to == "" || (!addrs[to] && !addrs[from]) {
			continue
		}
		amount, ok := new(big.Int).SetString(valStr[2:], 16)
		if !ok || amount.Sign() <= 0 {
			continue
		}

		hash := tx.Get("hash").String()
		// 原生币交易失败也会打包进区块，需要检查回执状态
		if !s.receiptSuccess(ctx, ep, hash) {
			Log.Infof("[%s] 原生币交易未成功，忽略: %s", s.network, hash)
			continue
		}

		res = append(res, &Transfer{
			Network:     s.network,
			TradeType:   s.chain.NativeTradeType,
			TxHash:      hash,
			LogIndex:    -1,
			FromAddress: from,
			RecvAddress: to,
			Amount:      decimal.NewFromBigInt(amount, s.chain.NativeDecimal),
			BlockNum:    num,
			Timestamp:   ts,
		})
	}
	return res
}

func (s *EvmScanner) receiptSuccess(ctx context.Context, ep, hash string) bool {
	payload := fmt.Sprintf(`{"jsonrpc":"2.0","method":"eth_getTransactionReceipt","params":["%s"],"id":1}`, hash)
	for i := 0; i < 3; i++ {
		res, err := s.rpc(ctx, ep, payload)
		if err == nil && res.Get("result.status").Exists() {
			return res.Get("result.status").String() == "0x1"
		}
		Log.Warnf("[%s] eth_getTransactionReceipt 失败(%s): %v", s.network, hash, err)
		ep = s.pool.Next()
		sleepCtx(ctx, time.Second)
	}
	return true // 无法确认时按成功处理，避免漏报
}

func (s *EvmScanner) parseEventTransfer(ctx context.Context, ep string, addrs map[string]bool, b evmBlock, blockTime map[int64]time.Time) ([]*Transfer, error) {
	contracts := make([]string, 0, len(s.chain.Tokens))
	for addr := range s.chain.Tokens {
		contracts = append(contracts, `"`+addr+`"`)
	}
	payload := fmt.Sprintf(`{"jsonrpc":"2.0","method":"eth_getLogs","params":[{"fromBlock":"0x%x","toBlock":"0x%x","address":[%s],"topics":["%s"]}],"id":1}`,
		b.From, b.To, strings.Join(contracts, ","), evmTransferEvent)
	res, err := s.rpc(ctx, ep, payload)
	if err != nil {
		return nil, errors.Join(errors.New("eth_getLogs"), err)
	}

	transfers := make([]*Transfer, 0)
	for _, itm := range res.Get("result").Array() {
		token, ok := s.chain.Tokens[strings.ToLower(itm.Get("address").String())]
		if !ok {
			continue
		}
		topics := itm.Get("topics").Array()
		if len(topics) < 3 || topics[0].String() != evmTransferEvent || len(topics[1].String()) < 66 || len(topics[2].String()) < 66 {
			continue
		}
		from := strings.ToLower("0x" + topics[1].String()[26:])
		recv := strings.ToLower("0x" + topics[2].String()[26:])
		if !addrs[from] && !addrs[recv] {
			continue
		}
		data := itm.Get("data").String()
		if len(data) < 3 {
			continue
		}
		amount, ok := new(big.Int).SetString(data[2:], 16)
		if !ok || amount.Sign() <= 0 {
			continue
		}
		num := hexToInt(itm.Get("blockNumber").String()).Int64()
		transfers = append(transfers, &Transfer{
			Network:     s.network,
			TradeType:   token.TradeType,
			TxHash:      itm.Get("transactionHash").String(),
			LogIndex:    hexToInt(itm.Get("logIndex").String()).Int64(),
			FromAddress: from,
			RecvAddress: recv,
			Amount:      decimal.NewFromBigInt(amount, token.Decimal),
			BlockNum:    num,
			Timestamp:   blockTime[num],
		})
	}
	return transfers, nil
}

// saveTransfer 写入交易及链接表；isRecv 表示接收方为被监控地址
func saveTransfer(t *Transfer, isRecv bool) {
	watched := t.FromAddress
	t.Direction = "支出"
	if isRecv {
		watched = t.RecvAddress
		t.Direction = "收入"
	}

	created, err := SaveTransfer(t, watched)
	if err != nil {
		Log.Errorf("[%s] 交易写入数据库失败 %s: %v", t.Network, t.TxHash, err)
		return
	}
	if created {
		Log.Infof("[%s] 新交易 %s %s %s %s → %s 区块 %d %s",
			t.Network, t.Direction, strings.ToUpper(t.TradeType), t.Amount.String(), t.FromAddress, t.RecvAddress, t.BlockNum, t.TxHash)
	}
}

func hexToInt(h string) *big.Int {
	n, ok := new(big.Int).SetString(strings.TrimPrefix(h, "0x"), 16)
	if !ok {
		return big.NewInt(0)
	}
	return n
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
