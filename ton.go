package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"github.com/smallnest/chanx"
	"github.com/xssnick/tonutils-go/address"
	"github.com/xssnick/tonutils-go/liteclient"
	"github.com/xssnick/tonutils-go/tlb"
	tgo "github.com/xssnick/tonutils-go/ton"
	"github.com/xssnick/tonutils-go/ton/jetton"
)

// 扫块逻辑参照 bepusdt app/task/ton.go：liteclient 跟随 masterchain seqno，
// 每个 master 块遍历与上一个 master 块之间新增的全部 shard 块，解析交易：
//   - GRAM（TON 原生币）：入站 internal 消息携带金额，body 为空或文本备注(op=0)
//   - USDT（Jetton）：jetton 钱包上的 internal_transfer(收入) / transfer(支出)
// bepusdt 仅解析收入，此处补充支出：GRAM 通过入站消息来源地址识别，USDT 通过自身 jetton 钱包的 transfer 指令识别

const (
	tonMasterChainID      = -1
	tonMasterShard        = int64(-0x8000000000000000)
	tonOpInternalTransfer = uint64(0x178d4519)
	tonOpTransfer         = uint64(0x0f8a7ea5)
	tonUsdtMaster         = "EQCxE6mUtQJKFnGfaROTKOt1lZbDiiX1kCixRv7Nw2Id_sDs"
	tonPollInterval       = 2 * time.Second
)

type tonShardKey struct {
	Workchain int32
	Shard     int64
}

type tonShardRange struct {
	Workchain  int32
	Shard      int64
	Start, End uint32
}

type TonScanner struct {
	scanBase
	queue *chanx.UnboundedChan[uint32]

	mu2     sync.Mutex
	configs []string
	api     tgo.APIClientWrapped
	dirty   bool

	walletMu    sync.RWMutex
	walletFor   *Config           // 生成 jetton 钱包映射时的配置快照
	jettonOwner map[string]string // USDT jetton 钱包(raw) -> 所有者(raw)
	ownerJetton map[string]string // 所有者(raw) -> USDT jetton 钱包(raw)
}

func NewTonScanner(configs []string) *TonScanner {
	return &TonScanner{scanBase: scanBase{network: "ton"}, configs: configs}
}

func (t *TonScanner) UpdateEndpoints(configs, _ []string) {
	t.mu2.Lock()
	defer t.mu2.Unlock()
	if !slices.Equal(t.configs, configs) {
		t.configs, t.dirty = slices.Clone(configs), true
		Log.Infof("[ton] 节点配置已更新: %v", configs)
	}
}

// client 按顺序尝试各 global-config，成功即使用；配置变化或连接失败时重建
func (t *TonScanner) client(ctx context.Context) (tgo.APIClientWrapped, error) {
	t.mu2.Lock()
	defer t.mu2.Unlock()
	if t.api != nil && !t.dirty {
		return t.api, nil
	}
	var lastErr error
	for _, u := range t.configs {
		pool := liteclient.NewConnectionPool()
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := pool.AddConnectionsFromConfigUrl(cctx, u)
		cancel()
		if err != nil {
			lastErr = err
			Log.Warnf("[ton] 连接节点配置失败 %s: %v", u, err)
			continue
		}
		t.api = tgo.NewAPIClient(pool).WithRetry(3).WithTimeout(10 * time.Second)
		t.dirty = false
		Log.Infof("[ton] 已连接 liteserver (%s)", u)
		return t.api, nil
	}
	return nil, fmt.Errorf("所有 TON 节点配置均不可用: %v", lastErr)
}

func (t *TonScanner) resetClient() {
	t.mu2.Lock()
	t.dirty = true
	t.mu2.Unlock()
}

func (t *TonScanner) Run(ctx context.Context) {
	t.queue = chanx.NewUnboundedChan[uint32](ctx, 30)
	t.last = GetProgress(t.network)
	Log.Infof("[ton] 启动扫块，上次扫描高度：%d", t.last)

	for i := 0; i < workerNum; i++ {
		go t.worker(ctx)
	}
	for {
		t.syncForward(ctx)
		if !sleepCtx(ctx, tonPollInterval) {
			Log.Info("[ton] 扫块已停止")
			return
		}
	}
}

func (t *TonScanner) syncForward(ctx context.Context) {
	if n := t.queue.Len(); n >= blockQueueLimit {
		Log.Warnf("[ton] 同步阻塞，当前区块消费堆积数量：%d", n)
		return
	}
	api, err := t.client(ctx)
	if err != nil {
		Log.Warn(err)
		return
	}
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	mb, err := api.CurrentMasterchainInfo(cctx)
	cancel()
	if err != nil {
		Log.Warnf("[ton] CurrentMasterchainInfo 失败: %v", err)
		t.resetClient()
		return
	}
	last, ok := t.advance(int64(mb.SeqNo))
	if !ok {
		return
	}
	Log.Debugf("[ton] 最新 master seqno %d，入队 %d → %d", mb.SeqNo, last+1, mb.SeqNo)
	for n := last + 1; n <= int64(mb.SeqNo); n++ {
		t.queue.In <- uint32(n)
	}
}

func (t *TonScanner) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case seqno, ok := <-t.queue.Out:
			if !ok {
				return
			}
			if err := t.scan(ctx, seqno); err != nil {
				if ctx.Err() != nil {
					return
				}
				t.record(false)
				Log.Warnf("[ton] 区块 %d 扫描失败，重新入队: %v", seqno, err)
				sleepCtx(ctx, time.Second)
				t.queue.In <- seqno
				continue
			}
			t.record(true)
			Log.Infof("区块扫描完成(ton): %d 成功率：%s", seqno, t.SuccessRate())
		}
	}
}

// refreshWallets 监控地址变化时重新计算 USDT jetton 钱包地址
func (t *TonScanner) refreshWallets(ctx context.Context, api tgo.APIClientWrapped) error {
	c := Cfg()
	t.walletMu.RLock()
	same := t.walletFor == c
	t.walletMu.RUnlock()
	if same {
		return nil
	}

	master := jetton.NewJettonMasterClient(api, address.MustParseAddr(tonUsdtMaster))
	jo, oj := map[string]string{}, map[string]string{}
	for raw := range c.tonAddrs {
		owner, err := address.ParseRawAddr(raw)
		if err != nil {
			return err
		}
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		w, err := master.GetJettonWallet(cctx, owner)
		cancel()
		if err != nil {
			return fmt.Errorf("获取 USDT jetton 钱包失败 %s: %w", tonDisplay(owner), err)
		}
		jo[w.Address().StringRaw()] = raw
		oj[raw] = w.Address().StringRaw()
		Log.Infof("[ton] %s 的 USDT jetton 钱包: %s", tonDisplay(owner), tonDisplay(w.Address()))
	}

	t.walletMu.Lock()
	t.walletFor, t.jettonOwner, t.ownerJetton = c, jo, oj
	t.walletMu.Unlock()
	return nil
}

func (t *TonScanner) scan(parent context.Context, seqno uint32) error {
	ctx, cancel := context.WithTimeout(parent, 60*time.Second)
	defer cancel()

	api, err := t.client(ctx)
	if err != nil {
		return err
	}
	if err := t.refreshWallets(ctx, api); err != nil {
		return err
	}

	mb, err := api.LookupBlock(ctx, tonMasterChainID, tonMasterShard, seqno)
	if err != nil {
		return fmt.Errorf("lookup master block: %w", err)
	}
	shards, err := api.GetBlockShardsInfo(ctx, mb)
	if err != nil {
		return fmt.Errorf("get shards info: %w", err)
	}
	var prevShards []*tgo.BlockIDExt
	if seqno > 0 {
		prevMB, err := api.LookupBlock(ctx, tonMasterChainID, tonMasterShard, seqno-1)
		if err != nil {
			return fmt.Errorf("lookup previous master block: %w", err)
		}
		if prevShards, err = api.GetBlockShardsInfo(ctx, prevMB); err != nil {
			return fmt.Errorf("get previous shards info: %w", err)
		}
	}

	transfers := make([]*Transfer, 0)
	for _, r := range tonShardRanges(prevShards, shards) {
		for s := r.Start; s <= r.End; s++ {
			blk, err := api.LookupBlock(ctx, r.Workchain, r.Shard, s)
			if err != nil {
				return fmt.Errorf("lookup shard block %d:%x:%d: %w", r.Workchain, uint64(r.Shard), s, err)
			}
			data, err := api.GetBlockData(ctx, blk)
			if err != nil {
				return fmt.Errorf("get shard block data: %w", err)
			}
			txs, err := data.ListTransactions()
			if err != nil {
				return fmt.Errorf("list transactions: %w", err)
			}
			Log.Tracef("[ton] master %d shard %d:%x:%d 交易数 %d", seqno, r.Workchain, uint64(r.Shard), s, len(txs))
			for _, tx := range txs {
				transfers = append(transfers, t.parseTx(r.Workchain, tx, seqno)...)
			}
		}
	}

	if len(transfers) > 0 {
		Log.Debugf("[ton] 区块 %d 匹配到 %d 笔监控交易", seqno, len(transfers))
	}
	addrs := Cfg().tonAddrs
	for _, tr := range transfers {
		recvRaw, _ := tonRaw(tr.RecvAddress)
		saveTransfer(tr, addrs[recvRaw])
	}
	return nil
}

func (t *TonScanner) parseTx(workchain int32, tx *tlb.Transaction, seqno uint32) []*Transfer {
	in, dsc, ok := tonInboundMessage(tx)
	if !ok {
		return nil
	}
	addrs := Cfg().tonAddrs
	account := address.NewAddress(0, byte(workchain), tx.AccountAddr)
	accountRaw := account.StringRaw()
	mk := func(idx int64, tradeType string, from, to *address.Address, amount decimal.Decimal) *Transfer {
		return &Transfer{
			Network: "ton", TradeType: tradeType, TxHash: hex.EncodeToString(tx.Hash), LogIndex: idx,
			FromAddress: tonDisplay(from), RecvAddress: tonDisplay(to), Amount: amount,
			BlockNum: int64(seqno), Timestamp: time.Unix(int64(tx.Now), 0),
		}
	}
	res := make([]*Transfer, 0, 1)

	// GRAM：body 为空或文本备注(op=0)
	if amt := in.Amount.Nano(); amt.Sign() > 0 && tonIsPlainTransfer(in) &&
		(addrs[in.DstAddr.StringRaw()] || addrs[in.SrcAddr.StringRaw()]) {
		res = append(res, mk(0, "ton.gram", in.SrcAddr, in.DstAddr, decimal.NewFromBigInt(amt, -9)))
	}

	t.walletMu.RLock()
	owner, isOurJetton := t.jettonOwner[accountRaw]
	t.walletMu.RUnlock()
	if !isOurJetton || in.Body == nil {
		return res
	}
	compute, ok := dsc.ComputePhase.Phase.(tlb.ComputePhaseVM)
	if !ok || !compute.Success || dsc.ActionPhase == nil || !dsc.ActionPhase.Success {
		return res
	}
	s, err := in.Body.BeginParse()
	if err != nil || s.BitsLeft() < 32 {
		return res
	}
	op, _ := s.LoadUInt(32)
	if s.SkipBits(64) != nil { // query_id
		return res
	}
	amount, err := s.LoadBigCoins()
	if err != nil || amount.Sign() <= 0 {
		return res
	}
	addr, err := s.LoadAddr()
	if err != nil {
		return res
	}
	if addr.Type() != address.StdAddress {
		addr = address.NewAddress(0, byte(addr.Workchain()), addr.Data())
	}
	ownerAddr, _ := address.ParseRawAddr(owner)
	usdt := decimal.NewFromBigInt(amount, -6)

	switch op {
	case tonOpInternalTransfer: // 收入：internal_transfer 的 from 为发送方所有者
		res = append(res, mk(1, "usdt.ton", addr, ownerAddr, usdt))
	case tonOpTransfer: // 支出：所有者向自身 jetton 钱包发出 transfer，addr 为接收方所有者
		if in.SrcAddr.StringRaw() == owner {
			res = append(res, mk(2, "usdt.ton", ownerAddr, addr, usdt))
		}
	}
	return res
}

// tonInboundMessage 提取交易的入站 internal 消息（排除弹回消息及弹回交易），同 bepusdt
func tonInboundMessage(tx *tlb.Transaction) (*tlb.InternalMessage, tlb.TransactionDescriptionOrdinary, bool) {
	var dsc tlb.TransactionDescriptionOrdinary
	if tx.IO.In == nil {
		return nil, dsc, false
	}
	in, ok := tx.IO.In.Msg.(*tlb.InternalMessage)
	if !ok || in.Bounced {
		return nil, dsc, false
	}
	if dsc, ok = tx.Description.(tlb.TransactionDescriptionOrdinary); !ok {
		return nil, dsc, false
	}
	if dsc.BouncePhase != nil {
		if _, ok = dsc.BouncePhase.Phase.(tlb.BouncePhaseOk); ok {
			return nil, dsc, false
		}
	}
	return in, dsc, true
}

// tonIsPlainTransfer body 为空或为文本备注（op=0）
func tonIsPlainTransfer(in *tlb.InternalMessage) bool {
	if in.Body == nil || in.Body.BitsSize() == 0 {
		return true
	}
	s, err := in.Body.BeginParse()
	if err != nil || s.BitsLeft() < 32 {
		return false
	}
	op, err := s.LoadUInt(32)
	return err == nil && op == 0
}

func tonShardRanges(previous, current []*tgo.BlockIDExt) []tonShardRange {
	prev := make(map[tonShardKey]uint32, len(previous))
	for _, tip := range previous {
		prev[tonShardKey{tip.Workchain, tip.Shard}] = tip.SeqNo
	}
	ranges := make([]tonShardRange, 0, len(current))
	for _, tip := range current {
		start := tip.SeqNo
		if p, ok := prev[tonShardKey{tip.Workchain, tip.Shard}]; ok {
			if p >= tip.SeqNo {
				continue
			}
			start = p + 1
		}
		ranges = append(ranges, tonShardRange{tip.Workchain, tip.Shard, start, tip.SeqNo})
	}
	return ranges
}

// tonDisplay 统一输出 non-bounceable(UQ) 格式，同 bepusdt
func tonDisplay(a *address.Address) string {
	if a == nil {
		return ""
	}
	return a.Bounce(false).String()
}

// tonRaw 将任意格式 TON 地址转换为 raw 格式 (0:hex)，用于比较
func tonRaw(s string) (string, error) {
	a, err := address.ParseAddr(s)
	if err != nil {
		if a, err = address.ParseRawAddr(s); err != nil {
			return "", err
		}
	}
	return a.StringRaw(), nil
}
