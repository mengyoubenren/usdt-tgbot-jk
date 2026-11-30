package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"github.com/smallnest/chanx"
	"github.com/v03413/tronprotocol/api"
	"github.com/v03413/tronprotocol/core"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
)

// 扫块逻辑参照 bepusdt app/task/tron.go：GetNowBlock2 获取最新高度，逐块 GetBlockByNum2 解析
// TRX 转账(TransferContract)、TRC20 transfer/transferFrom、GasFree permitTransfer
// API Key 轮询：每扫描一个区块使用下一个 Key，循环往复；节点支持多个并故障转移

var (
	gasFreeUsdtTokenAddress  = []byte{0xa6, 0x14, 0xf8, 0x03, 0xb6, 0xfd, 0x78, 0x09, 0x86, 0xa4, 0x2c, 0x78, 0xec, 0x9c, 0x7f, 0x77, 0xe6, 0xde, 0xd1, 0x3c}
	gasFreeOwnerAddress      = []byte{0x41, 0x3b, 0x41, 0x50, 0x50, 0xb1, 0xe7, 0x9e, 0x38, 0x50, 0x7c, 0xb6, 0xe4, 0x8d, 0xac, 0xc2, 0x27, 0xaf, 0xfd, 0xd5, 0x0c}
	gasFreeContractAddress   = []byte{0x41, 0x39, 0xdd, 0x12, 0xa5, 0x4e, 0x2b, 0xab, 0x7c, 0x82, 0xaa, 0x14, 0xa1, 0xe1, 0x58, 0xb3, 0x42, 0x63, 0xd2, 0xd5, 0x10}
	usdtTrc20ContractAddress = []byte{0x41, 0xa6, 0x14, 0xf8, 0x03, 0xb6, 0xfd, 0x78, 0x09, 0x86, 0xa4, 0x2c, 0x78, 0xec, 0x9c, 0x7f, 0x77, 0xe6, 0xde, 0xd1, 0x3c}
	usdcTrc20ContractAddress = []byte{0x41, 0x34, 0x87, 0xb6, 0x3d, 0x30, 0xb5, 0xb2, 0xc8, 0x7f, 0xb7, 0xff, 0xa8, 0xbc, 0xfa, 0xde, 0x38, 0xea, 0xac, 0x1a, 0xbe}
)

const tronInterval = 3 * time.Second // TRON 出块间隔

type TronScanner struct {
	scanBase
	nodes *Pool
	keys  *Pool
	queue *chanx.UnboundedChan[int64]

	connMu sync.Mutex
	conns  map[string]*grpc.ClientConn
}

func NewTronScanner(endpoints, keys []string) *TronScanner {
	return &TronScanner{
		scanBase: scanBase{network: "tron"},
		nodes:    NewPool(endpoints),
		keys:     NewPool(keys),
		conns:    map[string]*grpc.ClientConn{},
	}
}

func (t *TronScanner) UpdateEndpoints(endpoints, keys []string) {
	if t.nodes.Set(endpoints) {
		Log.Infof("[tron] 节点列表已更新: %v", endpoints)
		t.closeConns()
	}
	if t.keys.Set(keys) {
		Log.Infof("[tron] API Key 已更新，共 %d 个", len(keys))
	}
}

func (t *TronScanner) Run(ctx context.Context) {
	t.queue = chanx.NewUnboundedChan[int64](ctx, 30)
	t.last = GetProgress(t.network)
	Log.Infof("[tron] 启动扫块，节点 %d 个，API Key %d 个，上次扫描高度：%d", t.nodes.Len(), t.keys.Len(), t.last)

	for i := 0; i < workerNum; i++ {
		go t.worker(ctx)
	}
	defer t.closeConns()
	for {
		t.syncBlocksForward(ctx)
		if !sleepCtx(ctx, tronInterval) {
			Log.Info("[tron] 扫块已停止")
			return
		}
	}
}

func (t *TronScanner) conn(endpoint string) (*grpc.ClientConn, error) {
	t.connMu.Lock()
	defer t.connMu.Unlock()
	if c, ok := t.conns[endpoint]; ok {
		return c, nil
	}
	target := endpoint
	if !strings.Contains(target, "://") {
		target = "passthrough:///" + target
	}
	c, err := grpc.NewClient(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 30 * time.Second, Timeout: 10 * time.Second, PermitWithoutStream: true}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)),
	)
	if err != nil {
		return nil, err
	}
	t.conns[endpoint] = c
	return c, nil
}

func (t *TronScanner) closeConns() {
	t.connMu.Lock()
	defer t.connMu.Unlock()
	for k, c := range t.conns {
		_ = c.Close()
		delete(t.conns, k)
	}
}

// client 轮询取节点 + 取下一个 API Key
func (t *TronScanner) client(ctx context.Context) (api.WalletClient, context.Context, string, string, error) {
	ep := t.nodes.Next()
	c, err := t.conn(ep)
	if err != nil {
		return nil, ctx, ep, "", err
	}
	key := t.keys.Next()
	if key != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "TRON-PRO-API-KEY", key)
	}
	return api.NewWalletClient(c), ctx, ep, key, nil
}

func (t *TronScanner) syncBlocksForward(ctx context.Context) {
	if n := t.queue.Len(); n >= blockQueueLimit {
		Log.Warnf("[tron] 同步阻塞，当前区块消费堆积数量：%d", n)
		return
	}

	var now int64
	for i := 0; i < max(1, t.nodes.Len()); i++ {
		reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		cli, callCtx, ep, key, err := t.client(reqCtx)
		if err == nil {
			var blk *api.BlockExtention
			if blk, err = cli.GetNowBlock2(callCtx, &api.EmptyMessage{}); err == nil {
				now = blk.GetBlockHeader().GetRawData().GetNumber()
			}
		}
		cancel()
		if err != nil {
			t.nodes.Fail(ep)
			t.keys.Fail(key)
			Log.Warnf("[tron] GetNowBlock2 失败 %s key=%s: %v", ep, maskKey(key), err)
			continue
		}
		t.nodes.Ok(ep)
		break
	}
	if now <= 0 {
		return
	}

	last, ok := t.advance(now)
	if !ok {
		return
	}
	Log.Debugf("[tron] 最新高度 %d，入队 %d → %d", now, last+1, now)
	for n := last + 1; n <= now; n++ {
		t.queue.In <- n
	}
}

func (t *TronScanner) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case num, ok := <-t.queue.Out:
			if !ok {
				return
			}
			if err := t.scan(ctx, num); err != nil {
				if ctx.Err() != nil {
					return
				}
				t.record(false)
				Log.Warnf("[tron] 区块 %d 扫描失败，切换节点/Key 重新入队: %v", num, err)
				sleepCtx(ctx, time.Second)
				t.queue.In <- num
				continue
			}
			t.record(true)
			Log.Infof("区块扫描完成(tron): %d 成功率：%s", num, t.SuccessRate())
		}
	}
}

func (t *TronScanner) scan(ctx context.Context, num int64) error {
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cli, callCtx, ep, key, err := t.client(reqCtx)
	if err != nil {
		t.nodes.Fail(ep)
		return err
	}
	Log.Tracef("[tron] GetBlockByNum2 %d 节点 %s key=%s", num, ep, maskKey(key))
	blk, err := cli.GetBlockByNum2(callCtx, &api.NumberMessage{Num: num})
	if err != nil {
		t.nodes.Fail(ep)
		t.keys.Fail(key)
		return fmt.Errorf("GetBlockByNum2 %s key=%s: %w", ep, maskKey(key), err)
	}
	if blk.GetBlockHeader().GetRawData().GetNumber() != num {
		t.nodes.Fail(ep)
		return fmt.Errorf("节点 %s 返回区块号不符(节点落后?)", ep)
	}
	t.nodes.Ok(ep)
	t.keys.Ok(key)

	addrs := Cfg().tronAddrs
	ts := time.UnixMilli(blk.GetBlockHeader().GetRawData().GetTimestamp())
	transfers := make([]*Transfer, 0)
	add := func(id string, idx int64, tradeType string, from, to string, amount *big.Int) {
		if amount == nil || amount.Sign() <= 0 || (!addrs[from] && !addrs[to]) {
			return
		}
		transfers = append(transfers, &Transfer{
			Network: "tron", TradeType: tradeType, TxHash: id, LogIndex: idx,
			FromAddress: from, RecvAddress: to, Amount: decimal.NewFromBigInt(amount, -6),
			BlockNum: num, Timestamp: ts,
		})
	}

	Log.Tracef("[tron] 区块 %d 交易数 %d", num, len(blk.GetTransactions()))
	for _, trans := range blk.GetTransactions() {
		if !trans.GetResult().GetResult() {
			continue
		}
		itm := trans.GetTransaction()
		// 合约执行失败（如 OUT_OF_ENERGY / REVERT）的交易不计入
		if rets := itm.GetRet(); len(rets) > 0 && rets[0].GetContractRet() > core.Transaction_Result_SUCCESS {
			continue
		}
		id := hex.EncodeToString(trans.GetTxid())
		for ci, contract := range itm.GetRawData().GetContract() {
			idx := int64(ci)
			switch contract.GetType() {
			case core.Transaction_Contract_TransferContract: // TRX 转账
				foo := &core.TransferContract{}
				if contract.GetParameter().UnmarshalTo(foo) != nil {
					continue
				}
				add(id, idx, "tron.trx", tronAddress(foo.OwnerAddress), tronAddress(foo.ToAddress), big.NewInt(foo.Amount))

			case core.Transaction_Contract_TriggerSmartContract: // 触发智能合约
				foo := &core.TriggerSmartContract{}
				if contract.GetParameter().UnmarshalTo(foo) != nil {
					continue
				}
				data := foo.GetData()
				if len(data) < 4 {
					continue
				}

				// Gas Free 钱包 合约授权转账
				if bytes.Equal(foo.OwnerAddress, gasFreeOwnerAddress) && bytes.Equal(foo.ContractAddress, gasFreeContractAddress) {
					from, to, amount := gasFreePermitTransfer(data)
					add(id, idx+1000, "usdt.trc20", from, to, amount)
				}

				var tradeType string
				switch {
				case bytes.Equal(foo.GetContractAddress(), usdtTrc20ContractAddress):
					tradeType = "usdt.trc20"
				case bytes.Equal(foo.GetContractAddress(), usdcTrc20ContractAddress):
					tradeType = "usdc.trc20"
				default:
					continue
				}

				switch {
				case bytes.Equal(data[:4], []byte{0xa9, 0x05, 0x9c, 0xbb}) && len(data) == 68: // transfer
					add(id, idx, tradeType, tronAddress(foo.OwnerAddress),
						tronAddress(append([]byte{0x41}, data[16:36]...)), new(big.Int).SetBytes(data[36:68]))
				case bytes.Equal(data[:4], []byte{0x23, 0xb8, 0x72, 0xdd}) && len(data) == 100: // transferFrom
					add(id, idx, tradeType, tronAddress(append([]byte{0x41}, data[16:36]...)),
						tronAddress(append([]byte{0x41}, data[48:68]...)), new(big.Int).SetBytes(data[68:100]))
				}
			}
		}
	}

	if len(transfers) > 0 {
		Log.Debugf("[tron] 区块 %d 匹配到 %d 笔监控交易", num, len(transfers))
	}
	for _, tr := range transfers {
		saveTransfer(tr, addrs[tr.RecvAddress])
	}
	return nil
}

func gasFreePermitTransfer(data []byte) (string, string, *big.Int) {
	// https://tronscan.org/#/contract/TFFAMQLZybALaLb4uxHA9RBE7pxhUAjF3U/code
	if len(data) != 420 || !bytes.Equal(data[:4], []byte{0x6f, 0x21, 0xb8, 0x98}) || !bytes.Equal(data[16:36], gasFreeUsdtTokenAddress) {
		return "", "", nil
	}
	user := tronAddress(append([]byte{0x41}, data[48:68]...))
	receiver := tronAddress(append([]byte{0x41}, data[80:100]...))
	return user, receiver, new(big.Int).SetBytes(data[100:132])
}

func maskKey(k string) string {
	if len(k) <= 8 {
		return k
	}
	return k[:4] + "****" + k[len(k)-4:]
}
