package main

import "fmt"

// 合约地址、小数位、浏览器均取自 bepusdt (app/conf/const.go, app/model/registry.go)
// bepusdt 默认 nodies 节点已需付费，EVM 改用官方/publicnode 公共节点；TRON 使用官方 TronGrid gRPC 节点

var defaultEndpoints = map[string][]string{
	"polygon":  {"https://polygon-bor-rpc.publicnode.com", "https://polygon.drpc.org"},
	"bsc":      {"https://bsc-rpc.publicnode.com", "https://bsc.blockrazor.xyz"},
	"ethereum": {"https://ethereum-rpc.publicnode.com", "https://eth.drpc.org"},
	"arbitrum": {"https://arb1.arbitrum.io/rpc", "https://arbitrum-one-rpc.publicnode.com"},
	"tron":     {"grpc.trongrid.io:50051"},
	"ton":      {"https://ton.org/global-config.json"},
}

var explorers = map[string]string{
	"polygon":  "https://polygonscan.com/tx/%s",
	"bsc":      "https://bscscan.com/tx/%s",
	"ethereum": "https://etherscan.io/tx/%s",
	"arbitrum": "https://arbiscan.io/tx/%s",
	"tron":     "https://tronscan.org/#/transaction/%s",
	"ton":      "https://tonviewer.com/transaction/%s",
}

func TxURL(network, hash string) string {
	if f, ok := explorers[network]; ok {
		return fmt.Sprintf(f, hash)
	}
	return ""
}

type Token struct {
	TradeType string
	Decimal   int32
}

type Chain struct {
	Network         string
	NativeTradeType string
	NativeDecimal   int32
	Tokens          map[string]Token // 合约地址(小写) -> Token
}

var evmChains = []*Chain{
	{
		Network: "polygon", NativeTradeType: "polygon.pol", NativeDecimal: -18,
		Tokens: map[string]Token{
			"0xc2132d05d31c914a87c6611c10748aeb04b58e8f": {"usdt.polygon", -6},
			"0x3c499c542cef5e3811e1192ce70d8cc03d5c3359": {"usdc.polygon", -6},
		},
	},
	{
		Network: "bsc", NativeTradeType: "bsc.bnb", NativeDecimal: -18,
		Tokens: map[string]Token{
			"0x55d398326f99059ff775485246999027b3197955": {"usdt.bep20", -18},
			"0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d": {"usdc.bep20", -18},
		},
	},
	{
		Network: "ethereum", NativeTradeType: "ethereum.eth", NativeDecimal: -18,
		Tokens: map[string]Token{
			"0xdac17f958d2ee523a2206206994597c13d831ec7": {"usdt.erc20", -6},
			"0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48": {"usdc.erc20", -6},
		},
	},
	{
		Network: "arbitrum", NativeTradeType: "arbitrum.eth", NativeDecimal: -18,
		Tokens: map[string]Token{
			"0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9": {"usdt.arbitrum", -6},
			"0xaf88d065e77c8cc2239327c5edb3a432268e5831": {"usdc.arbitrum", -6},
		},
	},
}
