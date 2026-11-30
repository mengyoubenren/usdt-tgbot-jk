# EVM / TRON / TON 交易监听 TG Bot

基于 [BEpusdt](../BEpusdt) 的 EVM 扫块逻辑（`app/task/evm.go`）开发的独立交易监听机器人。
监控指定地址在 Polygon / BSC / Ethereum / Arbitrum 上的 **USDT、USDC 及原生币（POL/BNB/ETH）**，以及 TRON 上的 **TRX、USDT/USDC-TRC20（含 GasFree）**、TON 上的 **GRAM（TON 原生币）、USDT** 收支，并通过 Telegram 推送。

## 使用

1. 复制 `config.example.yaml` 为 `config.yaml`，填写 `tg_bot_token`、`tg_chat_id`、`evmdz` / `trondz` / `tondz`（`config.yaml` 含密钥，已加入 .gitignore）
2. 编译运行：
   ```bash
   go build -o evmjk.exe .
   ./evmjk.exe -c config.yaml
   ```
3. Bot 内发送 `/status` 查看各网络扫描高度与成功率（仅响应配置的 chat）

创建 systemd 服务
复制执行
```
cat > /etc/systemd/system/evmjk.service <<'EOF'
[Unit]
Description=EVM USDT Telegram Bot
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/root/tg/evm/evmjk
ExecStart=/root/tg/evm/evmjk/evmjk
Restart=always
RestartSec=5
User=root

[Install]
WantedBy=multi-user.target
EOF
```
默认root

启动服务
```
systemctl daemon-reload
systemctl enable evmjk
systemctl start evmjk
```

查看运行状态
```
systemctl status evmjk
```

## 通知格式（同 bepusdt，已去除订单/非订单标签）

```
#账户收入
---
💲交易数额：100
💍交易类别：USDT.BEP20
⏱️交易时间：2026-01-01 12:00:00
✅接收地址：0x26deb2 ***** 51831d54d
🅾️发送地址：0x13b207 ***** e8ca9061e0
[📝查看交易明细]
```

## 日志（`logs/` 目录，按级别分文件）

| 文件 | 内容 |
|---|---|
| log-TRACE.log | RPC 原始请求/响应、TG 发送内容 |
| log-debug.log | 区块入队、匹配数量、通知成功 |
| log-info.log  | 扫块完成、新交易 |
| log-warn.log  | RPC 失败、重试、通知失败 |
| log-error.log | 数据库错误等 |

## 数据库（sqlite，`evmjk.db`）

- `transfers`：交易记录（网络、类型、哈希、logIndex、发送/接收地址、金额、区块、时间、收入/支出、通知状态）
- `tx_links`：**地址 - 交易金额 - 区块 - 交易哈希 - 完整查询链接**
- `address_labels`：地址风险标记缓存
- `scan_progresses`：各网络扫描高度，重启后续扫（高度差超过 `block_max_diff` 则从最新区块开始）

## TON（GRAM / USDT）

- 参照 bepusdt `app/task/ton.go`：liteclient 连接官方 liteserver（`ton_rpc` 为全局配置 URL，默认 `https://ton.org/global-config.json`，支持多个故障转移），跟随 masterchain seqno 并遍历其间全部 shard 块
- GRAM：入站 internal 消息带金额且 body 为空或文本备注（bepusdt 不含备注转账，此处补充）；收入、支出均识别
- USDT：启动/地址变更时计算每个地址的 USDT jetton 钱包，解析 `internal_transfer`（收入）与 `transfer`（支出，bepusdt 无），要求合约执行成功；伪造 jetton 无法命中真实 USDT jetton 钱包
- 地址支持 UQ / EQ / raw 格式，通知中统一显示 UQ 格式，浏览器链接为 tonviewer
- GoPlus 不支持 TON，TON 交易不做欺诈地址过滤

## 多节点 / API Key 轮询

- **EVM**：`*_rpc` 可配置多个节点，每个区块段（10 块）轮询取下一个节点，同一段内请求固定同一节点；请求失败或节点落后（区块返回 null）时节点冷却 30 秒并切换下一个重试
- **TRON**：使用官方 TronGrid gRPC（`grpc.trongrid.io:50051`），`tron_api_keys` 可配置多个，**每扫描一个区块换下一个 Key**，循环轮询；Key 失败同样冷却跳过。`tron_rpc` 也支持多个节点故障转移
- 内置 BSC 节点不使用官方 `bsc-dataseed`，因为它拒绝 `eth_getLogs`

## 欺诈地址过滤

交易对手地址被标记为欺诈（钓鱼、地址投毒、盗币、黑名单、制裁等）时**不发送通知**，交易仍写入数据库，`transfers.fraud` 记录原因。

- EVM：GoPlus 地址安全接口（数据源含浏览器标签及 SlowMist、BlockSec 等）。Etherscan 系浏览器页面有 Cloudflare 防护、标签 API 为付费，无法直接使用
- TRON：配置 `tronscan_api_keys` 后使用 Tronscan 官方标记（黑名单 / 欺诈交易 / 假币创建者 / 备注广告），多个 Key 轮询；未配置则用 GoPlus
- 结果缓存于 `address_labels` 表（正常 24 小时，被标记 30 天）
- 检测接口异常时重试 3 次，仍失败则照常通知（宁可多报不漏报）
- `fraud_filter: no` 关闭

## 配置热更新

程序每 2 秒检查 `config.yaml`，保存后自动生效：监控地址、TG Token/Chat、网络开关（开启/关闭扫描器）、节点列表、API Key、扫描间隔。
配置有误时保留旧配置并写入 error 日志。`db_path` / `log_dir` 修改需重启。

## 说明

- 每 `scan_interval` 秒获取最新高度，每 10 个区块为一批，3 个并发 worker 处理，失败自动重新入队
- EVM 原生币交易会检查回执状态；TRON 跳过执行失败（REVERT/OUT_OF_ENERGY）的交易
- 通知失败自动重试，最多 5 次；`(tx_hash, log_index)` 唯一去重
- BEpusdt 默认的 nodies.app 节点已需付费，已替换


tg频道： https://t.me/mengyoubenrenpindao

tg交流群： https://t.me/mytgsqchat