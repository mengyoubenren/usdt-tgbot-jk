package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
)

// 通知格式取自 bepusdt app/notifier/telegram.go NonOrderTransfer（已去除 订单交易/非订单交易 标签）

const (
	notifyMaxTry = 5
	fraudMaxTry  = 3
)

type Notifier struct {
	root     context.Context
	statusFn func() string

	mu     sync.Mutex
	api    *bot.Bot
	token  string
	cancel context.CancelFunc
}

func NewNotifier(ctx context.Context, statusFn func() string) *Notifier {
	return &Notifier{root: ctx, statusFn: statusFn}
}

// Apply 初始化或在 token 变化时重建 Bot（热更新）
func (n *Notifier) Apply(c *Config) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.api != nil && n.token == c.TgBotToken {
		return nil
	}

	b, err := bot.New(c.TgBotToken, bot.WithDefaultHandler(func(context.Context, *bot.Bot, *models.Update) {}))
	if err != nil {
		return err
	}
	b.RegisterHandler(bot.HandlerTypeMessageText, "/start", bot.MatchTypePrefix, n.cmdStatus)
	b.RegisterHandler(bot.HandlerTypeMessageText, "/status", bot.MatchTypePrefix, n.cmdStatus)

	if n.cancel != nil {
		n.cancel()
		Log.Info("Telegram Bot Token 已更新，重建 Bot")
	}
	ctx, cancel := context.WithCancel(n.root)
	n.api, n.token, n.cancel = b, c.TgBotToken, cancel
	go b.Start(ctx)
	return nil
}

func (n *Notifier) bot() *bot.Bot {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.api
}

func (n *Notifier) Run(ctx context.Context) {
	n.Welcome(ctx)

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.flush(ctx)
		}
	}
}

// flush 发送数据库中尚未通知的交易，失败自动重试
func (n *Notifier) flush(ctx context.Context) {
	var list []Transfer
	DB.Where("notified = ? AND notify_try < ?", false, notifyMaxTry).Order("id asc").Limit(20).Find(&list)
	for _, t := range list {
		if below, min := Cfg().BelowMinAmount(t.TradeType, t.Amount); below {
			Log.Debugf("[%s] 交易金额 %s %s 低于最低通知金额 %s，不发送通知: %s",
				t.Network, t.Amount.String(), strings.ToUpper(t.TradeType), min.String(), t.TxHash)
			DB.Model(&Transfer{}).Where("id = ?", t.ID).Update("notified", true)
			continue
		}
		if Cfg().FraudFilterEnabled() && t.FraudTry < fraudMaxTry {
			addr := counterparty(t)
			flagged, reason, err := fraud.Check(ctx, t.Network, addr)
			if err != nil {
				// 检测接口异常：稍后重试，超过次数后放行通知，避免漏报
				Log.Warnf("[%s] 地址风险检测失败(%s) 第 %d 次: %v", t.Network, addr, t.FraudTry+1, err)
				DB.Model(&Transfer{}).Where("id = ?", t.ID).Update("fraud_try", t.FraudTry+1)
				continue
			}
			if flagged {
				Log.Infof("[%s] 交易对手 %s 被标记为欺诈地址(%s)，不发送通知: %s", t.Network, addr, reason, t.TxHash)
				DB.Model(&Transfer{}).Where("id = ?", t.ID).Updates(map[string]any{"notified": true, "fraud": reason})
				continue
			}
		}
		if err := n.sendTransfer(ctx, t); err != nil {
			Log.Warnf("Telegram 通知发送失败(%s) 第 %d 次: %v", t.TxHash, t.NotifyTry+1, err)
			DB.Model(&Transfer{}).Where("id = ?", t.ID).Update("notify_try", t.NotifyTry+1)
			continue
		}
		DB.Model(&Transfer{}).Where("id = ?", t.ID).Updates(map[string]any{"notified": true, "notify_try": t.NotifyTry + 1})
		Log.Debugf("Telegram 通知发送成功: %s", t.TxHash)
	}
}

func (n *Notifier) sendTransfer(ctx context.Context, t Transfer) error {
	text := fmt.Sprintf(
		"\\#账户%s\n\\-\\-\\-\n```\n💲交易数额：%v \n💍交易类别：%s\n⏱️交易时间：%v\n✅接收地址：%v\n🅾️发送地址：%v```\n",
		t.Direction,
		t.Amount.String(),
		strings.ToUpper(t.TradeType),
		t.Timestamp.Local().Format(time.DateTime),
		maskAddress(t.RecvAddress),
		maskAddress(t.FromAddress),
	)

	c := Cfg()
	p := &bot.SendMessageParams{
		ChatID:          c.chatID,
		MessageThreadID: c.TgTopicID,
		Text:            text,
		ParseMode:       models.ParseModeMarkdown,
	}
	if url := TxURL(t.Network, t.TxHash); url != "" {
		p.ReplyMarkup = models.InlineKeyboardMarkup{
			InlineKeyboard: [][]models.InlineKeyboardButton{{{Text: "📝查看交易明细", URL: url}}},
		}
	}
	return n.send(ctx, p)
}

func (n *Notifier) Welcome(ctx context.Context) {
	c := Cfg()
	text := "👋 交易监听已启动\n\n" + n.statusText()
	if err := n.send(ctx, &bot.SendMessageParams{ChatID: c.chatID, MessageThreadID: c.TgTopicID, Text: text}); err != nil {
		Log.Warnf("Telegram 启动消息发送失败: %v", err)
	}
}

func (n *Notifier) cmdStatus(ctx context.Context, b *bot.Bot, u *models.Update) {
	if u.Message == nil || u.Message.Chat.ID != Cfg().chatID {
		return
	}
	_ = n.send(ctx, &bot.SendMessageParams{ChatID: u.Message.Chat.ID, MessageThreadID: u.Message.MessageThreadID, Text: n.statusText()})
}

func (n *Notifier) statusText() string {
	c := Cfg()
	var sb strings.Builder
	sb.WriteString("📍EVM 监控地址：\n")
	for _, a := range c.Evmdz {
		sb.WriteString("  " + a + "\n")
	}
	sb.WriteString("📍TRON 监控地址：\n")
	for _, a := range c.Trondz {
		sb.WriteString("  " + a + "\n")
	}
	sb.WriteString("📍TON 监控地址：\n")
	for _, a := range c.Tondz {
		sb.WriteString("  " + a + "\n")
	}
	sb.WriteString("\n🔗监控网络：\n")
	sb.WriteString(n.statusFn())
	return sb.String()
}

func (n *Notifier) send(ctx context.Context, p *bot.SendMessageParams) error {
	b := n.bot()
	if b == nil {
		return fmt.Errorf("bot 未初始化")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	Log.Tracef("Telegram 发送: %s", p.Text)
	_, err := b.SendMessage(ctx, p)
	return err
}

func maskAddress(address string) string {
	if len(address) <= 20 {
		return address
	}
	return address[:8] + " ***** " + address[len(address)-10:]
}
