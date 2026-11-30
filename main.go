package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	confPath := flag.String("c", "config.yaml", "配置文件路径")
	flag.Parse()

	cfg, err := LoadConfig(*confPath)
	if err != nil {
		fmt.Println("配置错误:", err)
		os.Exit(1)
	}
	cfgPtr.Store(cfg)

	if err := InitLogger(cfg.LogDir); err != nil {
		fmt.Println("日志初始化失败:", err)
		os.Exit(1)
	}

	if err := InitDB(cfg.DBPath); err != nil {
		Log.Fatalf("数据库初始化失败: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	manager := NewManager(ctx)
	notifier := NewNotifier(ctx, manager.Status)
	if err := notifier.Apply(cfg); err != nil {
		Log.Fatalf("Telegram Bot 初始化失败: %v", err)
	}

	manager.Apply(cfg)
	if manager.Count() == 0 {
		Log.Warn("当前未开启任何网络监控，等待配置更新")
	}
	go notifier.Run(ctx)

	// 配置热更新
	go WatchConfig(*confPath, func(_, cur *Config) {
		if err := notifier.Apply(cur); err != nil {
			Log.Errorf("Telegram Bot 更新失败，继续使用旧 Bot: %v", err)
		}
		manager.Apply(cur)
	})

	Log.Infof("交易监听已启动，EVM 地址 %d 个，TRON 地址 %d 个，网络 %d 个", len(cfg.evmAddrs), len(cfg.tronAddrs), manager.Count())
	<-ctx.Done()
	Log.Info("收到退出信号，程序退出")
}
